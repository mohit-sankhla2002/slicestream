// Embedded viewer: streams a series over the SLS1 WebSocket protocol
// (docs/PROTOCOL.md) and draws native grayscale or progressive HTJ2K frames
// on a canvas. Scroll with the wheel, arrow keys or the scrub bar; every slice
// change sends a cursor message so the server streams what is needed next.
import { authHeaders, getConsoleToken } from "./lib/auth.js";
import { creditFromSearch, needsAck, streamQuery } from "./lib/flow.js";
import { loadHtj2kDecoder } from "./lib/htj2k-wasm.js";
import {
  HTJ2K_TS,
  applyFramePart,
  clampIndex,
  decompositionLevels,
  formatWL,
  frameSupport,
  parseFrame,
  renderGray,
  seriesLabel,
  skipResForPart,
  windowLevel,
} from "./lib/viewer-core.js";

const $ = (id) => document.getElementById(id);
const TS_PREFIX = "unsupported transfer syntax";
const MIN_HTJ2K_PREVIEW_BYTES = 64;

let el = null;
let s = null; // current session; replaced on every openViewer
let htj2kDecoder = null;
let htj2kPromise = null;

function getHtj2kDecoder() {
  if (htj2kDecoder) return Promise.resolve(htj2kDecoder);
  if (!htj2kPromise) {
    const headers = authHeaders(getConsoleToken());
    const init = Object.keys(headers).length ? { headers } : undefined;
    htj2kPromise = loadHtj2kDecoder("./lib/htj2k_decoder.wasm", init)
      .then((dec) => {
        htj2kDecoder = dec;
        return dec;
      })
      .catch((err) => {
        htj2kPromise = null;
        throw err;
      });
  }
  return htj2kPromise;
}

function elements() {
  if (el) return el;
  el = {
    title: $("v-title"),
    note: $("v-note"),
    empty: $("v-empty"),
    wrap: $("v-wrap"),
    img: $("v-img"),
    canvas: $("v-canvas"),
    slice: $("v-slice"),
    wl: $("v-wl"),
    msg: $("v-msg"),
    scrub: $("v-scrub"),
    cache: $("v-cache"),
    cur: $("v-cur"),
  };
  el.ctx = el.canvas.getContext("2d");
  el.cacheCtx = el.cache.getContext("2d");
  bindInput();
  // Velocity decays when the user stops scrolling (as in the original client).
  setInterval(() => {
    if (s) s.velocity *= 0.5;
  }, 250);
  return el;
}

export function openViewer(seriesUid) {
  elements();
  if (s && s.uid === seriesUid && !s.closed && (!s.ws || s.ws.readyState <= WebSocket.OPEN)) {
    el.img.focus({ preventScroll: true });
    return;
  }
  closeSession();

  s = {
    uid: seriesUid,
    ws: null,
    frames: new Map(), // index -> { info, data, partState, complete }
    total: 0,
    cursor: 0,
    velocity: 0,
    lastMove: { t: performance.now(), i: 0 },
    tOpen: performance.now(),
    tFirst: 0,
    first: null, // FrameInfo from the hello message
    label: "",
    closed: false,
    opened: false,
    progressive: false,
    fallbackUsed: false,
    acking: false, // ack every binary message (progressive or credit mode)
    ackBytes: 0,
    image: null,
  };
  const mine = s;

  el.empty.hidden = true;
  el.wrap.hidden = false;
  el.title.textContent = "Viewer";
  el.slice.textContent = "slice — / —";
  el.wl.textContent = "W — L —";
  el.canvas.width = el.canvas.height = 1; // clears the previous series' image
  el.canvas.classList.add("stale");
  hideMsg();
  el.cache.height = 1;
  el.cacheCtx.clearRect(0, 0, 1, 1);
  el.cur.hidden = true;
  status();
  el.img.focus({ preventScroll: true });

  startStream(mine);
}

async function startStream(mine) {
  let wantProgressive = Boolean(htj2kDecoder);
  if (!wantProgressive) {
    wantProgressive = await getHtj2kDecoder().then(
      () => true,
      () => false,
    );
    if (s !== mine) return;
  }
  openSocket(mine, wantProgressive);
}

function openSocket(mine, progressive) {
  const query = streamQuery({
    progressive,
    credit: creditFromSearch(location.search),
    token: getConsoleToken(),
  });
  const ws = new WebSocket(
    `${location.origin.replace(/^http/, "ws")}/api/series/${encodeURIComponent(mine.uid)}/stream${query}`,
  );
  ws.binaryType = "arraybuffer";
  mine.ws = ws;
  mine.progressive = progressive;
  mine.opened = false;
  mine.tOpen = performance.now();
  ws.onopen = () => {
    if (s !== mine) return;
    mine.opened = true;
  };
  ws.onmessage = (ev) => {
    if (s !== mine) return;
    if (typeof ev.data === "string") onText(ev.data);
    else onFrame(ev.data);
  };
  ws.onclose = () => {
    if (s !== mine) return;
    if (mine.progressive && !mine.opened && !mine.fallbackUsed) {
      mine.fallbackUsed = true;
      openSocket(mine, false);
      return;
    }
    mine.closed = true;
    if (!mine.total) showMsg("Stream closed before the series loaded", "the series may have been removed");
    status();
  };
}

function closeSession() {
  if (!s) return;
  const { ws } = s;
  if (ws) {
    ws.onopen = ws.onmessage = ws.onclose = null;
    ws.close();
  }
  s = null;
}

// ---- protocol ----------------------------------------------------------------

function onText(text) {
  let msg;
  try {
    msg = JSON.parse(text);
  } catch {
    return;
  }
  if (msg.type !== "series" || !msg.series) return;
  const series = msg.series;
  s.progressive = msg.progressive === "htj2k";
  s.acking = needsAck(msg);
  s.total = series.sliceCount ?? 0;
  s.first = series.first ?? null;
  s.cursor = Math.floor(s.total / 2);
  s.lastMove = { t: performance.now(), i: s.cursor };
  s.label = seriesLabel({ series_description: series.description, modality: series.modality, series_uid: series.uid });
  el.title.textContent = `Viewer · ${s.label}`;
  if (s.first) sizeCanvas(s.first.columns, s.first.rows);
  el.cache.width = 1;
  el.cache.height = Math.max(1, s.total);
  el.cacheCtx.fillStyle = "#2c6e69";
  el.cur.hidden = s.total === 0;
  if (!s.total) showMsg("This series has no slices", "");
  sendCursor();
  draw();
}

function onFrame(buf) {
  const f = parseFrame(buf);
  if (!f) return;
  if (s.acking) {
    s.ackBytes += f.data.byteLength;
    sendAck();
  }
  if (f.index < 0 || f.index >= s.total) return;

  const existing = s.frames.get(f.index);
  if (f.part) {
    const partState = applyFramePart(existing?.partState ?? null, f.part, f.data);
    s.frames.set(f.index, {
      info: f.info,
      data: partState.buf,
      partState,
      complete: partState.complete,
    });
    if (!existing || partState.complete) {
      el.cacheCtx.fillStyle = partState.complete ? "#2c6e69" : "#234f4b";
      el.cacheCtx.fillRect(0, f.index, 1, 1);
    }
  } else {
    if (!existing) {
      el.cacheCtx.fillStyle = "#2c6e69";
      el.cacheCtx.fillRect(0, f.index, 1, 1);
    }
    s.frames.set(f.index, { info: f.info, data: f.data, partState: null, complete: true });
  }

  if (!s.tFirst) s.tFirst = performance.now();
  if (f.index === s.cursor) draw();
  status();
}

function sendAck() {
  if (s?.ws?.readyState === WebSocket.OPEN) {
    s.ws.send(JSON.stringify({ type: "ack", bytes: s.ackBytes }));
  }
}

function sendCursor() {
  if (s?.ws?.readyState === WebSocket.OPEN) {
    s.ws.send(JSON.stringify({ type: "cursor", index: s.cursor, velocity: s.velocity }));
  }
}

// ---- navigation -------------------------------------------------------------

function goTo(index) {
  if (!s || !s.total) return;
  const next = clampIndex(index, s.total);
  if (next === s.cursor) return;
  const now = performance.now();
  const dt = Math.max(1, now - s.lastMove.t) / 1000;
  s.velocity = 0.6 * s.velocity + 0.4 * ((next - s.lastMove.i) / dt); // smoothed slices/s
  s.lastMove = { t: now, i: next };
  s.cursor = next;
  sendCursor();
  draw();
}

const move = (delta) => s && goTo(s.cursor + delta);

function bindInput() {
  const wheel = (e) => {
    if (!s || !s.total || !e.deltaY) return;
    e.preventDefault();
    move(Math.sign(e.deltaY));
  };
  el.img.addEventListener("wheel", wheel, { passive: false });
  el.scrub.addEventListener("wheel", wheel, { passive: false });

  el.img.addEventListener("keydown", (e) => {
    if (!s || !s.total || e.altKey || e.ctrlKey || e.metaKey) return;
    const page = Math.max(1, Math.round(s.total / 10));
    const step = {
      ArrowDown: 1, ArrowRight: 1, ArrowUp: -1, ArrowLeft: -1,
      PageDown: page, PageUp: -page,
    }[e.key];
    if (step) move(step);
    else if (e.key === "Home") goTo(0);
    else if (e.key === "End") goTo(s.total - 1);
    else return;
    e.preventDefault();
  });
  el.img.addEventListener("pointerdown", () => el.img.focus({ preventScroll: true }));

  const scrubTo = (e) => {
    if (!s || !s.total) return;
    const r = el.scrub.getBoundingClientRect();
    goTo(Math.floor(((e.clientY - r.top) / r.height) * s.total));
  };
  el.scrub.addEventListener("pointerdown", (e) => {
    if (e.button !== 0) return;
    el.scrub.setPointerCapture(e.pointerId);
    el.scrub.classList.add("drag");
    el.img.focus({ preventScroll: true });
    scrubTo(e);
  });
  el.scrub.addEventListener("pointermove", (e) => {
    if (el.scrub.hasPointerCapture(e.pointerId)) scrubTo(e);
  });
  const end = () => el.scrub.classList.remove("drag");
  el.scrub.addEventListener("pointerup", end);
  el.scrub.addEventListener("pointercancel", end);
}

// ---- drawing ----------------------------------------------------------------

function sizeCanvas(columns, rows) {
  if (el.canvas.width !== columns || el.canvas.height !== rows) {
    el.canvas.width = columns;
    el.canvas.height = rows;
  }
  if (!s.image || s.image.width !== columns || s.image.height !== rows) {
    s.image = el.ctx.createImageData(columns, rows);
  }
}

function draw() {
  if (!s) return;
  el.slice.textContent = s.total ? `slice ${s.cursor + 1} / ${s.total}` : "slice — / —";
  el.cur.style.top = `calc(${((s.cursor + 0.5) / Math.max(1, s.total)) * 100}% - 2px)`;
  const f = s.frames.get(s.cursor);
  const info = f?.info ?? s.first;
  if (info) {
    const { center, width } = windowLevel(info);
    el.wl.textContent = `W ${formatWL(width)} L ${formatWL(center)}`;
  }
  if (!f) {
    // Keep the previous image, dimmed, until this slice arrives.
    el.canvas.classList.add("stale");
    return;
  }
  const why = frameSupport(f.info, { htj2k: Boolean(htj2kDecoder) });
  if (why) {
    sizeCanvas(f.info.columns || 1, f.info.rows || 1);
    el.ctx.fillStyle = "#000";
    el.ctx.fillRect(0, 0, el.canvas.width, el.canvas.height);
    el.canvas.classList.remove("stale");
    const isTs = why.startsWith(TS_PREFIX);
    showMsg(isTs ? TS_PREFIX : why, isTs ? f.info.transferSyntax : "");
    return;
  }
  if (HTJ2K_TS.has(f.info.transferSyntax)) {
    drawHtj2k(f);
    return;
  }
  hideMsg();
  sizeCanvas(f.info.columns, f.info.rows);
  renderGray(f.info, f.data, s.image.data);
  el.ctx.putImageData(s.image, 0, 0);
  el.canvas.classList.remove("stale");
}

function drawHtj2k(f) {
  const partial = Boolean(f.partState && !f.complete);
  if (partial && f.partState.received < MIN_HTJ2K_PREVIEW_BYTES) return;

  const codestream = f.partState
    ? new Uint8Array(f.data, 0, f.partState.received)
    : f.data;
  const skipRes = partial
    ? skipResForPart(f.partState, decompositionLevels(f.info.rows, f.info.columns))
    : 0;

  let decoded;
  try {
    decoded = htj2kDecoder.decodeRgba(codestream, skipRes, f.info);
  } catch (err) {
    if (partial) return;
    sizeCanvas(f.info.columns || 1, f.info.rows || 1);
    el.ctx.fillStyle = "#000";
    el.ctx.fillRect(0, 0, el.canvas.width, el.canvas.height);
    el.canvas.classList.remove("stale");
    showMsg("HTJ2K decode failed", err?.message ?? "");
    return;
  }

  const targetW = f.info.columns || decoded.width || 1;
  const targetH = f.info.rows || decoded.height || 1;
  hideMsg();
  sizeCanvas(targetW, targetH);
  if (decoded.width === targetW && decoded.height === targetH) {
    if (s.image && s.image.width === targetW && s.image.height === targetH) {
      s.image.data.set(decoded.rgba);
      el.ctx.putImageData(s.image, 0, 0);
    } else {
      el.ctx.putImageData(new ImageData(decoded.rgba, decoded.width, decoded.height), 0, 0);
    }
  } else {
    drawScaledPreview(decoded.width, decoded.height, decoded.rgba, targetW, targetH);
  }
  el.canvas.classList.remove("stale");
}

function drawScaledPreview(srcW, srcH, rgba, dstW, dstH) {
  if (!el.previewCanvas) {
    el.previewCanvas = document.createElement("canvas");
    el.previewCtx = el.previewCanvas.getContext("2d");
  }
  if (el.previewCanvas.width !== srcW || el.previewCanvas.height !== srcH) {
    el.previewCanvas.width = srcW;
    el.previewCanvas.height = srcH;
  }
  el.previewCtx.putImageData(new ImageData(rgba, srcW, srcH), 0, 0);
  el.ctx.imageSmoothingEnabled = true;
  el.ctx.drawImage(el.previewCanvas, 0, 0, dstW, dstH);
}

function showMsg(title, detail) {
  el.msg.replaceChildren();
  const b = document.createElement("b");
  b.textContent = title;
  el.msg.append(b);
  if (detail) {
    const small = document.createElement("small");
    small.textContent = detail;
    el.msg.append(small);
  }
  el.msg.hidden = false;
}

function hideMsg() {
  el.msg.hidden = true;
}

function status() {
  if (!s) return;
  const parts = [];
  if (s.tFirst) parts.push(`first frame ${(s.tFirst - s.tOpen).toFixed(0)} ms`);
  else if (!s.closed) parts.push(s.total ? "waiting for frames" : "connecting");
  if (s.total) parts.push(`${s.frames.size.toLocaleString()}/${s.total.toLocaleString()} cached`);
  if (s.progressive) parts.push("HTJ2K");
  else if (s.acking) parts.push("credit");
  if (s.closed) parts.push("disconnected");
  el.note.textContent = parts.join(" · ");
}
