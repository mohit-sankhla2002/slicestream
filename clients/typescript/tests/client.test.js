import { after, before, describe, it } from "node:test";
import assert from "node:assert/strict";
import http from "node:http";
import { SlicestreamClient, SlicestreamHttpError } from "../src/index.js";

/** @type {http.Server} */
let server;
/** @type {string} */
let baseUrl;
/** @type {Array<{ method: string, url: string, headers: http.IncomingHttpHeaders, body: Buffer }>} */
let requests = [];

const SAMPLE_FRAME_INFO = {
  rows: 512,
  columns: 512,
  bitsAllocated: 16,
  bitsStored: 12,
  samplesPerPixel: 1,
  pixelRepresentation: 1,
  photometricInterpretation: "MONOCHROME2",
  transferSyntax: "1.2.840.10008.1.2.1",
  rescaleSlope: 1.0,
  rescaleIntercept: -1024.0,
  windowCenter: 40.0,
  windowWidth: 400.0,
};

const SAMPLE_SERIES = {
  uid: "1.2.3.100",
  description: "Axial CT",
  modality: "CT",
  sliceCount: 120,
  first: SAMPLE_FRAME_INFO,
};

const SAMPLE_STUDY = {
  study_uid: "1.2.3",
  patient_id: "PAT-001",
  patient_name: "DOE^JOHN",
  study_date: "20260101",
  study_description: "CHEST CT",
  series_count: 1,
  instance_count: 120,
  size_bytes: 65536000,
  stable: true,
  stable_at: "2026-01-01T12:01:00Z",
  created_at: "2026-01-01T12:00:00Z",
  updated_at: "2026-01-01T12:00:00Z",
};

before(async () => {
  server = http.createServer(async (req, res) => {
    const chunks = [];
    for await (const chunk of req) {
      chunks.push(chunk);
    }
    const body = Buffer.concat(chunks);
    const url = req.url ?? "/";
    requests.push({
      method: req.method ?? "GET",
      url,
      headers: req.headers,
      body,
    });

    const parsed = new URL(url, "http://127.0.0.1");
    const pathname = parsed.pathname;

    if (req.method === "GET" && pathname === "/openapi.json") {
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({ openapi: "3.1.0", info: { title: "slicestream" } }));
      return;
    }

    if (req.method === "GET" && pathname === "/api/series") {
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify([SAMPLE_SERIES]));
      return;
    }

    if (req.method === "GET" && pathname === "/api/series/1.2.3.100") {
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify(SAMPLE_SERIES));
      return;
    }

    if (req.method === "GET" && pathname === "/api/series/1.2.3.100/frames/3") {
      res.writeHead(200, {
        "content-type": "application/octet-stream",
        "x-slicestream-frame-info": JSON.stringify(SAMPLE_FRAME_INFO),
      });
      res.end(Buffer.from([0x01, 0x02, 0x03, 0x04]));
      return;
    }

    if (req.method === "GET" && pathname === "/api/studies") {
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify([SAMPLE_STUDY]));
      return;
    }

    if (req.method === "GET" && pathname === "/api/studies/1.2.3") {
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify(SAMPLE_STUDY));
      return;
    }

    if (req.method === "GET" && pathname === "/api/studies/missing") {
      res.writeHead(404, { "content-type": "text/plain" });
      res.end("study not found");
      return;
    }

    if (req.method === "POST" && pathname === "/api/instances") {
      if (req.headers.authorization !== "Bearer secret-token") {
        res.writeHead(401, { "www-authenticate": "Bearer" });
        res.end("unauthorized");
        return;
      }
      res.writeHead(200, { "content-type": "application/json" });
      res.end(
        JSON.stringify({
          status: "stored",
          sopInstanceUid: "1.2.3.100.1",
          seriesInstanceUid: "1.2.3.100",
          studyInstanceUid: "1.2.3",
        }),
      );
      return;
    }

    if (
      req.method === "POST" &&
      (pathname === "/dicom-web/studies" || pathname === "/dicom-web/studies/1.2.3")
    ) {
      if (req.headers.authorization !== "Bearer secret-token") {
        res.writeHead(401, { "www-authenticate": "Bearer" });
        res.end("unauthorized");
        return;
      }
      if (pathname === "/dicom-web/studies/1.2.3" && body.includes(Buffer.from("CONFLICT"))) {
        res.writeHead(409, { "content-type": "application/dicom+json" });
        res.end(JSON.stringify({ "00081198": { vr: "SQ", Value: [] } }));
        return;
      }
      res.writeHead(200, { "content-type": "application/dicom+json" });
      res.end(
        JSON.stringify({
          "00081190": { vr: "UR", Value: [`${baseUrl}/dicom-web/studies/1.2.3`] },
          "00081199": { vr: "SQ", Value: [] },
        }),
      );
      return;
    }

    if (
      req.method === "GET" &&
      (pathname === "/dicom-web/studies" ||
        pathname === "/dicom-web/series" ||
        pathname === "/dicom-web/studies/1.2.3/series" ||
        pathname === "/dicom-web/instances" ||
        pathname === "/dicom-web/studies/1.2.3/instances" ||
        pathname === "/dicom-web/studies/1.2.3/series/1.2.3.100/instances" ||
        pathname === "/dicom-web/studies/1.2.3/metadata" ||
        pathname === "/dicom-web/studies/1.2.3/series/1.2.3.100/metadata" ||
        pathname === "/dicom-web/studies/1.2.3/series/1.2.3.100/instances/1.2.3.100.1/metadata")
    ) {
      res.writeHead(200, { "content-type": "application/dicom+json" });
      res.end(JSON.stringify([{ "0020000D": { vr: "UI", Value: ["1.2.3"] } }]));
      return;
    }

    if (
      req.method === "GET" &&
      pathname.startsWith("/dicom-web/studies/1.2.3/series/1.2.3.100/instances/1.2.3.100.1/frames/")
    ) {
      if (pathname.endsWith("/rendered")) {
        const isPng = (req.headers.accept ?? "").includes("image/png");
        res.writeHead(200, {
          "content-type": isPng ? "image/png" : "image/jpeg",
        });
        res.end(Buffer.from([0x89, 0x50, 0x4e, 0x47]));
        return;
      }
      if (pathname.endsWith("/thumbnail")) {
        res.writeHead(200, { "content-type": "image/jpeg" });
        res.end(Buffer.from([0xff, 0xd8, 0xff]));
        return;
      }
      res.writeHead(200, { "content-type": "image/jphc; transfer-syntax=1.2.840.10008.1.2.4.202" });
      res.end(Buffer.from([0xff, 0x4f, 0xff, 0x51]));
      return;
    }

    if (
      req.method === "GET" &&
      (pathname === "/dicom-web/studies/1.2.3/rendered" ||
        pathname === "/dicom-web/studies/1.2.3/series/1.2.3.100/rendered" ||
        pathname === "/dicom-web/studies/1.2.3/series/1.2.3.100/instances/1.2.3.100.1/rendered")
    ) {
      res.writeHead(200, { "content-type": "image/jpeg" });
      res.end(Buffer.from([0xff, 0xd8, 0xff, 0xe0]));
      return;
    }

    if (
      req.method === "GET" &&
      (pathname === "/dicom-web/studies/1.2.3/thumbnail" ||
        pathname === "/dicom-web/studies/1.2.3/series/1.2.3.100/thumbnail" ||
        pathname === "/dicom-web/studies/1.2.3/series/1.2.3.100/instances/1.2.3.100.1/thumbnail")
    ) {
      res.writeHead(200, { "content-type": "image/png" });
      res.end(Buffer.from([0x89, 0x50, 0x4e, 0x47]));
      return;
    }

    res.writeHead(404, { "content-type": "text/plain" });
    res.end(`unhandled route: ${req.method} ${url}`);
  });

  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  const addr = server.address();
  assert.ok(addr && typeof addr === "object");
  baseUrl = `http://127.0.0.1:${addr.port}`;
});

after(async () => {
  await new Promise((resolve, reject) =>
    server.close((err) => (err ? reject(err) : resolve())),
  );
});

describe("SlicestreamClient", () => {
  it("fetches openapi, series, and raw frame with x-slicestream-frame-info", async () => {
    requests = [];
    const client = new SlicestreamClient({ baseUrl: `${baseUrl}/` });

    const spec = await client.openapi();
    assert.equal(spec.openapi, "3.1.0");

    const list = await client.listSeries();
    assert.equal(list.length, 1);
    assert.equal(list[0].uid, "1.2.3.100");

    const single = await client.getSeries("1.2.3.100");
    assert.equal(single.sliceCount, 120);

    const frame = await client.getFrame("1.2.3.100", 3);
    assert.deepEqual(frame.info, SAMPLE_FRAME_INFO);
    assert.deepEqual(new Uint8Array(frame.data), new Uint8Array([1, 2, 3, 4]));
    assert.equal(requests.at(-1).headers.authorization, undefined);
  });

  it("queries studies with stability, limit, and offset parameters", async () => {
    requests = [];
    const client = new SlicestreamClient({ baseUrl, token: "secret-token" });

    const studies = await client.listStudies({ stable: true, limit: 25, offset: 10 });
    assert.equal(studies.length, 1);
    assert.equal(studies[0].stable, true);
    assert.equal(requests[0].url, "/api/studies?stable=true&limit=25&offset=10");
    assert.equal(requests[0].headers.authorization, undefined);

    const study = await client.getStudy("1.2.3");
    assert.equal(study.patient_id, "PAT-001");
  });

  it("sends Bearer auth on postInstance and STOW-RS multipart/related", async () => {
    requests = [];
    const client = new SlicestreamClient({ baseUrl, token: "secret-token" });

    const dicomA = new Uint8Array([0x44, 0x49, 0x43, 0x4d, 0x01]);
    const dicomB = new Uint8Array([0x44, 0x49, 0x43, 0x4d, 0x02]);

    const postRes = await client.postInstance(dicomA);
    assert.equal(postRes.status, "stored");
    assert.equal(requests[0].headers.authorization, "Bearer secret-token");
    assert.equal(requests[0].headers["content-type"], "application/dicom");
    assert.deepEqual(new Uint8Array(requests[0].body), dicomA);

    const stowRes = await client.stow([dicomA, dicomB], "1.2.3");
    assert.ok(stowRes["00081190"]);

    const stowReq = requests[1];
    assert.equal(stowReq.url, "/dicom-web/studies/1.2.3");
    assert.equal(stowReq.headers.authorization, "Bearer secret-token");
    const ct = stowReq.headers["content-type"];
    assert.ok(ct.startsWith('multipart/related; type="application/dicom"; boundary='));
    const boundary = ct.split("boundary=")[1];
    const bodyText = stowReq.body.toString("latin1");
    assert.ok(bodyText.includes(`--${boundary}\r\nContent-Type: application/dicom\r\n\r\n`));
    assert.ok(bodyText.includes(`--${boundary}--\r\n`));

    // Without studyUid -> /dicom-web/studies
    await client.stow([dicomA]);
    assert.equal(requests[2].url, "/dicom-web/studies");
  });

  it("encodes QIDO-RS queries and WADO-RS metadata/frames", async () => {
    requests = [];
    const client = new SlicestreamClient({ baseUrl });

    await client.qidoStudies({
      PatientName: "DOE*",
      includefield: ["00081030", "Modality"],
      limit: 50,
      offset: 0,
      fuzzymatching: true,
    });
    const qidoUrl = new URL(requests[0].url, baseUrl);
    assert.equal(qidoUrl.pathname, "/dicom-web/studies");
    assert.equal(qidoUrl.searchParams.get("PatientName"), "DOE*");
    assert.equal(qidoUrl.searchParams.get("includefield"), "00081030,Modality");
    assert.equal(qidoUrl.searchParams.get("limit"), "50");
    assert.equal(qidoUrl.searchParams.get("offset"), "0");
    assert.equal(qidoUrl.searchParams.get("fuzzymatching"), "true");
    assert.equal(requests[0].headers.accept, "application/dicom+json");

    await client.qidoSeries("1.2.3", { Modality: "CT" });
    assert.equal(requests[1].url, "/dicom-web/studies/1.2.3/series?Modality=CT");

    await client.qidoSeries(null, { Modality: "MR" });
    assert.equal(requests[2].url, "/dicom-web/series?Modality=MR");

    await client.qidoInstances("1.2.3", "1.2.3.100", { InstanceNumber: 1 });
    assert.equal(
      requests[3].url,
      "/dicom-web/studies/1.2.3/series/1.2.3.100/instances?InstanceNumber=1",
    );

    await client.wadoMetadata({ studyUid: "1.2.3" });
    assert.equal(requests[4].url, "/dicom-web/studies/1.2.3/metadata");

    await client.wadoMetadata({ studyUid: "1.2.3", seriesUid: "1.2.3.100" });
    assert.equal(requests[5].url, "/dicom-web/studies/1.2.3/series/1.2.3.100/metadata");

    await client.wadoMetadata({
      studyUid: "1.2.3",
      seriesUid: "1.2.3.100",
      sopUid: "1.2.3.100.1",
    });
    assert.equal(
      requests[6].url,
      "/dicom-web/studies/1.2.3/series/1.2.3.100/instances/1.2.3.100.1/metadata",
    );

    const frame = await client.wadoFrame("1.2.3", "1.2.3.100", "1.2.3.100.1", 1, {
      accept: "image/jphc",
    });
    assert.equal(
      requests[7].url,
      "/dicom-web/studies/1.2.3/series/1.2.3.100/instances/1.2.3.100.1/frames/1",
    );
    assert.equal(requests[7].headers.accept, "image/jphc");
    assert.ok(frame.contentType.startsWith("image/jphc"));
    assert.deepEqual(new Uint8Array(frame.data), new Uint8Array([0xff, 0x4f, 0xff, 0x51]));
  });

  it("handles wadoRendered and wadoThumbnail parameters and Accept headers", async () => {
    requests = [];
    const client = new SlicestreamClient({ baseUrl });

    const rendered = await client.wadoRendered({
      studyUid: "1.2.3",
      seriesUid: "1.2.3.100",
      sopUid: "1.2.3.100.1",
      frames: [1, 2],
      format: "png",
      window: { center: 40, width: 400, function: "LINEAR_EXACT" },
      viewport: { width: 512, height: 512, sx: 10, sy: 20, sw: 256, sh: 256 },
      quality: 85,
    });
    assert.equal(rendered.contentType, "image/png");
    const rUrl = new URL(requests[0].url, baseUrl);
    assert.equal(
      rUrl.pathname,
      "/dicom-web/studies/1.2.3/series/1.2.3.100/instances/1.2.3.100.1/frames/1,2/rendered",
    );
    assert.equal(rUrl.searchParams.get("window"), "40,400,LINEAR_EXACT");
    assert.equal(rUrl.searchParams.get("viewport"), "512,512,10,20,256,256");
    assert.equal(rUrl.searchParams.get("quality"), "85");
    assert.equal(
      requests[0].headers.accept,
      'image/png, multipart/related; type="image/png"',
    );

    const thumb = await client.wadoThumbnail({
      studyUid: "1.2.3",
      seriesUid: "1.2.3.100",
      sopUid: "1.2.3.100.1",
      frame: 2,
      format: "jpeg",
      window: "50,350",
      viewport: "128,128",
      quality: 75,
    });
    assert.equal(thumb.contentType, "image/jpeg");
    const tUrl = new URL(requests[1].url, baseUrl);
    assert.equal(
      tUrl.pathname,
      "/dicom-web/studies/1.2.3/series/1.2.3.100/instances/1.2.3.100.1/frames/2/thumbnail",
    );
    assert.equal(tUrl.searchParams.get("window"), "50,350");
    assert.equal(tUrl.searchParams.get("viewport"), "128,128");
    assert.equal(tUrl.searchParams.get("quality"), "75");
    assert.equal(requests[1].headers.accept, "image/jpeg");
  });

  it("maps HTTP errors to SlicestreamHttpError with status and body", async () => {
    const client = new SlicestreamClient({ baseUrl });

    await assert.rejects(
      () => client.getStudy("missing"),
      (err) => {
        assert.ok(err instanceof SlicestreamHttpError);
        assert.equal(err.status, 404);
        assert.equal(err.body, "study not found");
        return true;
      },
    );

    await assert.rejects(
      () => client.postInstance(new Uint8Array([1, 2, 3])),
      (err) => {
        assert.ok(err instanceof SlicestreamHttpError);
        assert.equal(err.status, 401);
        assert.equal(err.body, "unauthorized");
        return true;
      },
    );

    const authed = new SlicestreamClient({ baseUrl, token: "secret-token" });
    await assert.rejects(
      () => authed.stow([Buffer.from("CONFLICT")], "1.2.3"),
      (err) => {
        assert.ok(err instanceof SlicestreamHttpError);
        assert.equal(err.status, 409);
        assert.ok(err.body.includes("00081198"));
        return true;
      },
    );
  });
});
