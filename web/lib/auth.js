// Shared bearer-token helpers for the embedded console (upload, metrics,
// series table, and WebSocket viewer). Pure functions; safe when storage or
// DOM globals are absent (e.g. privacy modes or Node tests).

export const TOKEN_KEY = "slicestream.uploadToken";

function safeGet(storage, key) {
  if (!storage || typeof storage.getItem !== "function") return "";
  try {
    return (storage.getItem(key) ?? "").trim();
  } catch {
    return "";
  }
}

function safeSet(storage, key, value) {
  if (!storage) return;
  try {
    if (value) storage.setItem?.(key, value);
    else storage.removeItem?.(key);
  } catch {
    // Storage unavailable (privacy mode / sandboxed iframe).
  }
}

// Read the saved bearer token: prefers a live input value, then sessionStorage
// (written by upload.js), then localStorage (if pre-populated externally).
export function readSavedToken({ inputValue, session, local } = {}) {
  if (typeof inputValue === "string") {
    const trimmed = inputValue.trim();
    if (trimmed) return trimmed;
  }
  const ses = session !== undefined ? session : globalThis.sessionStorage;
  const fromSession = safeGet(ses, TOKEN_KEY);
  if (fromSession) return fromSession;

  const loc = local !== undefined ? local : globalThis.localStorage;
  return safeGet(loc, TOKEN_KEY);
}

// Persist or clear the token in sessionStorage (and clear any stale copy in
// localStorage when emptying the field).
export function writeSavedToken(value, { session, local } = {}) {
  const trimmed = typeof value === "string" ? value.trim() : "";
  const ses = session !== undefined ? session : globalThis.sessionStorage;
  safeSet(ses, TOKEN_KEY, trimmed);
  if (!trimmed) {
    const loc = local !== undefined ? local : globalThis.localStorage;
    safeSet(loc, TOKEN_KEY, "");
  }
}

// Read the active console token from the `#u-token` input (when mounted) or
// browser storage.
export function getConsoleToken() {
  const inputValue = globalThis.document?.getElementById?.("u-token")?.value;
  return readSavedToken({ inputValue });
}

// Build a headers object containing `Authorization: Bearer <token>` when a
// non-empty token is present, preserving any `extra` headers.
export function authHeaders(token, extra = {}) {
  const headers = { ...extra };
  const trimmed = typeof token === "string" ? token.trim() : "";
  if (trimmed) headers.Authorization = `Bearer ${trimmed}`;
  return headers;
}
