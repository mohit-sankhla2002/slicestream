// Stream URL query and flow-control decisions for the viewer (protocol in
// docs/PROTOCOL.md). Pure functions, no DOM.

// Query string of the stream URL: the progressive HTJ2K stream, or the plain
// stream with opt-in credit flow control. The progressive stream is always
// ack-paced, and the server refuses both parameters together, so `credit` is
// dropped when `progressive` is set.
export function streamQuery({ progressive = false, credit = false } = {}) {
  if (progressive) return "?progressive=htj2k";
  return credit ? "?flow=credit" : "";
}

// Whether the client must ack every binary message, from the server's hello:
// progressive streams always, plain streams only when the server confirmed
// credit mode (an older server ignores `?flow=credit` and omits the field).
export function needsAck(hello) {
  return hello?.progressive === "htj2k" || hello?.flow === "credit";
}

// The console opts in to credit flow control with `?flow=credit` in the page
// URL (e.g. `http://host:8080/?flow=credit`); the default stays unpaced.
export function creditFromSearch(search) {
  try {
    return new URLSearchParams(search ?? "").get("flow") === "credit";
  } catch {
    return false;
  }
}
