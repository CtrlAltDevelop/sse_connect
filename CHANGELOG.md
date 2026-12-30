## 0.2.0 - 2026-12-30

- New `sseConnect` arguments: `retryWhen`, `reconnectSignal`, `doneWhen`,
  `dynamicUrl`, `dynamicBody`, `connectTimeout`, `maxEventSize`, `onResponse`,
  `onComment` and `onLastEventId`.
- New `SseEncoder`, which writes events and comments in the wire format.
- New `SseHttpException.retryAfter`.
- A `Retry-After` header is now waited out before reconnecting.
- Fixed: cancelling from `onReconnect` still started the reconnect timer, which
  held the client open and kept a command-line program alive for the delay.
- Fixed: a response arriving after the wait for it timed out was never closed
  by clients that cannot abort a request.
- Slightly faster parsing: one string copy fewer per line.

## 0.1.0

- First version: `sseConnect`, `SseDecoder`, `SseReconnect` and typed errors.
