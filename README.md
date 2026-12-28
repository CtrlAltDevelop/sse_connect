# sse_connect

<p align="center">
  <a href="https://ctrlaltdev.me/sse_connect/">
    <img src="https://img.shields.io/badge/%E2%96%B6_LIVE_DEMO-Try_it_in_your_browser-0175C2?style=for-the-badge&logo=dart&logoColor=white&labelColor=0F172A" alt="Live demo: try it in your browser" height="44">
  </a>
</p>

Drop the connection and watch the client come back for what it missed.

[![pub package](https://img.shields.io/pub/v/sse_connect.svg)](https://pub.dev/packages/sse_connect)
[![CI](https://github.com/CtrlAltDevelop/sse_connect/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/CtrlAltDevelop/sse_connect/actions/workflows/ci.yml?query=branch%3Amain)
[![license: BSD-3-Clause](https://img.shields.io/badge/license-BSD--3--Clause-blue.svg)](https://github.com/CtrlAltDevelop/sse_connect/blob/main/LICENSE)

A server-sent events (SSE) client for Dart and Flutter that is just a
`Stream`. Listening connects, cancelling disconnects.

```dart
final events = sseConnect(Uri.parse('https://example.com/events'));

final subscription = events.listen((event) {
  print('${event.event}: ${event.data}');
});

await subscription.cancel(); // the socket is closed
```

- `GET`, `POST` or any other method, with headers and a body.
- Reconnects with backoff, and resumes with `Last-Event-ID`.
- As many connections at once as you like: there is no shared instance.
- Typed errors that say what failed.
- Android, iOS, desktop, web, servers and CLIs. Pure Dart, and its only
  dependency is [`http`](https://pub.dev/packages/http).

## Install

```bash
dart pub add sse_connect
```

Requires Dart 3.4 or newer (Flutter 3.22 or newer).

## Streaming a reply from an LLM

```dart
final events = sseConnect(
  Uri.parse('https://api.example.com/v1/chat'),
  method: 'POST',
  headers: {'Content-Type': 'application/json'},
  dynamicHeaders: () async => {'Authorization': 'Bearer ${await token()}'},
  body: jsonEncode({'prompt': 'Hello', 'stream': true}),
);

await for (final event in events) {
  if (event.data == '[DONE]') break; // some APIs end this way
  append(jsonDecode(event.data));
}
```

A `POST` is not repeated when the connection drops, because that could pay for
the same reply twice. Pass `reconnect: const SseReconnect()` if yours is safe
to repeat.

If the reply is itself JSON, `partialJson()` from
[`safe_json_cast`](https://pub.dev/packages/safe_json_cast) reads it while it
is still arriving.

## Reconnecting

A `GET` reconnects when the connection drops, when the server closes it, and on
status 408, 429 and 5xx. The listener sees a gap, not an error.

```dart
sseConnect(
  url,
  reconnect: const SseReconnect(maxAttempts: 5), // default: no limit
  idleTimeout: const Duration(seconds: 45),
  onOpen: () => showOnline(),
  onReconnect: (attempt, delay, error) => showOffline(retryIn: delay),
);
```

- The wait starts at 1 second, or at what the server asks for with `retry:`,
  and doubles up to 30, or to the server's own value if that is longer.
  Receiving an event starts the count again, and so does a connection that lasts
  for `maxDelay`.
- `idleTimeout` is off by default. Turn it on for phones, where a network can
  vanish without closing the socket, and set it above the server's keep-alive
  interval.
- `dynamicHeaders` runs before every connection, so a reconnect carries a fresh
  token.
- A server stops the client for good by answering 204.
- An id with characters a header cannot carry, such as `é`, is not sent back.
- To resume after a restart, store `event.id` and pass it as `lastEventId`.

## Errors

The stream emits one error and closes when it cannot continue:

| Exception                 | When                                                  |
| ------------------------- | ----------------------------------------------------- |
| `SseHttpException`        | a status other than 2xx; has `statusCode` and `body`  |
| `SseContentTypeException` | the response is not `text/event-stream`               |
| `SseConnectionException`  | the network failed or went idle; see `cause`          |

They share the sealed type `SseException`, so a `switch` over them is checked
for completeness.

## On the web

It uses `fetch`, not the browser's `EventSource`, which is why headers and
`POST` work there too. Two things follow from the browser's rules:

- Across origins, the server has to allow your headers through CORS, including
  `Last-Event-ID` if it sends ids.
- Cookies are only sent to your own origin. For others, pass
  `client: BrowserClient()..withCredentials = true` from
  `package:http/browser_client.dart`.

A CORS refusal looks like any network failure to the page, so it is retried.
Log `onReconnect` while setting up.

## With another HTTP package

`SseDecoder` turns any stream of bytes into events:

```dart
const SseDecoder().bind(byteStream).listen(print);
```

With `dio`, `byteStream` is `response.data!.stream` of a request made with
`ResponseType.stream`.

## Moving from flutter_client_sse

| `flutter_client_sse`                          | `sse_connect`                             |
| --------------------------------------------- | ----------------------------------------- |
| `SSEClient.subscribeToSSE(method:, url:, …)`  | `sseConnect(Uri.parse(url), method: …)`   |
| `SSEClient.unsubscribeFromSSE()`              | `subscription.cancel()`                   |
| `SSERequestType.POST`                         | `'POST'`                                  |
| `body: {…}`                                   | `body: jsonEncode({…})`                   |

## Testing your code

Pass a `MockClient.streaming` from `package:http/testing.dart` as `client`.

## Contributing

Issues and pull requests are welcome on
[GitHub](https://github.com/CtrlAltDevelop/sse_connect).

```bash
dart format . && dart analyze --fatal-infos && dart test && dart test -p chrome
```

## Licence

BSD-3-Clause — see [LICENSE](LICENSE).
