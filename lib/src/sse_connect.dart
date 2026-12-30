import 'dart:async';

import 'package:http/http.dart' as http;

import 'sse_connection.dart';
import 'sse_event.dart';
import 'sse_exception.dart';
import 'sse_reconnect.dart';

/// Connects to a server-sent events endpoint.
///
/// Listening opens the connection and cancelling closes it. Each call is its
/// own connection, so any number can be open at once.
///
/// **Reconnecting.** A `GET` reconnects when the connection drops or the server
/// closes it, sending `Last-Event-ID` so the server can resume. Any other
/// [method] does not, because repeating it may repeat its effect, such as
/// paying for a model's reply twice; pass [reconnect] to change either. The
/// listener sees a gap rather than an error, and [onReconnect] is told of each
/// wait. A status of 204 tells the client to stop, and ends the stream. A
/// `Retry-After` header on a refusal is waited out.
///
/// [retryWhen] overrides which endings are worth another attempt. It is given
/// the error, or `null` when the server closed the stream. `true` also retries
/// a 401, say, once a token has been renewed, `false` gives up, and `null`
/// keeps the built-in answer. It cannot exceed [reconnect], so a `POST` needs
/// both.
///
/// [reconnectSignal] skips the wait, or drops the connection and opens another,
/// each time it emits: wire it to "the network is back" or "the app is in the
/// foreground". It does nothing under a policy that never reconnects, or while
/// a connection is still being opened. A `Retry-After` wait is not cut short.
/// Errors on it are ignored.
///
/// [doneWhen] ends the stream at the event it accepts, such as `[DONE]`,
/// without delivering that event and without reconnecting.
///
/// **Errors.** The stream emits one [SseException] and closes when the
/// connection cannot continue: a 4xx status other than 408 and 429, a response
/// that is not an event stream, or no attempts left.
///
/// [dynamicHeaders] is called before every connection, on top of [headers], so
/// a reconnect can carry a fresh token. If it throws, the stream ends with
/// that error.
///
/// [dynamicUrl] and [dynamicBody] likewise run before every connection, and
/// are given the last event id, for servers that take a cursor in the query or
/// in the body. [dynamicUrl] replaces [url] and [dynamicBody] replaces [body].
///
/// [connectTimeout] limits the wait for the response headers, in place of
/// [idleTimeout]. A connection that times out is retried like any failure.
///
/// [maxEventSize] ends the stream with an [SseConnectionException] when a line
/// or the data of an event grows past it, which guards against a broken server
/// filling memory. It counts characters; a line that never ends is given up on
/// within three times as many bytes.
///
/// [onResponse] sees the status and headers of every response, refusals
/// included. [onComment] sees comment lines, which servers send as keep-alives.
/// [onLastEventId] is told when the resumable id changes, also by a block with
/// no data, which emits no event; it may run before the listener has the event
/// that carried the id. A callback that throws ends the stream with its error.
///
/// [idleTimeout] drops a connection on which nothing has arrived for that
/// long, comments included. Set it above the server's keep-alive interval to
/// notice networks that vanish silently, as on phones.
///
/// [client] is used and left open when given; otherwise the connection has its
/// own. On the web, pass a `BrowserClient` to send cookies across origins.
///
/// ```dart
/// final subscription = sseConnect(
///   Uri.parse('https://api.example.com/chat'),
///   method: 'POST',
///   headers: {'Content-Type': 'application/json'},
///   body: jsonEncode({'prompt': 'Hello', 'stream': true}),
/// ).listen((event) => print(event.data));
///
/// await subscription.cancel(); // closes the connection
/// ```
Stream<SseEvent> sseConnect(
  Uri url, {
  String method = 'GET',
  Map<String, String> headers = const <String, String>{},
  FutureOr<Map<String, String>> Function()? dynamicHeaders,
  String? body,
  String lastEventId = '',
  SseReconnect? reconnect,
  Duration? idleTimeout,
  http.Client? client,
  void Function()? onOpen,
  void Function(int attempt, Duration delay, SseException? error)? onReconnect,
  FutureOr<Uri> Function(String lastEventId)? dynamicUrl,
  FutureOr<String?> Function(String lastEventId)? dynamicBody,
  FutureOr<bool?> Function(SseException? error)? retryWhen,
  Stream<void>? reconnectSignal,
  bool Function(SseEvent event)? doneWhen,
  Duration? connectTimeout,
  int? maxEventSize,
  void Function(int statusCode, Map<String, String> headers)? onResponse,
  void Function(String comment)? onComment,
  void Function(String lastEventId)? onLastEventId,
}) {
  if (maxEventSize != null && maxEventSize < 1) {
    throw ArgumentError.value(maxEventSize, 'maxEventSize', 'must be positive');
  }
  return SseConnection(
    url: url,
    method: method,
    headers: headers,
    dynamicHeaders: dynamicHeaders,
    body: body,
    lastEventId: lastEventId,
    reconnect: reconnect ??
        (method.toUpperCase() == 'GET'
            ? const SseReconnect()
            : const SseReconnect.none()),
    idleTimeout: idleTimeout,
    client: client,
    onOpen: onOpen,
    onReconnect: onReconnect,
    dynamicUrl: dynamicUrl,
    dynamicBody: dynamicBody,
    retryWhen: retryWhen,
    reconnectSignal: reconnectSignal,
    doneWhen: doneWhen,
    connectTimeout: connectTimeout,
    maxEventSize: maxEventSize,
    onResponse: onResponse,
    onComment: onComment,
    onLastEventId: onLastEventId,
  ).stream;
}
