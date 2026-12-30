import 'dart:async';
import 'dart:convert';

import 'package:http/http.dart' as http;

import 'sse_decoder.dart';
import 'sse_event.dart';
import 'sse_exception.dart';
import 'sse_reconnect.dart';
import 'sse_retry_after.dart';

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
/// wait. A status of 204 tells the client to stop, and ends the stream.
///
/// **Errors.** The stream emits one [SseException] and closes when the
/// connection cannot continue: a 4xx status other than 408 and 429, a response
/// that is not an event stream, or no attempts left.
///
/// [dynamicHeaders] is called before every connection, on top of [headers], so
/// a reconnect can carry a fresh token. If it throws, the stream ends with
/// that error.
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
}) =>
    _Connection(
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
    ).stream;

class _Connection {
  _Connection({
    required this.url,
    required this.method,
    required this.headers,
    required this.dynamicHeaders,
    required this.body,
    required this.reconnect,
    required this.idleTimeout,
    required http.Client? client,
    required this.onOpen,
    required this.onReconnect,
    required String lastEventId,
  })  : _givenClient = client,
        _lastEventId = lastEventId;

  static const int _maxErrorBody = 8 * 1024;
  static final RegExp _headerSafe = RegExp(r'^[\x20-\x7E]+$');
  static const Duration _errorBodyTimeout = Duration(seconds: 5);

  final Uri url;
  final String method;
  final Map<String, String> headers;
  final FutureOr<Map<String, String>> Function()? dynamicHeaders;
  final String? body;
  final SseReconnect reconnect;
  final Duration? idleTimeout;
  final void Function()? onOpen;
  final void Function(int, Duration, SseException?)? onReconnect;

  final http.Client? _givenClient;
  late final http.Client _client = _givenClient ?? http.Client();

  late final StreamController<SseEvent> _events = StreamController<SseEvent>(
    onListen: () => unawaited(_run()),
    onPause: () => _lines?.pause(),
    onResume: () => _lines?.resume(),
    onCancel: _cancel,
  );

  bool _isCancelled = false;

  /// Aborts the request in flight. Replaced for every connection, so that a
  /// stream that reconnects for weeks does not pile up listeners.
  Completer<void>? _abort;

  /// Ends the current wait: for the body to finish, or for the next attempt.
  Completer<void>? _wait;
  StreamSubscription<String>? _lines;
  String _lastEventId;
  Duration? _serverDelay;
  int _attempt = 0;

  Stream<SseEvent> get stream => _events.stream;

  Future<void> _run() async {
    try {
      while (!_isCancelled) {
        SseException? error;
        try {
          if (!await _connect()) break;
        } on SseException catch (caught) {
          if (!_isRetryable(caught)) rethrow;
          error = caught;
        }
        if (_isCancelled) break;

        _attempt++;
        Duration? delay =
            reconnect.delayFor(_attempt, serverDelay: _serverDelay);
        if (delay == null) {
          if (error != null) throw error;
          break;
        }
        final Duration asked =
            (error is SseHttpException ? error.retryAfter : null) ??
                Duration.zero;
        if (asked > delay) delay = asked;
        onReconnect?.call(_attempt, delay, error);
        await _sleep(delay);
      }
    } catch (error, stackTrace) {
      if (!_isCancelled) _events.addError(error, stackTrace);
    } finally {
      if (_givenClient == null) _client.close();
      unawaited(_events.close());
    }
  }

  bool _isRetryable(SseException error) => switch (error) {
        SseHttpException() => error.isRetryable,
        SseContentTypeException() => false,
        SseConnectionException() => true,
      };

  Future<void> _sleep(Duration delay) {
    // [onReconnect] may have cancelled.
    if (_isCancelled) return Future<void>.value();
    final Completer<void> elapsed = _wait = Completer<void>();
    final Timer timer = Timer(delay, () => _complete(elapsed));
    return elapsed.future.whenComplete(timer.cancel);
  }

  static void _complete(Completer<void>? completer) {
    if (completer != null && !completer.isCompleted) completer.complete();
  }

  /// Opens one connection and reads it to its end.
  ///
  /// Returns false when the server says not to come back.
  Future<bool> _connect() async {
    final Map<String, String> fresh =
        await dynamicHeaders?.call() ?? const <String, String>{};
    if (_isCancelled) return false;

    final Completer<void> abort = _abort = Completer<void>();
    try {
      final http.StreamedResponse response = await _send(fresh, abort.future);
      if (_isCancelled) {
        // A client that cannot abort still has to let go of the socket.
        await _discard(response.stream);
        return false;
      }
      if (response.statusCode == 204) {
        await _discard(response.stream);
        return false;
      }
      await _check(response);
      try {
        onOpen?.call();
      } catch (_) {
        await _discard(response.stream);
        rethrow;
      }
      await _read(response.stream);
      return true;
    } finally {
      // Also stops a request that timed out.
      _complete(abort);
    }
  }

  /// Closes a response nobody will read. Aborting is not enough before
  /// `http` 1.7, nor with clients that cannot abort.
  Future<void> _discard(Stream<List<int>> bytes) =>
      bytes.listen(null, onError: (_) {}).cancel();

  Future<http.StreamedResponse> _send(
    Map<String, String> fresh,
    Future<void> abortTrigger,
  ) async {
    final http.AbortableRequest request =
        http.AbortableRequest(method, url, abortTrigger: abortTrigger);
    request.headers['Accept'] = 'text/event-stream';
    request.headers.addAll(headers);
    request.headers.addAll(fresh);
    // Other characters are not allowed in a header and would fail every attempt.
    if (_headerSafe.hasMatch(_lastEventId)) {
      request.headers['Last-Event-ID'] = _lastEventId;
    }
    final String? text = body;
    if (text != null) request.body = text;

    final Future<http.StreamedResponse> response = _client.send(request);
    final Duration? limit = idleTimeout;
    try {
      if (limit == null) return await response;
      return await response.timeout(
        limit,
        onTimeout: () {
          // A client that cannot abort may still deliver: let go of it then.
          unawaited(
            response.then<void>(
              (http.StreamedResponse late) => _discard(late.stream),
              onError: (Object _) {},
            ),
          );
          throw TimeoutException('No response', limit);
        },
      );
    } on FormatException {
      rethrow; // An invalid header stays invalid however often it is sent.
    } on Exception catch (error, stackTrace) {
      Error.throwWithStackTrace(SseConnectionException(error), stackTrace);
    }
  }

  Future<void> _check(http.StreamedResponse response) async {
    if (response.statusCode < 200 || response.statusCode > 299) {
      throw SseHttpException(
        response.statusCode,
        headers: response.headers,
        body: await _readErrorBody(response.stream),
      );
    }
    final String? type = response.headers['content-type'];
    final String? mediaType = type?.split(';').first.trim().toLowerCase();
    if (mediaType != 'text/event-stream') {
      await _discard(response.stream);
      throw SseContentTypeException(type);
    }
  }

  /// Reads as much of an error page as is worth showing.
  Future<String> _readErrorBody(Stream<List<int>> stream) async {
    final List<int> bytes = <int>[];
    try {
      await for (final List<int> chunk in stream.timeout(_errorBodyTimeout)) {
        bytes.addAll(chunk);
        if (bytes.length >= _maxErrorBody) break;
      }
    } on Exception {
      // The status is the error to report; its body is a courtesy.
    }
    return utf8.decode(
      bytes.take(_maxErrorBody).toList(),
      allowMalformed: true,
    );
  }

  Future<void> _read(Stream<List<int>> bytes) {
    // [onOpen] may have cancelled.
    if (_isCancelled) return _discard(bytes);
    final Stopwatch open = Stopwatch()..start();
    final Duration? limit = idleTimeout;
    final SseParser parser = SseParser(lastEventId: _lastEventId);
    final Completer<void> done = _wait = Completer<void>();
    final StreamSubscription<String> lines =
        sseLines(limit == null ? bytes : bytes.timeout(limit)).listen(
      (String line) {
        final SseEvent? event = parser.addLine(line);
        _lastEventId = parser.lastEventId;
        _serverDelay = parser.retry ?? _serverDelay;
        if (event == null) return;
        _attempt = 0;
        _events.add(event);
      },
      onError: (Object error, StackTrace stackTrace) {
        if (!done.isCompleted) {
          done.completeError(SseConnectionException(error), stackTrace);
        }
      },
      onDone: () => _complete(done),
      cancelOnError: true,
    );
    if (_events.isPaused) lines.pause();
    _lines = lines;
    return done.future.whenComplete(() {
      _lines = null;
      // A quiet connection that held was a success, though no event came.
      if (open.elapsed >= reconnect.maxDelay) _attempt = 0;
    });
  }

  Future<void> _cancel() async {
    final StreamSubscription<String>? lines = _lines;
    _isCancelled = true;
    _complete(_abort);
    _complete(_wait);
    try {
      await lines?.cancel();
    } on Exception {
      // Closing a connection that already broke is not a failure to report.
    }
  }
}
