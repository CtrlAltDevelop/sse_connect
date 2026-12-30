// The fields are the arguments of `sseConnect`, documented there.
// ignore_for_file: public_member_api_docs
import 'dart:async';
import 'dart:convert';

import 'package:http/http.dart' as http;

import 'sse_decoder.dart';
import 'sse_event.dart';
import 'sse_exception.dart';
import 'sse_reconnect.dart';
import 'sse_retry_after.dart';

/// One `sseConnect` call: its requests, one after another. Not exported.
class SseConnection {
  /// Creates a connection that opens once [stream] is listened to.
  SseConnection({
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
    required this.dynamicUrl,
    required this.dynamicBody,
    required this.retryWhen,
    required this.reconnectSignal,
    required this.doneWhen,
    required this.connectTimeout,
    required this.maxEventSize,
    required this.onResponse,
    required this.onComment,
    required this.onLastEventId,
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
  final FutureOr<Uri> Function(String)? dynamicUrl;
  final FutureOr<String?> Function(String)? dynamicBody;
  final FutureOr<bool?> Function(SseException?)? retryWhen;
  final Stream<void>? reconnectSignal;
  final bool Function(SseEvent)? doneWhen;
  final Duration? connectTimeout;
  final int? maxEventSize;
  final void Function(int, Map<String, String>)? onResponse;
  final void Function(String)? onComment;
  final void Function(String)? onLastEventId;

  final http.Client? _givenClient;
  late final http.Client _client = _givenClient ?? http.Client();

  late final StreamController<SseEvent> _events = StreamController<SseEvent>(
    onListen: _start,
    onPause: () => _lines?.pause(),
    onResume: () => _lines?.resume(),
    onCancel: _cancel,
  );

  bool _isCancelled = false;

  /// Aborts the request in flight. Replaced for every connection, so that a
  /// stream that reconnects for weeks does not pile up listeners.
  Completer<void>? _abort;

  /// Ends the wait for the body to finish.
  Completer<void>? _reading;

  /// Ends the wait for the next attempt.
  Completer<void>? _sleeping;
  bool _isSkippable = true;
  StreamSubscription<void>? _signal;
  bool _isRestarting = false;
  bool _isDone = false;
  StreamSubscription<String>? _lines;
  String _lastEventId;
  Duration? _serverDelay;
  int _attempt = 0;

  /// The events of every request this connection makes.
  Stream<SseEvent> get stream => _events.stream;

  void _start() {
    try {
      _signal = reconnectSignal?.listen((_) => _restart(), onError: (_) {});
    } catch (error, stackTrace) {
      // A single-subscription signal that was already used.
      _events.addError(error, stackTrace);
      unawaited(_events.close());
      return;
    }
    unawaited(_run());
  }

  /// Comes back at once: the caller knows something has changed.
  void _restart() {
    if (reconnect.delayFor(1) == null) return;
    final Completer<void>? sleeping = _sleeping;
    if (sleeping != null && !sleeping.isCompleted) {
      if (_isSkippable) sleeping.complete();
      return;
    }
    final Completer<void>? reading = _reading;
    if (reading != null && !reading.isCompleted) {
      _isRestarting = true;
      reading.complete();
    }
  }

  Future<void> _run() async {
    try {
      while (!_isCancelled) {
        SseException? error;
        StackTrace? trace;
        try {
          if (!await _connect()) break;
        } on SseException catch (caught, stackTrace) {
          error = caught;
          trace = stackTrace;
        }
        if (_isCancelled) break;

        if (_isRestarting) {
          _isRestarting = false;
          _attempt = 1;
          onReconnect?.call(_attempt, Duration.zero, null);
          continue;
        }

        Duration? delay =
            reconnect.delayFor(_attempt + 1, serverDelay: _serverDelay);
        final bool again = delay != null && await _shouldRetry(error);
        if (_isCancelled) break;
        if (!again) {
          if (error != null) Error.throwWithStackTrace(error, trace!);
          break;
        }
        _attempt++;
        final Duration asked =
            (error is SseHttpException ? error.retryAfter : null) ??
                Duration.zero;
        if (asked > delay) delay = asked;
        onReconnect?.call(_attempt, delay, error);
        // [reconnectSignal] may shorten the backoff, not what the server asked.
        if (asked > Duration.zero) await _sleep(asked, skippable: false);
        await _sleep(delay - asked);
      }
    } catch (error, stackTrace) {
      if (!_isCancelled) _events.addError(error, stackTrace);
    } finally {
      unawaited(_signal?.cancel());
      if (_givenClient == null) _client.close();
      unawaited(_events.close());
    }
  }

  Future<bool> _shouldRetry(SseException? error) async =>
      await retryWhen?.call(error) ?? (error == null || _isRetryable(error));

  bool _isRetryable(SseException error) => switch (error) {
        SseHttpException() => error.isRetryable,
        SseContentTypeException() => false,
        // The same event would be too large every time.
        SseConnectionException() => error.cause is! SseSizeLimit,
      };

  Future<void> _sleep(Duration delay, {bool skippable = true}) {
    _isSkippable = skippable;
    // [onReconnect] may have cancelled.
    if (_isCancelled) return Future<void>.value();
    final Completer<void> elapsed = _sleeping = Completer<void>();
    final Timer timer = Timer(delay, () => _complete(elapsed));
    return elapsed.future.whenComplete(timer.cancel);
  }

  static void _complete(Completer<void>? completer) {
    if (completer != null && !completer.isCompleted) completer.complete();
  }

  /// Opens one connection and reads it to its end.
  ///
  /// Returns false when there is no coming back.
  Future<bool> _connect() async {
    final Map<String, String> fresh =
        await dynamicHeaders?.call() ?? const <String, String>{};
    final Uri target = await dynamicUrl?.call(_lastEventId) ?? url;
    final String? text =
        dynamicBody == null ? body : await dynamicBody!(_lastEventId);
    if (_isCancelled) return false;

    final Completer<void> abort = _abort = Completer<void>();
    try {
      final http.StreamedResponse response =
          await _send(target, fresh, text, abort.future);
      if (_isCancelled) {
        // A client that cannot abort still has to let go of the socket.
        await _discard(response.stream);
        return false;
      }
      await _notify(
        response,
        () => onResponse?.call(response.statusCode, response.headers),
      );
      // [onResponse] may have cancelled.
      if (_isCancelled || response.statusCode == 204) {
        await _discard(response.stream);
        return false;
      }
      await _check(response);
      await _notify(response, () => onOpen?.call());
      await _read(response.stream);
      return !_isDone;
    } finally {
      // Also stops a request that timed out.
      _complete(abort);
    }
  }

  /// Runs a callback, letting go of [response] if it throws.
  Future<void> _notify(
    http.StreamedResponse response,
    void Function() callback,
  ) async {
    try {
      callback();
    } catch (_) {
      await _discard(response.stream);
      rethrow;
    }
  }

  /// Closes a response nobody will read. Aborting is not enough before
  /// `http` 1.7, nor with clients that cannot abort.
  Future<void> _discard(Stream<List<int>> bytes) =>
      bytes.listen(null, onError: (_) {}).cancel();

  Future<http.StreamedResponse> _send(
    Uri target,
    Map<String, String> fresh,
    String? text,
    Future<void> abortTrigger,
  ) async {
    final http.AbortableRequest request =
        http.AbortableRequest(method, target, abortTrigger: abortTrigger);
    request.headers['Accept'] = 'text/event-stream';
    request.headers.addAll(headers);
    request.headers.addAll(fresh);
    // Other characters are not allowed in a header and would fail every attempt.
    if (_headerSafe.hasMatch(_lastEventId)) {
      request.headers['Last-Event-ID'] = _lastEventId;
    }
    if (text != null) request.body = text;

    final Future<http.StreamedResponse> response = _client.send(request);
    final Duration? limit = connectTimeout ?? idleTimeout;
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
    final int? size = maxEventSize;
    final SseParser parser =
        SseParser(lastEventId: _lastEventId, maxEventSize: size);
    final Completer<void> done = _reading = Completer<void>();

    Stream<List<int>> source = limit == null ? bytes : bytes.timeout(limit);
    if (size != null) source = limitLines(source, size);
    final StreamSubscription<String> lines = sseLines(source).listen(
      (String line) {
        // The rest of a chunk still arrives after the end was decided.
        if (done.isCompleted) return;
        try {
          _take(line, parser, done);
        } on SseSizeLimit catch (error, stackTrace) {
          done.completeError(SseConnectionException(error), stackTrace);
        } catch (error, stackTrace) {
          done.completeError(error, stackTrace);
        }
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
      // Needed when the body has not ended by itself.
      unawaited(lines.cancel().catchError((Object _) {}));
      // A quiet connection that held was a success, though no event came.
      if (open.elapsed >= reconnect.maxDelay) _attempt = 0;
    });
  }

  void _take(String line, SseParser parser, Completer<void> done) {
    if (onComment != null && line.startsWith(':')) {
      onComment!(line.substring(line.startsWith(' ', 1) ? 2 : 1));
    }
    final SseEvent? event = parser.addLine(line);
    _serverDelay = parser.retry ?? _serverDelay;
    if (parser.lastEventId != _lastEventId) {
      _lastEventId = parser.lastEventId;
      onLastEventId?.call(_lastEventId);
    }
    // A callback may have cancelled.
    if (event == null || _isCancelled) return;
    _attempt = 0;
    if (doneWhen?.call(event) ?? false) {
      _isDone = true;
      _complete(done);
      return;
    }
    _events.add(event);
  }

  Future<void> _cancel() async {
    final StreamSubscription<String>? lines = _lines;
    _isCancelled = true;
    _complete(_abort);
    _complete(_reading);
    _complete(_sleeping);
    unawaited(_signal?.cancel());
    try {
      await lines?.cancel();
    } on Exception {
      // Closing a connection that already broke is not a failure to report.
    }
  }
}
