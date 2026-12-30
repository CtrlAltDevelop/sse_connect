import 'dart:async';
import 'dart:convert';

import 'package:http/http.dart' as http;
import 'package:http/testing.dart';
import 'package:sse_connect/sse_connect.dart';
import 'package:test/test.dart';

const fast = SseReconnect(maxDelay: Duration(milliseconds: 10));
const slow = SseReconnect(
  initialDelay: Duration(hours: 1),
  maxDelay: Duration(hours: 1),
);
final url = Uri.parse('https://example.com/events');

http.StreamedResponse ok(String body) => http.StreamedResponse(
      Stream.value(utf8.encode(body)),
      200,
      headers: {'content-type': 'text/event-stream'},
    );

http.StreamedResponse status(int code, [Map<String, String>? headers]) =>
    http.StreamedResponse(const Stream.empty(), code, headers: headers ?? {});

/// Answers each request in turn, then 204.
MockClient serve(
  List<http.StreamedResponse Function()> answers, [
  List<http.BaseRequest>? seen,
  List<String>? bodies,
]) {
  var count = 0;
  return MockClient.streaming((request, body) async {
    seen?.add(request);
    bodies?.add(await body.bytesToString());
    return count < answers.length ? answers[count++]() : status(204);
  });
}

/// A body that stays open until cancelled.
StreamController<List<int>> open(Completer<void> cancelled, String first) {
  final body = StreamController<List<int>>(onCancel: cancelled.complete);
  body.add(utf8.encode(first));
  return body;
}

http.StreamedResponse live(Stream<List<int>> body) => http.StreamedResponse(
      body,
      200,
      headers: {'content-type': 'text/event-stream'},
    );

void main() {
  test('reports comments, ids without data and responses', () async {
    final comments = <String>[];
    final ids = <String>[];
    final codes = <int>[];

    final events = await sseConnect(
      url,
      reconnect: fast,
      client: serve([() => ok(':ping\n: two\nid: 1\n\nid: 2\ndata: a\n\n')]),
      onComment: comments.add,
      onLastEventId: ids.add,
      onResponse: (code, _) => codes.add(code),
    ).toList();

    expect(events.map((e) => e.data), ['a']);
    expect(comments, ['ping', 'two']);
    expect(ids, ['1', '2']);
    expect(codes, [200, 204]);
  });

  test('a callback that throws ends the stream with its error', () async {
    final events = sseConnect(
      url,
      client: serve([() => ok(':ping\ndata: a\n\n')]),
      onComment: (_) => throw StateError('boom'),
    );

    await expectLater(
        events, emitsInOrder([emitsError(isStateError), emitsDone]));
  });

  test('doneWhen ends the stream and closes the open body', () async {
    final cancelled = Completer<void>();
    final seen = <http.BaseRequest>[];
    final body = open(cancelled, 'data: a\n\ndata: [DONE]\n\ndata: b\n\n');

    final events = await sseConnect(
      url,
      client: serve([() => live(body.stream)], seen),
      doneWhen: (e) => e.data == '[DONE]',
    ).toList();

    expect(events.map((e) => e.data), ['a']);
    expect(seen, hasLength(1));
    await cancelled.future;
  });

  test('dynamicUrl and dynamicBody are given the last id', () async {
    final seen = <http.BaseRequest>[];
    final bodies = <String>[];

    await sseConnect(
      url,
      method: 'POST',
      reconnect: fast,
      client: serve([() => ok('id: 7\ndata: a\n\n')], seen, bodies),
      dynamicUrl: (id) => url.replace(queryParameters: {'after': id}),
      dynamicBody: (id) async => 'after=$id',
    ).drain<void>();

    expect(seen.map((r) => r.url.query), ['after', 'after=7']);
    expect(bodies, ['after=', 'after=7']);
  });

  test('retryWhen can retry a refusal that would end the stream', () async {
    final asked = <int?>[];

    final events = await sseConnect(
      url,
      reconnect: fast,
      client: serve([() => status(401), () => ok('data: a\n\n')]),
      retryWhen: (error) {
        asked.add((error as SseHttpException?)?.statusCode);
        return true;
      },
    ).toList();

    expect(events.single.data, 'a');
    expect(asked, [401, null]);
  });

  test('retryWhen can give up on an error or a closed stream', () async {
    await expectLater(
      sseConnect(
        url,
        client: serve([() => status(503)]),
        retryWhen: (_) => false,
      ),
      emitsInOrder([emitsError(isA<SseHttpException>()), emitsDone]),
    );
    final events = await sseConnect(
      url,
      client: serve([() => ok('data: a\n\n')]),
      retryWhen: (_) async => false,
    ).toList();
    expect(events, hasLength(1));
  });

  test('reconnectSignal skips the wait', () async {
    final signal = StreamController<void>.broadcast();

    final events = await sseConnect(
      url,
      reconnect: slow,
      client: serve([() => status(503), () => ok('data: a\n\n')]),
      reconnectSignal: signal.stream,
      onReconnect: (_, __, ___) => Timer.run(() => signal.add(null)),
    ).take(1).toList();

    expect(events.single.data, 'a');
    expect(signal.hasListener, isFalse);
  });

  test('reconnectSignal replaces a live connection at once', () async {
    final signal = StreamController<void>();
    final cancelled = Completer<void>();
    final body = open(cancelled, 'id: 1\ndata: a\n\n');
    final seen = <http.BaseRequest>[];
    final waits = <(int, Duration)>[];

    final events = await sseConnect(
      url,
      reconnect: slow,
      client: serve([() => live(body.stream), () => ok('data: b\n\n')], seen),
      reconnectSignal: signal.stream,
      onReconnect: (attempt, delay, _) => waits.add((attempt, delay)),
    )
        .map((e) {
          if (e.data == 'a') signal.add(null);
          return e.data;
        })
        .take(2)
        .toList();

    expect(events, ['a', 'b']);
    expect(waits, [(1, Duration.zero)]);
    expect(seen.last.headers['Last-Event-ID'], '1');
    await cancelled.future;
  });

  test('reconnectSignal does not end a stream that never reconnects', () async {
    final signal = StreamController<void>();
    final body = StreamController<List<int>>();
    body.add(utf8.encode('data: a\n\n'));

    final events = await sseConnect(
      url,
      method: 'POST',
      client: serve([() => live(body.stream)]),
      reconnectSignal: signal.stream,
    ).map((e) {
      if (e.data == 'a') {
        signal.add(null);
        Timer(const Duration(milliseconds: 20), () {
          body.add(utf8.encode('data: b\n\n'));
          body.close();
        });
      }
      return e.data;
    }).toList();

    expect(events, ['a', 'b']);
  });

  test('connectTimeout fails and lets go of a response that comes late',
      () async {
    final released = Completer<void>();
    final body = StreamController<List<int>>(onCancel: released.complete);
    final client = MockClient.streaming((_, __) async {
      await Future<void>.delayed(const Duration(milliseconds: 40));
      return live(body.stream);
    });

    await expectLater(
      sseConnect(
        url,
        client: client,
        reconnect: const SseReconnect.none(),
        connectTimeout: const Duration(milliseconds: 5),
      ),
      emitsInOrder([emitsError(isA<SseConnectionException>()), emitsDone]),
    );
    await released.future;
  });

  for (final (name, text) in [
    ('an endless line', 'data: ${'x' * 40}'),
    ('a long comment', ': ${'x' * 40}\n\n'),
    ('many data lines', 'data: xxxxxx\ndata: xxxxxx\ndata: xxxxxx\n\n'),
  ]) {
    test('maxEventSize ends the stream on $name, without retrying', () async {
      final seen = <http.BaseRequest>[];
      await expectLater(
        sseConnect(url,
            maxEventSize: 16, client: serve([() => ok(text)], seen)),
        emitsInOrder([emitsError(isA<SseConnectionException>()), emitsDone]),
      );
      expect(seen, hasLength(1));
    });
  }

  test('maxEventSize allows events up to it', () async {
    final events = await sseConnect(
      url,
      maxEventSize: 16,
      reconnect: fast,
      client:
          serve([() => ok('data: 1234567\ndata: 12345678\n\ndata: ok\n\n')]),
    ).toList();

    expect(events.map((e) => e.data), ['1234567\n12345678', 'ok']);
    expect(() => sseConnect(url, maxEventSize: 0), throwsArgumentError);
  });

  test('waits out Retry-After', () async {
    final waits = <Duration>[];

    final seen = <http.BaseRequest>[];
    final signal = StreamController<void>();

    final subscription = sseConnect(
      url,
      reconnect: fast,
      client: serve([
        () => status(429, {'retry-after': '3600'}),
      ], seen),
      reconnectSignal: signal.stream,
      onReconnect: (_, delay, __) {
        waits.add(delay);
        Timer.run(() => signal.add(null));
      },
    ).listen(null);
    await Future<void>.delayed(const Duration(milliseconds: 100));
    await subscription.cancel();

    expect(waits, [const Duration(hours: 1)]);
    // The signal does not cut the server's wait short.
    expect(seen, hasLength(1));
  });

  test('retryWhen answering null keeps the built-in behaviour', () async {
    final seen = <http.BaseRequest>[];

    await expectLater(
      sseConnect(
        url,
        reconnect: fast,
        client: serve([() => status(503), () => status(404)], seen),
        retryWhen: (_) => null,
      ),
      emitsInOrder([emitsError(isA<SseHttpException>()), emitsDone]),
    );
    expect(seen, hasLength(2));
  });

  test('cancelling from onResponse does not call onOpen', () async {
    final released = Completer<void>();
    final body = open(released, 'data: a\n\n');
    var opened = false;
    late StreamSubscription<SseEvent> subscription;

    subscription = sseConnect(
      url,
      client: serve([() => live(body.stream)]),
      onResponse: (_, __) => unawaited(subscription.cancel()),
      onOpen: () => opened = true,
    ).listen(null);
    await released.future;
    await Future<void>.delayed(Duration.zero);

    expect(opened, isFalse);
  });

  test('maxEventSize gives up on a line that never ends', () async {
    final cancelled = Completer<void>();
    final body = open(cancelled, 'data: ${'x' * 100}');

    await expectLater(
      sseConnect(url,
          maxEventSize: 16, client: serve([() => live(body.stream)])),
      emitsInOrder([emitsError(isA<SseConnectionException>()), emitsDone]),
    );
    await cancelled.future;
  });

  test('maxEventSize does not depend on how the bytes are split', () async {
    // 16 characters, 26 bytes.
    final bytes = utf8.encode('data: ${'é' * 10}\n\n');
    final body = Stream.fromIterable([bytes.sublist(0, 25), bytes.sublist(25)]);

    final events = await sseConnect(
      url,
      maxEventSize: 16,
      reconnect: const SseReconnect.none(),
      client: serve([() => live(body)]),
    ).toList();

    expect(events.single.data, 'é' * 10);
  });

  test('cancelling from onReconnect does not wait out the delay', () async {
    final timers = <Duration>[];
    late StreamSubscription<SseEvent> subscription;

    await runZoned(
      () async {
        final cancelled = Completer<void>();
        subscription = sseConnect(
          url,
          reconnect: slow,
          client: serve([() => status(503)]),
          onReconnect: (_, __, ___) {
            unawaited(subscription.cancel());
            cancelled.complete();
          },
        ).listen(null);
        await cancelled.future;
        await Future<void>.delayed(Duration.zero);
      },
      zoneSpecification: ZoneSpecification(
        createTimer: (self, parent, zone, duration, callback) {
          timers.add(duration);
          return parent.createTimer(zone, duration, callback);
        },
      ),
    );

    expect(timers.where((d) => d > const Duration(minutes: 1)), isEmpty);
  });

  test('reads Retry-After as seconds or a date', () {
    Duration? read(String value, [String? date]) => SseHttpException(
          429,
          headers: {'retry-after': value, if (date != null) 'date': date},
        ).retryAfter;

    expect(read('120'), const Duration(minutes: 2));
    expect(read('99999999999999999999'), const Duration(days: 1));
    expect(
      read('Wed, 30 Dec 2026 10:01:00 GMT', 'Wed, 30 Dec 2026 10:00:00 GMT'),
      const Duration(minutes: 1),
    );
    expect(read('Wed, 30 Dec 2000 10:00:00 GMT'), Duration.zero);
    expect(read('soon'), isNull);
    expect(read('-1'), isNull);
    expect(const SseHttpException(429).retryAfter, isNull);
  });

  test('SseEncoder writes what SseDecoder reads', () async {
    const encoder = SseEncoder();
    const events = [
      SseEvent(data: ' a\nb', event: 'tick', id: '1'),
      SseEvent(data: '', id: '1'),
    ];

    final read = await const SseDecoder()
        .bind(encoder.bind(Stream.fromIterable(events)))
        .toList();

    expect(read.map((e) => (e.event, e.id, e.data)),
        events.map((e) => (e.event, e.id, e.data)));
    expect(
      encoder.encode(const SseEvent(data: 'x'),
          retry: const Duration(seconds: 2)),
      'retry: 2000\ndata: x\n\n',
    );
    expect(encoder.comment('a\nb'), ': a\n: b\n');
    expect(encoder.comment(), ': \n');
    for (final bad in const [
      SseEvent(data: '', event: 'a\nb'),
      SseEvent(data: '', id: 'a\rb'),
      SseEvent(data: '', id: 'a\u0000'),
    ]) {
      expect(() => encoder.encode(bad), throwsArgumentError);
    }
  });
}
