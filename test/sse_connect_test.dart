@TestOn('vm')
library;

import 'dart:async';
import 'dart:convert';
import 'dart:io';

import 'package:http/http.dart' as http;
import 'package:http/testing.dart';
import 'package:sse_connect/sse_connect.dart';
import 'package:test/test.dart';

const fast = SseReconnect(maxDelay: Duration(milliseconds: 10));

void main() {
  late HttpServer server;
  late Uri url;
  late List<HttpRequest> requests;
  late Future<void> Function(HttpRequest request, int number) handler;

  setUp(() async {
    requests = [];
    server = await HttpServer.bind(InternetAddress.loopbackIPv4, 0);
    url = Uri.parse('http://127.0.0.1:${server.port}/events?token=s3cret');
    server.listen((request) async {
      requests.add(request);
      try {
        await handler(request, requests.length);
      } on Object {
        // The client went away, which several tests do on purpose.
      }
    });
  });

  tearDown(() => server.close(force: true));

  Future<void> send(HttpRequest request, String text,
      {bool close = true}) async {
    request.response
      ..bufferOutput = false
      ..headers.set('content-type', 'text/event-stream; charset=utf-8')
      ..write(text);
    await request.response.flush();
    if (close) await request.response.close();
  }

  /// Completes when the server sees the client's socket close.
  Future<void> hold(HttpRequest request, Completer<void> closed) async {
    final socket = await request.response.detachSocket(writeHeaders: false);
    socket.write('HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\n\r\n'
        'data: a\n\n');
    await socket.flush();
    socket.listen((_) {}, onDone: closed.complete, onError: (_) {});
  }

  test('streams events with the headers asked for', () async {
    handler = (request, _) => send(request, 'id: 1\ndata: a\n\ndata: b\n\n');

    final events = await sseConnect(
      url,
      headers: {'X-One': '1', 'X-Two': 'old'},
      dynamicHeaders: () async => {'X-Two': 'new'},
      reconnect: const SseReconnect.none(),
    ).toList();

    expect(events.map((e) => e.data), ['a', 'b']);
    final sent = requests.single.headers;
    expect(sent.value('accept'), 'text/event-stream');
    expect(sent.value('x-one'), '1');
    expect(sent.value('x-two'), 'new');
    expect(sent.value('last-event-id'), isNull);
  });

  test('does not repeat a POST by default', () async {
    String? body;
    handler = (request, _) async {
      body = await utf8.decodeStream(request);
      await send(request, 'data: a\n\n');
    };

    final events =
        await sseConnect(url, method: 'POST', body: '{"q":"é"}').toList();

    expect(events.single.data, 'a');
    expect(body, '{"q":"é"}');
    expect(requests, hasLength(1));
  });

  test('reconnects a GET, resuming after the last event', () async {
    var token = 0;
    handler = (request, number) => number < 3
        ? send(request, 'id: $number\ndata: $number\n\nid: 9\ndata: cut')
        : (request.response..statusCode = 204).close();

    final events = await sseConnect(
      url,
      lastEventId: '0',
      reconnect: fast,
      dynamicHeaders: () => {'x-token': '${++token}'},
    ).toList();

    expect(events.map((e) => e.data), ['1', '2']);
    expect(
        requests.map((r) => r.headers.value('last-event-id')), ['0', '1', '2']);
    expect(requests.map((r) => r.headers.value('x-token')), ['1', '2', '3']);
  });

  test('retries 503 and reports each wait', () async {
    handler = (request, number) => number < 3
        ? (request.response..statusCode = 503).close()
        : send(request, 'data: up\n\n', close: false);
    final waits = <(int, int?)>[];

    final event = await sseConnect(
      url,
      reconnect: fast,
      onReconnect: (attempt, _, error) =>
          waits.add((attempt, (error as SseHttpException?)?.statusCode)),
    ).first;

    expect(event.data, 'up');
    expect(waits, [(1, 503), (2, 503)]);
  });

  test('counts attempts from the last event, then gives up', () async {
    handler = (request, number) => number == 2
        ? send(request, 'data: a\n\n')
        : (request.response..statusCode = 500).close();
    final attempts = <int>[];

    final stream = sseConnect(
      url,
      reconnect: const SseReconnect(
        maxDelay: Duration(milliseconds: 5),
        maxAttempts: 2,
      ),
      onReconnect: (attempt, _, __) => attempts.add(attempt),
    );

    await expectLater(
      stream.map((e) => e.data),
      emitsInOrder([
        'a',
        emitsError(isA<SseHttpException>()),
        emitsDone,
      ]),
    );
    expect(attempts, [1, 1, 2]);
  });

  test('ends on a 401 with its body, without the URL', () async {
    handler = (request, _) async {
      request.response
        ..statusCode = 401
        ..write('no ${'x' * 20000}');
      await request.response.close();
    };

    await expectLater(
      sseConnect(url),
      emitsInOrder([
        emitsError(
          isA<SseHttpException>()
              .having((e) => e.statusCode, 'status', 401)
              .having((e) => e.body, 'body', startsWith('no x'))
              .having((e) => e.body.length, 'length', 8192)
              .having((e) => '$e', 'text', isNot(contains('s3cret'))),
        ),
        emitsDone,
      ]),
    );
    expect(requests, hasLength(1));
  });

  test('ends on a response that is not an event stream', () async {
    handler = (request, _) async {
      request.response.headers.contentType = ContentType.html;
      request.response.write('<html>');
      await request.response.close();
    };

    await expectLater(
      sseConnect(url),
      emitsInOrder([emitsError(isA<SseContentTypeException>()), emitsDone]),
    );
  });

  test('wraps a refused connection', () async {
    await server.close(force: true);

    await expectLater(
      sseConnect(url, reconnect: const SseReconnect.none()),
      emitsInOrder([
        emitsError(
          isA<SseConnectionException>()
              .having((e) => e.cause, 'cause', isA<http.ClientException>()),
        ),
        emitsDone,
      ]),
    );
  });

  test('ends with the error dynamicHeaders throws', () async {
    await expectLater(
      sseConnect(url, dynamicHeaders: () => throw StateError('signed out')),
      emitsInOrder([emitsError(isStateError), emitsDone]),
    );
  });

  for (final ownClient in [true, false]) {
    test('cancelling closes the socket (own client: $ownClient)', () async {
      final closed = Completer<void>();
      handler = (request, _) => hold(request, closed);
      final client = ownClient ? null : http.Client();
      addTearDown(() => client?.close());

      final got = Completer<void>();
      final subscription =
          sseConnect(url, client: client).listen((_) => got.complete());
      await got.future;
      expect(closed.isCompleted, isFalse);
      await subscription.cancel();

      await closed.future.timeout(const Duration(seconds: 2));
      await Future<void>.delayed(const Duration(milliseconds: 50));
      expect(requests, hasLength(1));
    });
  }

  test('cancelling before the response aborts the request', () async {
    final arrived = Completer<void>();
    final closed = Completer<void>();
    handler = (request, _) async {
      final socket = await request.response.detachSocket(writeHeaders: false);
      socket.listen((_) {}, onDone: closed.complete, onError: (_) {});
      arrived.complete();
    };
    final client = http.Client();
    addTearDown(client.close);
    final errors = <Object>[];

    final subscription =
        sseConnect(url, client: client).listen((_) {}, onError: errors.add);
    await arrived.future;
    await subscription.cancel();

    await closed.future.timeout(const Duration(seconds: 2));
    expect(errors, isEmpty);
  });

  test('cancelling while waiting stops the reconnect', () async {
    handler = (request, _) => (request.response..statusCode = 503).close();
    final waiting = Completer<void>();
    final subscription = sseConnect(
      url,
      reconnect: const SseReconnect(initialDelay: Duration(milliseconds: 100)),
      onReconnect: (_, __, ___) => waiting.complete(),
    ).listen((_) {});
    await waiting.future;
    await subscription.cancel();
    await Future<void>.delayed(const Duration(milliseconds: 200));

    expect(requests, hasLength(1));
  });

  test('drops an idle connection and comes back', () async {
    handler =
        (request, number) => send(request, 'data: $number\n\n', close: false);
    final errors = <Object?>[];

    final events = await sseConnect(
      url,
      reconnect: fast,
      idleTimeout: const Duration(milliseconds: 100),
      onReconnect: (_, __, error) =>
          errors.add((error as SseConnectionException?)?.cause),
    ).take(2).toList();

    expect(events.map((e) => e.data), ['1', '2']);
    expect(errors, [isA<TimeoutException>()]);
  });

  test('times out a server that never answers', () async {
    handler = (_, __) => Completer<void>().future;

    await expectLater(
      sseConnect(
        url,
        reconnect: const SseReconnect.none(),
        idleTimeout: const Duration(milliseconds: 100),
      ),
      emitsInOrder([emitsError(isA<SseConnectionException>()), emitsDone]),
    );
  });

  test('delivers nothing while paused, then everything', () async {
    handler = (request, _) => send(request, 'data: a\n\ndata: b\n\n');
    final data = <String>[];
    final done = Completer<void>();
    final subscription = sseConnect(url, reconnect: const SseReconnect.none())
        .listen((e) => data.add(e.data), onDone: done.complete)
      ..pause();
    await Future<void>.delayed(const Duration(milliseconds: 100));
    expect(data, isEmpty);
    subscription.resume();
    await done.future;

    expect(data, ['a', 'b']);
  });

  test('runs several connections at once', () async {
    handler = (request, _) => send(
        request, 'data: ${request.headers.value('x-n')}\n\n',
        close: false);

    final events = await Future.wait([
      for (var i = 0; i < 5; i++) sseConnect(url, headers: {'x-n': '$i'}).first,
    ]);

    expect(events.map((e) => e.data), ['0', '1', '2', '3', '4']);
  });

  test('works with a mock client and leaves it open', () async {
    final client = MockClient.streaming(
      (request, _) async => http.StreamedResponse(
        Stream.value(utf8.encode('data: mocked\n\n')),
        200,
        headers: {'content-type': 'text/event-stream'},
      ),
    );

    for (var i = 0; i < 2; i++) {
      expect((await sseConnect(url, client: client).first).data, 'mocked');
    }
  });

  test('reconnects after an id that cannot be a header', () async {
    handler = (request, number) => send(request, 'id: é\ndata: $number\n\n');

    final events = await sseConnect(url, reconnect: fast).take(2).toList();

    expect(events.map((e) => e.data), ['1', '2']);
    expect(events.first.id, 'é');
    expect(requests.last.headers.value('last-event-id'), isNull);
  });

  test('ends on an invalid header instead of retrying it', () async {
    await expectLater(
      sseConnect(url, headers: {'x-name': 'é'}, reconnect: fast),
      emitsInOrder([emitsError(isFormatException), emitsDone]),
    );
  });

  test('releases a refused response that stays open', () async {
    final closed = Completer<void>();
    handler = (request, _) async {
      final socket = await request.response.detachSocket(writeHeaders: false);
      socket.write('HTTP/1.1 200 OK\r\ncontent-type: text/plain\r\n\r\nhi');
      await socket.flush();
      socket.listen((_) {}, onDone: closed.complete, onError: (_) {});
    };
    final client = http.Client();
    addTearDown(client.close);

    await expectLater(
      sseConnect(url, client: client),
      emitsError(isA<SseContentTypeException>()),
    );
    await closed.future.timeout(const Duration(seconds: 2));
  });

  test('cancelling in onOpen lets go of a client that cannot abort', () async {
    final body = StreamController<List<int>>();
    final client = MockClient.streaming(
      (_, __) async => http.StreamedResponse(
        body.stream,
        200,
        headers: {'content-type': 'text/event-stream'},
      ),
    );
    late final StreamSubscription<SseEvent> subscription;
    final opened = Completer<void>();
    subscription = sseConnect(
      url,
      client: client,
      onOpen: () {
        unawaited(subscription.cancel());
        opened.complete();
      },
    ).listen((_) {});
    await opened.future;
    await pumpEventQueue();

    expect(body.hasListener, isFalse);
  });

  test('does not count quiet connections that held as failures', () async {
    var connections = 0;
    final client = MockClient.streaming((_, __) async {
      connections++;
      return http.StreamedResponse(
        Stream.fromFuture(
          Future.delayed(
            const Duration(milliseconds: 40),
            () => utf8.encode(': ping\n\n'),
          ),
        ),
        connections < 6 ? 200 : 204,
        headers: {'content-type': 'text/event-stream'},
      );
    });

    await sseConnect(
      url,
      client: client,
      reconnect: const SseReconnect(
        maxDelay: Duration(milliseconds: 10),
        maxAttempts: 1,
      ),
    ).drain<void>();

    expect(connections, 6);
  });

  test('gives up on a server that closes at once every time', () async {
    handler = (request, _) => send(request, ': hello\n\n');

    await sseConnect(
      url,
      reconnect: const SseReconnect(
        initialDelay: Duration(milliseconds: 1),
        maxAttempts: 2,
      ),
    ).drain<void>();

    expect(requests, hasLength(3));
  });

  test('releases the response when onOpen throws', () async {
    final body = StreamController<List<int>>();
    var cancelled = false;
    body.onCancel = () => cancelled = true;
    final client = MockClient.streaming(
      (_, __) async => http.StreamedResponse(
        body.stream,
        200,
        headers: {'content-type': 'text/event-stream'},
      ),
    );

    await expectLater(
      sseConnect(url, client: client, onOpen: () => throw StateError('x')),
      emitsInOrder([emitsError(isStateError), emitsDone]),
    );
    expect(cancelled, isTrue);
  });
}
