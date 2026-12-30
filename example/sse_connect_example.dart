// Starts a small local server that drops every connection after two events,
// then follows it across a reconnect. Runs with no network.
import 'dart:io';

import 'package:sse_connect/sse_connect.dart';

Future<void> main() async {
  final server = await HttpServer.bind(InternetAddress.loopbackIPv4, 0);
  server.listen(_serveTwoEvents);

  final events = sseConnect(
    Uri.parse('http://127.0.0.1:${server.port}/prices'),
    reconnect: const SseReconnect(initialDelay: Duration(milliseconds: 200)),
    connectTimeout: const Duration(seconds: 5),
    // Ends the stream at event 5, which is not delivered.
    doneWhen: (event) => event.id == '5',
    onLastEventId: (id) => print('-- resume after #$id'),
    onReconnect: (attempt, delay, error) =>
        print('-- dropped, attempt $attempt in ${delay.inMilliseconds} ms'),
  );

  await for (final event in events) {
    print('${event.event} #${event.id}: ${event.data}');
  }
  await server.close(force: true);
}

Future<void> _serveTwoEvents(HttpRequest request) async {
  final last = int.parse(request.headers.value('last-event-id') ?? '0');
  request.response.headers.set('content-type', 'text/event-stream');
  for (var id = last + 1; id <= last + 2; id++) {
    request.response.write(
      const SseEncoder().encode(
        SseEvent(event: 'price', id: '$id', data: '${64000 + id}'),
      ),
    );
  }
  await request.response.close();
}
