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
    onReconnect: (attempt, delay, error) =>
        print('-- dropped, attempt $attempt in ${delay.inMilliseconds} ms'),
  );

  // Leaving the loop cancels the stream, which closes the connection.
  await for (final event in events) {
    print('${event.event} #${event.id}: ${event.data}');
    if (event.id == '4') break;
  }
  await server.close(force: true);
}

Future<void> _serveTwoEvents(HttpRequest request) async {
  final last = int.parse(request.headers.value('last-event-id') ?? '0');
  request.response.headers.set('content-type', 'text/event-stream');
  for (var id = last + 1; id <= last + 2; id++) {
    request.response.write('id: $id\nevent: price\ndata: ${64000 + id}\n\n');
  }
  await request.response.close();
}
