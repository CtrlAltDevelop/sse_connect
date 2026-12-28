import 'dart:convert';
import 'dart:io';

import 'package:stream_channel/stream_channel.dart';

/// Serves events for `browser_test.dart`, and says when the client leaves.
Future<void> hybridMain(StreamChannel<Object?> channel) async {
  final server = await HttpServer.bind(InternetAddress.loopbackIPv4, 0);
  channel.sink.add(server.port);
  await for (final request in server) {
    final body = await utf8.decodeStream(request);
    final socket = await request.response.detachSocket(writeHeaders: false);
    socket.write('HTTP/1.1 200 OK\r\naccess-control-allow-origin: *\r\n'
        'content-type: text/event-stream\r\n\r\ndata: $body 1\n\n');
    await socket.flush();
    await Future<void>.delayed(const Duration(milliseconds: 100));
    socket.write('data: $body 2\n\n');
    socket.listen(
      (_) {},
      onDone: () => channel.sink.add('closed'),
      onError: (_) {},
    );
  }
}
