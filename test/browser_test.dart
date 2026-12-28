@TestOn('browser')
library;

import 'package:sse_connect/sse_connect.dart';
import 'package:test/test.dart';

// Run with `dart test -p chrome`.
void main() {
  test('streams and cancels through fetch', () async {
    final server = spawnHybridUri('browser_server.dart');
    final messages = server.stream.asBroadcastStream();
    final port = (await messages.first as num).toInt();
    final closed = messages.first;

    final watch = Stopwatch()..start();
    final events = await sseConnect(
      Uri.parse('http://127.0.0.1:$port/'),
      method: 'POST',
      body: 'hi',
    ).take(2).toList();

    // The server never ends the response, so these arrived as they were sent.
    expect(events.map((e) => e.data), ['hi 1', 'hi 2']);
    expect(watch.elapsed, lessThan(const Duration(seconds: 5)));
    expect(await closed.timeout(const Duration(seconds: 5)), 'closed');
  });
}
