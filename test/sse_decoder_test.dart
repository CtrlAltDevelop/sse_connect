import 'dart:convert';
import 'dart:typed_data';

import 'package:sse_connect/src/sse_decoder.dart';
import 'package:test/test.dart';

Future<List<String>> decode(List<List<int>> chunks) =>
    Stream.fromIterable(chunks)
        .transform(const SseDecoder())
        .map((e) => '${e.event}|${e.id}|${e.data}')
        .toList();

Future<List<String>> decodeText(String text) => decode([utf8.encode(text)]);

void main() {
  test('reads events, names, ids and multi-line data', () async {
    expect(
      await decodeText(
        'data: a\n\nevent: tick\nid: 7\ndata: b\ndata:c\ndata:  d\n\ndata\n\n',
      ),
      ['message||a', 'tick|7|b\nc\n d', 'message|7|'],
    );
  });

  test('skips comments, unknown fields and events without data', () async {
    expect(
      await decodeText(': ping\n\nfoo: 1\nevent: x\n\ndata: a\n\n'),
      ['message||a'],
    );
  });

  test('discards an event the body ends in the middle of', () async {
    expect(await decodeText('data: a\n\ndata: b\n'), ['message||a']);
  });

  test('ignores an id with a null character and lets an empty id reset',
      () async {
    expect(
      await decodeText(
          'id: 1\ndata: a\n\nid: 2\u0000\ndata: b\n\nid\ndata: c\n\n'),
      ['message|1|a', 'message|1|b', 'message||c'],
    );
  });

  test('gives the same events however the bytes are split', () async {
    for (final lineBreak in ['\n', '\r', '\r\n']) {
      final bytes = utf8.encode(
        '\uFEFFid: 1\ndata: سلام 😀\n\nevent: e\ndata: x\n\n'
            .replaceAll('\n', lineBreak),
      );
      final expected = ['message|1|سلام 😀', 'e|1|x'];
      expect(await decode([bytes]), expected);
      expect(
          await decode([
            for (final b in bytes) [b]
          ]),
          expected);
    }
  });

  test('accepts a stream of Uint8List, as dio and dart:io give', () async {
    final Stream<Uint8List> bytes = Stream.value(utf8.encode('data: a\n\n'));

    expect((await const SseDecoder().bind(bytes).single).data, 'a');
  });

  test('keeps an id only once its event is complete', () {
    final parser = SseParser(lastEventId: '1')
      ..addLine('id: 2')
      ..addLine('data: half');
    expect(parser.lastEventId, '1');
    parser.addLine('');
    expect(parser.lastEventId, '2');
  });

  test('reads only whole numbers as retry', () {
    final parser = SseParser()
      ..addLine('retry: 1500')
      ..addLine('');
    expect(parser.retry, const Duration(milliseconds: 1500));
    parser
      ..addLine('retry: 1.5')
      ..addLine('retry: -3')
      ..addLine('');
    expect(parser.retry, const Duration(milliseconds: 1500));
  });
}
