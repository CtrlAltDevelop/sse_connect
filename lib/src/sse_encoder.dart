import 'dart:async';
import 'dart:convert';

import 'sse_event.dart';

/// Writes events in the `text/event-stream` format, for a server or for a fake
/// one in a test. The reverse of `SseDecoder`.
///
/// ```dart
/// response.write(const SseEncoder().encode(
///   const SseEvent(event: 'price', id: '7', data: '64000'),
/// ));
/// const SseEncoder().bind(events); // a Stream<List<int>> to send
/// ```
class SseEncoder extends StreamTransformerBase<SseEvent, List<int>> {
  /// Creates an encoder.
  const SseEncoder();

  static final RegExp _lineBreak = RegExp(r'\r\n|\r|\n');

  /// The text of one event, with its closing blank line.
  ///
  /// An empty [SseEvent.id] writes no `id` line, so the reader keeps the last
  /// one. Line breaks in the data become `\n` when read back. [retry] asks the
  /// client to wait that long before reconnecting.
  ///
  /// Throws an [ArgumentError] for a name or id that holds a line break, which
  /// would let it forge fields, an id that holds a null character, or a
  /// negative [retry].
  String encode(SseEvent event, {Duration? retry}) {
    if (_lineBreak.hasMatch(event.event)) {
      throw ArgumentError.value(event.event, 'event', 'has a line break');
    }
    if (_lineBreak.hasMatch(event.id) || event.id.contains('\u0000')) {
      throw ArgumentError.value(event.id, 'id', 'has a line break or null');
    }
    if (retry != null && retry.isNegative) {
      throw ArgumentError.value(retry, 'retry', 'is negative');
    }
    final StringBuffer out = StringBuffer();
    if (retry != null) out.write('retry: ${retry.inMilliseconds}\n');
    if (event.id.isNotEmpty) out.write('id: ${event.id}\n');
    if (event.event != 'message') out.write('event: ${event.event}\n');
    for (final String line in event.data.split(_lineBreak)) {
      out.write('data: $line\n');
    }
    out.write('\n');
    return out.toString();
  }

  /// A comment, which readers skip: send one now and then to keep a quiet
  /// connection open.
  String comment([String text = '']) => <String>[
        for (final String line in text.split(_lineBreak)) ': $line\n',
      ].join();

  @override
  Stream<List<int>> bind(Stream<SseEvent> stream) =>
      stream.map<List<int>>((SseEvent event) => utf8.encode(encode(event)));
}
