import 'dart:async';
import 'dart:convert';

import 'sse_event.dart';

/// Decodes the bytes of a `text/event-stream` body into events.
///
/// `sseConnect` uses it for you. Reach for it when the bytes come from
/// somewhere else, such as another HTTP package:
///
/// ```dart
/// const SseDecoder().bind(byteStream).listen(print);
/// ```
///
/// Prefer `bind` to `transform`, which does not accept a `Stream<Uint8List>`.
class SseDecoder extends StreamTransformerBase<List<int>, SseEvent> {
  /// Creates a decoder.
  const SseDecoder();

  @override
  Stream<SseEvent> bind(Stream<List<int>> stream) =>
      Stream<SseEvent>.eventTransformed(
        sseLines(stream),
        (EventSink<SseEvent> out) => _EventSink(out, SseParser()),
      );
}

/// A line or an event grew past the size allowed for it.
class SseSizeLimit extends FormatException {
  /// Creates an error for a limit of [limit].
  const SseSizeLimit(int limit)
      : super('The server sent an event larger than $limit');
}

/// Fails [bytes] once an unfinished line is certainly longer than [limit]
/// characters, before it is buffered whole. [SseParser] makes the exact check.
Stream<List<int>> limitLines(Stream<List<int>> bytes, int limit) {
  int pending = 0;
  return bytes.map<List<int>>((List<int> chunk) {
    int end = chunk.length - 1;
    while (end >= 0 && chunk[end] != 0x0A && chunk[end] != 0x0D) {
      end--;
    }
    final int tail = chunk.length - 1 - end;
    pending = end < 0 ? pending + tail : tail;
    // A character takes at most three bytes, so this never fails a legal line.
    if (pending > limit * 3) throw SseSizeLimit(limit);
    return chunk;
  });
}

/// Splits a body into lines ending in CR, LF or CRLF.
Stream<String> sseLines(Stream<List<int>> bytes) => bytes
    .cast<List<int>>() // It may be a Stream<Uint8List>, which has no transform.
    .transform(const Utf8Decoder(allowMalformed: true))
    .transform(const LineSplitter());

class _EventSink implements EventSink<String> {
  _EventSink(this._out, this._parser);

  final EventSink<SseEvent> _out;
  final SseParser _parser;

  @override
  void add(String line) {
    final SseEvent? event = _parser.addLine(line);
    if (event != null) _out.add(event);
  }

  @override
  void addError(Object error, [StackTrace? stackTrace]) =>
      _out.addError(error, stackTrace);

  @override
  void close() => _out.close();
}

/// Interprets the lines of an event stream, as the WHATWG specification says.
class SseParser {
  /// Creates a parser that resumes after [lastEventId].
  SseParser({this.lastEventId = '', this.maxEventSize}) : _id = lastEventId;

  /// The most characters one line, or the data of one event, may hold.
  final int? maxEventSize;

  int _size = 0;

  /// The id to resume from. Only changes when an event is complete, so an
  /// event cut off half way is asked for again.
  String lastEventId;

  /// The reconnect delay the server asked for, if any.
  Duration? retry;

  static final RegExp _digits = RegExp(r'^[0-9]{1,9}$');

  final List<String> _data = <String>[];
  String _event = '';
  String _id;
  Duration? _retry;

  /// Takes one line, and returns the event it completes, if any.
  SseEvent? addLine(String line) {
    if (line.isEmpty) return _dispatch();
    final int? limit = maxEventSize;
    if (limit != null && line.length > limit) throw SseSizeLimit(limit);
    final int colon = line.indexOf(':');
    if (colon == 0) return null; // A comment, sent to keep the socket alive.
    final String field = colon < 0 ? line : line.substring(0, colon);
    // One space after the colon is not part of the value. Skipped here, so
    // that each line is copied once.
    final bool spaced = line.startsWith(' ', colon + 1);
    final String value =
        colon < 0 ? '' : line.substring(spaced ? colon + 2 : colon + 1);
    switch (field) {
      case 'data':
        _data.add(value);
        if (limit != null && (_size += value.length + 1) > limit + 1) {
          throw SseSizeLimit(limit);
        }
      case 'event':
        _event = value;
      case 'id':
        if (!value.contains('\u0000')) _id = value;
      case 'retry':
        if (_digits.hasMatch(value)) {
          _retry = Duration(milliseconds: int.parse(value));
        }
    }
    return null;
  }

  SseEvent? _dispatch() {
    lastEventId = _id;
    retry = _retry;
    final SseEvent? event = _data.isEmpty
        ? null
        : SseEvent(
            event: _event.isEmpty ? 'message' : _event,
            data: _data.join('\n'),
            id: lastEventId,
          );
    _data.clear();
    _size = 0;
    _event = '';
    return event;
  }
}
