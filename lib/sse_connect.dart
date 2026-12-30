/// A server-sent events (SSE) client: one [Stream] per connection.
///
/// ```dart
/// final events = sseConnect(Uri.parse('https://example.com/events'));
/// await for (final event in events) {
///   print('${event.event}: ${event.data}');
/// }
/// ```
library;

export 'src/sse_connect.dart';
export 'src/sse_decoder.dart' show SseDecoder;
export 'src/sse_encoder.dart';
export 'src/sse_event.dart';
export 'src/sse_exception.dart';
export 'src/sse_reconnect.dart';
export 'src/sse_retry_after.dart';
