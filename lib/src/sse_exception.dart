/// Why a connection ended with an error.
///
/// Messages never include the URL, whose query may hold a token.
sealed class SseException implements Exception {
  const SseException(this.message);

  /// What went wrong.
  final String message;

  @override
  String toString() => '$runtimeType: $message';
}

/// The server answered with a status other than 2xx.
final class SseHttpException extends SseException {
  /// Creates an exception for a response with [statusCode].
  const SseHttpException(
    this.statusCode, {
    this.headers = const <String, String>{},
    this.body = '',
  }) : super('The server answered with status $statusCode');

  /// The HTTP status code.
  final int statusCode;

  /// The response headers, with lower-case names.
  final Map<String, String> headers;

  /// The start of the response body, up to about 8 KB.
  final String body;

  /// Whether trying again may help: a timeout, a rate limit or a server fault.
  bool get isRetryable =>
      statusCode == 408 || statusCode == 429 || statusCode >= 500;
}

/// The response was not `text/event-stream`.
final class SseContentTypeException extends SseException {
  /// Creates an exception for a response of type [contentType].
  const SseContentTypeException(this.contentType)
      : super('Expected text/event-stream but got ${contentType ?? 'no type'}');

  /// The response's `content-type`, or `null` when it had none.
  final String? contentType;
}

/// The network failed, or the connection was idle for too long.
final class SseConnectionException extends SseException {
  /// Creates an exception wrapping [cause].
  const SseConnectionException(this.cause) : super('The connection failed');

  /// The error underneath, such as an `http` `ClientException` or a
  /// `TimeoutException`.
  final Object cause;
}
