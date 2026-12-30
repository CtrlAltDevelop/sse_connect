import 'sse_exception.dart';

/// Reads the `Retry-After` header of a refusal.
extension SseRetryAfter on SseHttpException {
  static const Duration _longest = Duration(days: 1);
  static final RegExp _seconds = RegExp(r'^[0-9]+$');
  static final RegExp _date = RegExp(
    r'^[A-Za-z]{3}, (\d\d) ([A-Za-z]{3}) (\d{4}) (\d\d):(\d\d):(\d\d) GMT$',
  );
  static const String _months = 'JanFebMarAprMayJunJulAugSepOctNovDec';

  /// How long the server asks to be left alone, or `null` when it does not say.
  ///
  /// Understands both a number of seconds and an HTTP date, which is measured
  /// against the response's own `date` header when there is one. Capped at a
  /// day, and never negative.
  Duration? get retryAfter {
    final String? value = headers['retry-after']?.trim();
    if (value == null) return null;
    final Duration wait;
    if (_seconds.hasMatch(value)) {
      final int? seconds = int.tryParse(value);
      // Too many digits to parse is certainly more than a day.
      wait = seconds == null || seconds > _longest.inSeconds
          ? _longest
          : Duration(seconds: seconds);
    } else {
      final DateTime? until = _parseDate(value);
      if (until == null) return null;
      final DateTime now =
          _parseDate(headers['date']?.trim()) ?? DateTime.now().toUtc();
      wait = until.difference(now);
    }
    if (wait.isNegative) return Duration.zero;
    return wait > _longest ? _longest : wait;
  }

  static DateTime? _parseDate(String? text) {
    final RegExpMatch? match = text == null ? null : _date.firstMatch(text);
    if (match == null) return null;
    final int month = _months.indexOf(match[2]!);
    if (month < 0 || month % 3 != 0) return null;
    return DateTime.utc(
      int.parse(match[3]!),
      month ~/ 3 + 1,
      int.parse(match[1]!),
      int.parse(match[4]!),
      int.parse(match[5]!),
      int.parse(match[6]!),
    );
  }
}
