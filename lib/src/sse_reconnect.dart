import 'dart:math';

/// How long to wait before each reconnect, and when to stop trying.
///
/// ```dart
/// const SseReconnect()                // 1 s doubling to 30 s, forever
/// const SseReconnect(maxAttempts: 5)  // give up after five failures in a row
/// const SseReconnect.none()           // never reconnect
/// ```
class SseReconnect {
  /// Creates a policy that doubles [initialDelay] up to [maxDelay].
  ///
  /// [maxAttempts] counts attempts since the last event was received; `null`
  /// means no limit.
  const SseReconnect({
    this.initialDelay = const Duration(seconds: 1),
    this.maxDelay = const Duration(seconds: 30),
    this.maxAttempts,
  }) : assert(maxAttempts == null || maxAttempts >= 0, 'cannot be negative');

  /// A policy that never reconnects.
  const SseReconnect.none() : this(maxAttempts: 0);

  /// The wait before the first attempt, until the server sends its own `retry`.
  final Duration initialDelay;

  /// The longest wait.
  final Duration maxDelay;

  /// How many attempts in a row to make before giving up.
  final int? maxAttempts;

  static const Duration _minDelay = Duration(milliseconds: 100);
  static const double _jitter = 0.2;
  static final Random _random = Random();

  /// The wait before [attempt], counted from 1, or `null` to give up.
  ///
  /// [serverDelay] is the server's `retry` value and replaces [initialDelay].
  /// The wait varies by 20%, so that clients dropped together do not return
  /// together. It starts at 100 ms or more, whatever was asked for.
  Duration? delayFor(int attempt, {Duration? serverDelay}) {
    final int? limit = maxAttempts;
    if (limit != null && attempt > limit) return null;
    final Duration asked = serverDelay ?? initialDelay;
    final Duration base = asked < _minDelay ? _minDelay : asked;
    // Doubles saturate at infinity where ints would wrap.
    final double delay = min(
      base.inMicroseconds * pow(2.0, attempt - 1).toDouble(),
      maxDelay.inMicroseconds.toDouble(),
    );
    final double spread = 1 + (_random.nextDouble() * 2 - 1) * _jitter;
    return Duration(microseconds: (delay * spread).round());
  }
}
