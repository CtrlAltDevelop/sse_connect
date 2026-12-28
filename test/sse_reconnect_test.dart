import 'package:sse_connect/sse_connect.dart';
import 'package:test/test.dart';

void main() {
  void expectAbout(Duration? actual, int milliseconds) => expect(
        actual!.inMilliseconds,
        inInclusiveRange(milliseconds * 0.79, milliseconds * 1.21),
      );

  test('doubles up to the ceiling, however many attempts', () {
    const policy = SseReconnect();
    expectAbout(policy.delayFor(1), 1000);
    expectAbout(policy.delayFor(3), 4000);
    expectAbout(policy.delayFor(10), 30000);
    expectAbout(policy.delayFor(100000), 30000);
  });

  test('takes the server delay, but not zero', () {
    const policy = SseReconnect();
    expectAbout(
      policy.delayFor(1, serverDelay: const Duration(seconds: 5)),
      5000,
    );
    expectAbout(policy.delayFor(1, serverDelay: Duration.zero), 100);
  });

  test('never returns sooner than the server asked', () {
    const minute = Duration(minutes: 1);
    for (var i = 0; i < 200; i++) {
      final delay = const SseReconnect().delayFor(1 + i, serverDelay: minute)!;
      expect(delay, greaterThanOrEqualTo(minute));
      expect(delay, lessThanOrEqualTo(minute * 1.2));
    }
  });

  test('survives a zero initial delay', () {
    const policy = SseReconnect(initialDelay: Duration.zero);
    expectAbout(policy.delayFor(1), 100);
    expectAbout(policy.delayFor(5000), 30000);
  });

  test('gives up after the limit', () {
    expect(const SseReconnect(maxAttempts: 2).delayFor(2), isNotNull);
    expect(const SseReconnect(maxAttempts: 2).delayFor(3), isNull);
    expect(const SseReconnect.none().delayFor(1), isNull);
  });
}
