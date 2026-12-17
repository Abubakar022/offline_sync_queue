import 'dart:math' as math;

/// Configurable exponential backoff and jitter strategy for failed tasks.
///
/// ```dart
/// const policy = RetryPolicy(
///   maxRetries: 5,
///   baseDelay: Duration(seconds: 2),
///   maxDelay: Duration(minutes: 2),
///   backoffMultiplier: 2.0,
///   jitterFactor: 0.2,
/// );
/// ```
class RetryPolicy {
  /// Creates a [RetryPolicy].
  ///
  /// Provide a seeded [random] instance for deterministic jitter in tests.
  RetryPolicy({
    this.maxRetries = 3,
    this.baseDelay = const Duration(seconds: 2),
    this.maxDelay = const Duration(minutes: 5),
    this.backoffMultiplier = 2.0,
    this.jitterFactor = 0.2,
    math.Random? random,
  }) : assert(maxRetries >= 0, 'maxRetries must be non-negative'),
       assert(
         backoffMultiplier >= 1.0,
         'backoffMultiplier must be at least 1.0',
       ),
       assert(
         jitterFactor >= 0.0 && jitterFactor <= 1.0,
         'jitterFactor must be between 0.0 and 1.0',
       ),
       _random = random;

  /// A policy that disables retries and dead-letters tasks on first failure.
  RetryPolicy.noRetry()
    : maxRetries = 0,
      baseDelay = Duration.zero,
      maxDelay = Duration.zero,
      backoffMultiplier = 1.0,
      jitterFactor = 0.0,
      _random = null;

  /// Maximum number of retry attempts before moving a task to dead-letter.
  final int maxRetries;

  /// Initial delay before the first retry attempt.
  final Duration baseDelay;

  /// Upper bound on the computed retry delay.
  final Duration maxDelay;

  /// Exponential growth factor applied per retry attempt.
  final double backoffMultiplier;

  /// Fractional jitter range (`0.0` to `1.0`) applied around the backoff delay
  /// to prevent synchronized retry storms.
  final double jitterFactor;

  final math.Random? _random;

  /// Computes the delay before retry attempt [attemptCount] (1-based).
  ///
  /// Returns `Duration.zero` if [baseDelay] or [maxDelay] is zero.
  Duration computeDelay(int attemptCount) {
    if (baseDelay <= Duration.zero || maxDelay <= Duration.zero) {
      return Duration.zero;
    }

    final int exponent = attemptCount <= 1 ? 0 : attemptCount - 1;
    final double rawMs =
        baseDelay.inMilliseconds * math.pow(backoffMultiplier, exponent);
    final double maxMs = maxDelay.inMilliseconds.toDouble();
    final double cappedMs = rawMs.isFinite ? math.min(rawMs, maxMs) : maxMs;

    if (jitterFactor == 0.0 || cappedMs <= 0) {
      return Duration(milliseconds: cappedMs.round());
    }

    final math.Random rng = _random ?? _defaultRandom;
    // Symmetric jitter in [-jitterFactor, +jitterFactor], clamped to [0, maxMs].
    final double offsetFactor = (rng.nextDouble() * 2.0 - 1.0) * jitterFactor;
    final double jitteredMs = (cappedMs * (1.0 + offsetFactor)).clamp(
      0.0,
      maxMs,
    );
    return Duration(milliseconds: jitteredMs.round());
  }

  static final math.Random _defaultRandom = math.Random();
}
