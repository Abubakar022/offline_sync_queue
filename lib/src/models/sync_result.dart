import 'package:flutter/foundation.dart';

/// Outcome returned by a task handler after attempting to sync a [SyncTask].
///
/// Use the named constructors [SyncResult.success], [SyncResult.failure], or
/// [SyncResult.pause] for concise, readable handler code:
///
/// ```dart
/// if (response.statusCode == 200) {
///   return const SyncResult.success();
/// } else if (response.statusCode == 401) {
///   return const SyncResult.pause(errorMessage: 'Auth expired');
/// } else if (response.statusCode >= 500) {
///   return const SyncResult.failure(errorMessage: 'Server error');
/// } else {
///   return const SyncResult.failure(
///     errorMessage: 'Invalid payload',
///     retryable: false,
///   );
/// }
/// ```
@immutable
class SyncResult {
  /// Creates a [SyncResult] with explicit flags.
  const SyncResult({
    required this.success,
    this.retryable = true,
    this.errorMessage,
    this.shouldPauseQueue = false,
  });

  /// Creates a successful sync result.
  const SyncResult.success()
    : success = true,
      retryable = false,
      errorMessage = null,
      shouldPauseQueue = false;

  /// Creates a failed sync result.
  ///
  /// By default, [retryable] is `true` so the task will be retried with
  /// exponential backoff until `maxRetries` is reached. Set `retryable: false`
  /// for permanent errors (e.g., HTTP 400 validation failure) to move the task
  /// directly to dead-letter.
  const SyncResult.failure({
    this.errorMessage,
    this.retryable = true,
    this.shouldPauseQueue = false,
  }) : success = false;

  /// Creates a failure result that also pauses the queue (e.g., expired auth
  /// token or rate-limit circuit breaker).
  const SyncResult.pause({this.errorMessage})
    : success = false,
      retryable = true,
      shouldPauseQueue = true;

  /// Whether the task executed successfully.
  final bool success;

  /// Whether a failed task should be retried according to the retry policy.
  final bool retryable;

  /// Optional human-readable error description for diagnostics and UI.
  final String? errorMessage;

  /// Whether the queue should immediately pause after this result.
  final bool shouldPauseQueue;

  @override
  bool operator ==(Object other) {
    if (identical(this, other)) return true;
    return other is SyncResult &&
        other.success == success &&
        other.retryable == retryable &&
        other.errorMessage == errorMessage &&
        other.shouldPauseQueue == shouldPauseQueue;
  }

  @override
  int get hashCode =>
      Object.hash(success, retryable, errorMessage, shouldPauseQueue);

  @override
  String toString() {
    if (success) return 'SyncResult.success()';
    return 'SyncResult.failure(retryable: $retryable, '
        'shouldPauseQueue: $shouldPauseQueue, errorMessage: $errorMessage)';
  }
}
