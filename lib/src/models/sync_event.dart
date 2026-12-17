import 'sync_task.dart';

/// Base sealed class for all lifecycle events emitted by [OfflineSyncQueue].
///
/// Listen to `queue.events` to log diagnostics, show snackbars, or update
/// telemetry using exhaustive pattern matching:
///
/// ```dart
/// queue.events.listen((event) {
///   switch (event) {
///     case SyncTaskSucceeded(:final task):
///       print('Synced ${task.id}');
///     case SyncTaskDeadLettered(:final task, :final errorMessage):
///       print('Gave up on ${task.id}: $errorMessage');
///     default:
///       break;
///   }
/// });
/// ```
sealed class SyncEvent {
  /// Creates a [SyncEvent] with the given [timestamp].
  const SyncEvent({required this.timestamp});

  /// UTC timestamp when this event occurred.
  final DateTime timestamp;
}

/// Emitted when a new [task] is added to the queue.
final class SyncTaskEnqueued extends SyncEvent {
  /// Creates a [SyncTaskEnqueued] event.
  const SyncTaskEnqueued(this.task, {required super.timestamp});

  /// The task that was enqueued.
  final SyncTask task;
}

/// Emitted right before the queue invokes the handler for [task].
final class SyncTaskStarted extends SyncEvent {
  /// Creates a [SyncTaskStarted] event.
  const SyncTaskStarted(this.task, {required super.timestamp});

  /// The task that started executing.
  final SyncTask task;
}

/// Emitted when [task] finishes with [SyncResult.success].
final class SyncTaskSucceeded extends SyncEvent {
  /// Creates a [SyncTaskSucceeded] event.
  const SyncTaskSucceeded(this.task, {required super.timestamp});

  /// The task that succeeded.
  final SyncTask task;
}

/// Emitted when a failed [task] is scheduled for a future retry attempt.
final class SyncTaskRetryScheduled extends SyncEvent {
  /// Creates a [SyncTaskRetryScheduled] event.
  const SyncTaskRetryScheduled(
    this.task, {
    required this.delay,
    required this.nextRetryAt,
    required super.timestamp,
  });

  /// The task that will be retried.
  final SyncTask task;

  /// Backoff duration before the next attempt.
  final Duration delay;

  /// Scheduled UTC time for the next retry attempt.
  final DateTime nextRetryAt;
}

/// Emitted whenever a [task] attempt fails.
final class SyncTaskFailed extends SyncEvent {
  /// Creates a [SyncTaskFailed] event.
  const SyncTaskFailed(
    this.task, {
    required this.errorMessage,
    required super.timestamp,
  });

  /// The task that failed.
  final SyncTask task;

  /// Error message describing the failure.
  final String? errorMessage;
}

/// Emitted when a [task] is moved to [SyncTaskStatus.deadLetter].
final class SyncTaskDeadLettered extends SyncEvent {
  /// Creates a [SyncTaskDeadLettered] event.
  const SyncTaskDeadLettered(
    this.task, {
    required this.errorMessage,
    required super.timestamp,
  });

  /// The task that was dead-lettered.
  final SyncTask task;

  /// Final error message explaining why the task was dead-lettered.
  final String? errorMessage;
}

/// Emitted when the queue enters the paused state.
final class SyncQueuePaused extends SyncEvent {
  /// Creates a [SyncQueuePaused] event.
  const SyncQueuePaused({required super.timestamp});
}

/// Emitted when the queue resumes from the paused state.
final class SyncQueueResumed extends SyncEvent {
  /// Creates a [SyncQueueResumed] event.
  const SyncQueueResumed({required super.timestamp});
}
