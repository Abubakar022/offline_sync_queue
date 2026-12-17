/// Lifecycle status of an individual [SyncTask] inside the queue.
enum SyncTaskStatus {
  /// Task is waiting in the queue to be processed.
  pending,

  /// Task is currently being executed by the sync handler.
  syncing,

  /// Task completed successfully.
  succeeded,

  /// Task failed on the latest attempt and is scheduled for retry.
  failed,

  /// Task exhausted all retries or failed with a non-retryable error.
  deadLetter,
}

/// Execution priority for a [SyncTask].
///
/// Higher-priority tasks are processed before lower-priority tasks. Within the
/// same priority level, tasks are processed in FIFO order by creation time.
enum SyncPriority {
  /// Background or low-urgency work (e.g., analytics flush).
  low(0),

  /// Default priority for standard user mutations.
  normal(1),

  /// Important user actions that should jump ahead of normal work.
  high(2),

  /// Urgent operations processed before all other queued tasks.
  critical(3);

  const SyncPriority(this.weight);

  /// Numeric weight used for priority comparison; higher values run first.
  final int weight;
}

/// Overall operational state of an [OfflineSyncQueue].
enum SyncQueueState {
  /// Queue is online and not currently executing any tasks.
  idle,

  /// Queue is actively processing one or more tasks.
  syncing,

  /// Queue was manually paused or paused by a handler result.
  paused,

  /// Device or transport is marked offline; tasks queue safely without running.
  offline,
}
