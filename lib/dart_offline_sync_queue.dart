/// Zero-dependency, offline-first request and mutation sync queue for Dart
/// and Flutter.
///
/// Exported APIs include:
/// - [OfflineSyncQueue] for managing, prioritizing, retrying, and flushing tasks
/// - [SyncTask], [SyncResult], [SyncEvent], and status/priority enums
/// - [SyncStorage] and [InMemorySyncStorage] for pluggable persistence
/// - [RetryPolicy] for configurable exponential backoff with jitter
library;

export 'src/core/sync_queue_engine.dart';
export 'src/models/sync_enums.dart';
export 'src/models/sync_event.dart';
export 'src/models/sync_result.dart';
export 'src/models/sync_task.dart';
export 'src/policy/retry_policy.dart';
export 'src/storage/in_memory_sync_storage.dart';
export 'src/storage/sync_storage.dart';
