## 1.0.1

* Shortened `pubspec.yaml` description to meet pub.dev length guidelines (100–160 characters).
* Verified `repository` and `issue_tracker` GitHub URLs in `pubspec.yaml`.
* Applied `dart format .` across the package (including `lib/src/models/sync_task.dart`).

## 1.0.0

* Initial production release of `dart_offline_sync_queue`.
* Added `OfflineSyncQueue` engine with priority + FIFO ordering, idempotency deduplication, pause/resume, and online/offline transitions.
* Added `SyncTask`, `SyncTaskStatus`, `SyncPriority`, `SyncQueueState`, `SyncResult`, and `SyncEvent` sealed event hierarchy.
* Added pluggable `SyncStorage` interface and default `InMemorySyncStorage`.
* Added `RetryPolicy` with configurable exponential backoff, max delay cap, and optional seeded jitter.
* Added reactive `state` (`ValueListenable<SyncQueueState>`), `stateStream`, `events` broadcast stream, `pendingCount`, and leak-safe `dispose()`.
