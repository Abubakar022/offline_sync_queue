## 1.0.0

* Initial production release of `dart_offline_sync_queue`.
* Added `OfflineSyncQueue` engine with priority + FIFO ordering, idempotency deduplication, pause/resume, and online/offline transitions.
* Added `SyncTask`, `SyncTaskStatus`, `SyncPriority`, `SyncQueueState`, `SyncResult`, and `SyncEvent` sealed event hierarchy.
* Added pluggable `SyncStorage` interface and default `InMemorySyncStorage`.
* Added `RetryPolicy` with configurable exponential backoff, max delay cap, and optional seeded jitter.
* Added reactive `state` (`ValueListenable<SyncQueueState>`), `stateStream`, `events` broadcast stream, `pendingCount`, and leak-safe `dispose()`.
