# dart_offline_sync_queue

A lightweight, **zero-dependency** offline-first request and mutation sync queue for Dart and Flutter.  
Use it whenever user actions (creating orders, submitting forms, saving notes, or sending messages) must survive flaky networks, retry automatically with exponential backoff, and never execute twice.

---

## How It Works

```text
  enqueue(task)
       │
       ├──[duplicate id / idempotencyKey]──▶ return existing task (no duplicate)
       │
       ▼
  [Storage] ──▶ Online & Not Paused? ──(No)──▶ Wait safely until setOnline(true) / resume()
                       │
                     (Yes)
                       ▼
                Execute handler(task)
                       │
         ┌─────────────┴─────────────┐
     (Success)                   (Failure)
         │                           │
         ▼              Retryable & attempts <= maxRetries?
    [Succeeded]              ├──(Yes)──▶ Schedule backoff + jitter ──▶ Retry later
                             └──(No)───▶ [Dead-Letter Queue] (manual retryDeadLetters())
```

---

## 5-Minute Quick Start

Add `dart_offline_sync_queue` to your `pubspec.yaml`:

```yaml
dependencies:
  dart_offline_sync_queue: ^1.0.0
```

Create a queue, enqueue a task, and let the engine handle retries and ordering:

```dart
import 'package:dart_offline_sync_queue/dart_offline_sync_queue.dart';

Future<void> main() async {
  final queue = OfflineSyncQueue(
    handler: (task) async {
      // Replace with your HTTP / GraphQL / gRPC call:
      // final response = await api.post(task.type, data: task.payload);
      return const SyncResult.success();
    },
  );

  await queue.enqueue(
    SyncTask(
      id: 'order-101',
      type: 'create_order',
      payload: {'item': 'Espresso', 'qty': 2},
      idempotencyKey: 'create_order:101',
      priority: SyncPriority.high,
    ),
  );

  // When the device goes offline or comes back online:
  queue.setOnline(false);
  queue.setOnline(true); // Automatically flushes queued tasks

  await queue.dispose();
}
```

---

## Real-World Examples

### 1. Saving an Offline Order with Idempotency & Retry Control

```dart
final queue = OfflineSyncQueue(
  retryPolicy: RetryPolicy(
    maxRetries: 5,
    baseDelay: const Duration(seconds: 2),
    maxDelay: const Duration(minutes: 2),
    jitterFactor: 0.2,
  ),
  handler: (task) async {
    try {
      final statusCode = await myApi.sendMutation(
        type: task.type,
        body: task.payload,
        idempotencyKey: task.idempotencyKey,
      );

      if (statusCode >= 200 && statusCode < 300) {
        return const SyncResult.success();
      }
      if (statusCode == 401) {
        // Pause the entire queue until auth token is refreshed.
        return const SyncResult.pause(errorMessage: 'Session expired');
      }
      if (statusCode >= 500) {
        return SyncResult.failure(errorMessage: 'Server error ($statusCode)');
      }
      // 4xx validation errors should not be retried.
      return SyncResult.failure(
        errorMessage: 'Rejected ($statusCode)',
        retryable: false,
      );
    } catch (e) {
      return SyncResult.failure(errorMessage: e.toString());
    }
  },
);
```

### 2. Plugging In Custom Storage (SQLite, Hive, SharedPreferences, Drift)

Implement `SyncStorage` using `task.toJson()` and `SyncTask.fromJson()`:

```dart
class SharedPrefsSyncStorage extends SyncStorage {
  SharedPrefsSyncStorage(this._prefs);
  final SharedPreferences _prefs;
  static const _key = 'offline_sync_tasks';

  @override
  Future<List<SyncTask>> getAllTasks() async {
    final raw = _prefs.getStringList(_key) ?? const <String>[];
    return raw
        .map((item) => SyncTask.fromJson(jsonDecode(item) as Map<String, Object?>))
        .toList();
  }

  @override
  Future<void> saveTask(SyncTask task) async {
    final tasks = (await getAllTasks())..removeWhere((t) => t.id == task.id);
    tasks.add(task);
    await saveAll(tasks);
  }

  @override
  Future<void> saveAll(List<SyncTask> tasks) async {
    final encoded = tasks.map((t) => jsonEncode(t.toJson())).toList();
    await _prefs.setStringList(_key, encoded);
  }

  @override
  Future<SyncTask?> getTask(String id) async {
    final tasks = await getAllTasks();
    for (final task in tasks) {
      if (task.id == id) return task;
    }
    return null;
  }

  @override
  Future<void> deleteTask(String id) async {
    final tasks = (await getAllTasks())..removeWhere((t) => t.id == id);
    await saveAll(tasks);
  }

  @override
  Future<void> clear() => _prefs.remove(_key);
}
```

### 3. Showing a Live "Pending Sync" Badge in Flutter UI

```dart
ValueListenableBuilder<int>(
  valueListenable: queue.pendingCount,
  builder: (context, pending, _) {
    if (pending == 0) return const SizedBox.shrink();
    return Chip(
      avatar: const Icon(Icons.cloud_upload, size: 18),
      label: Text('$pending pending'),
    );
  },
)
```

---

## API Overview

| Type | Purpose |
| :--- | :--- |
| `OfflineSyncQueue` | Core engine managing priority + FIFO execution, retries, pause/resume, and connectivity. |
| `SyncTask` | Immutable unit of work with `id`, `type`, `payload`, `idempotencyKey`, `priority`, and JSON serialization. |
| `SyncResult` | Handler return type (`success`, `failure`, `pause`) controlling retry and queue-pause behavior. |
| `SyncEvent` | Sealed event hierarchy (`SyncTaskEnqueued`, `SyncTaskStarted`, `SyncTaskSucceeded`, `SyncTaskRetryScheduled`, `SyncTaskFailed`, `SyncTaskDeadLettered`, `SyncQueuePaused`, `SyncQueueResumed`). |
| `SyncStorage` | Abstract persistence interface with built-in `InMemorySyncStorage`. |
| `RetryPolicy` | Configurable exponential backoff, max delay cap, and optional seeded jitter. |
| `SyncQueueState` | Reactive queue state (`idle`, `syncing`, `paused`, `offline`). |

---

## License

MIT — see [LICENSE](LICENSE).
