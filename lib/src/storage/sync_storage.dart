import '../models/sync_task.dart';

/// Pluggable persistence contract for [OfflineSyncQueue].
///
/// Implement this class to persist queued tasks in SQLite, Hive, Drift,
/// SharedPreferences, or any custom database. Tasks expose `toJson()` and
/// `SyncTask.fromJson()` for effortless serialization.
abstract class SyncStorage {
  /// Initializes the storage backend before the queue begins reading or writing.
  ///
  /// Override this method to open database connections or boxes. Defaults to
  /// a no-op.
  Future<void> init() async {}

  /// Persists a single [task], inserting or updating it by `task.id`.
  Future<void> saveTask(SyncTask task);

  /// Persists multiple [tasks] in a batch.
  Future<void> saveAll(List<SyncTask> tasks);

  /// Returns the task matching [id], or `null` if not found.
  Future<SyncTask?> getTask(String id);

  /// Returns all stored tasks.
  Future<List<SyncTask>> getAllTasks();

  /// Removes the task matching [id] from storage.
  Future<void> deleteTask(String id);

  /// Removes all tasks from storage.
  Future<void> clear();

  /// Releases any resources held by this storage backend.
  ///
  /// Defaults to a no-op.
  Future<void> close() async {}
}
