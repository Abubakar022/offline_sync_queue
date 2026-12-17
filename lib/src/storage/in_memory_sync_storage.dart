import '../models/sync_task.dart';
import 'sync_storage.dart';

/// Fast, zero-setup in-memory implementation of [SyncStorage].
///
/// Ideal for unit tests, prototyping, and ephemeral queues that do not need
/// persistence across app restarts.
class InMemorySyncStorage extends SyncStorage {
  final Map<String, SyncTask> _tasks = <String, SyncTask>{};

  @override
  Future<void> saveTask(SyncTask task) async {
    _tasks[task.id] = task;
  }

  @override
  Future<void> saveAll(List<SyncTask> tasks) async {
    for (final SyncTask task in tasks) {
      _tasks[task.id] = task;
    }
  }

  @override
  Future<SyncTask?> getTask(String id) async => _tasks[id];

  @override
  Future<List<SyncTask>> getAllTasks() async =>
      List<SyncTask>.unmodifiable(_tasks.values);

  @override
  Future<void> deleteTask(String id) async {
    _tasks.remove(id);
  }

  @override
  Future<void> clear() async {
    _tasks.clear();
  }
}
