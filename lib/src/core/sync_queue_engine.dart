import 'dart:async';

import 'package:flutter/foundation.dart';

import '../models/sync_enums.dart';
import '../models/sync_event.dart';
import '../models/sync_result.dart';
import '../models/sync_task.dart';
import '../policy/retry_policy.dart';
import '../storage/in_memory_sync_storage.dart';
import '../storage/sync_storage.dart';

/// Callback invoked by [OfflineSyncQueue] to execute a single [SyncTask].
typedef SyncTaskHandler = Future<SyncResult> Function(SyncTask task);

/// Clock function returning the current timestamp (defaults to UTC `DateTime.now`).
typedef SyncClock = DateTime Function();

/// Offline-first request and mutation sync queue engine.
///
/// Stores pending [SyncTask]s in a pluggable [SyncStorage], executes them in
/// priority + FIFO order, retries transient failures with exponential backoff
/// and jitter, deduplicates by `idempotencyKey`, and exposes reactive
/// [state], [stateStream], [pendingCount], and [events] for UI integration.
///
/// ```dart
/// final queue = OfflineSyncQueue(
///   handler: (task) async {
///     // Perform your API call here.
///     return const SyncResult.success();
///   },
/// );
///
/// await queue.enqueue(
///   SyncTask(id: '1', type: 'create_note', payload: {'text': 'Hello'}),
/// );
/// ```
class OfflineSyncQueue {
  /// Creates an [OfflineSyncQueue].
  ///
  /// - [handler]: Required callback that executes each task.
  /// - [storage]: Persistence backend (defaults to [InMemorySyncStorage]).
  /// - [retryPolicy]: Backoff configuration (defaults to [RetryPolicy]).
  /// - [initialOnline]: Starting connectivity state (defaults to `true`).
  /// - [autoProcess]: Whether enqueuing or resuming automatically starts
  ///   processing when online (defaults to `true`).
  /// - [clock]: Optional clock for deterministic testing (defaults to UTC).
  OfflineSyncQueue({
    required this._handler,
    SyncStorage? storage,
    RetryPolicy? retryPolicy,
    bool initialOnline = true,
    this._autoProcess = true,
    SyncClock? clock,
  }) : _storage = storage ?? InMemorySyncStorage(),
       _retryPolicy = retryPolicy ?? RetryPolicy(),
       _isOnline = initialOnline,
       _clock = clock ?? (() => DateTime.now().toUtc()),
       _stateNotifier = ValueNotifier<SyncQueueState>(
         initialOnline ? SyncQueueState.idle : SyncQueueState.offline,
       );

  final SyncTaskHandler _handler;
  final SyncStorage _storage;
  final RetryPolicy _retryPolicy;
  final bool _autoProcess;
  final SyncClock _clock;

  final ValueNotifier<SyncQueueState> _stateNotifier;
  final ValueNotifier<int> _pendingCountNotifier = ValueNotifier<int>(0);
  final ValueNotifier<int> _succeededCountNotifier = ValueNotifier<int>(0);
  final ValueNotifier<int> _deadLetterCountNotifier = ValueNotifier<int>(0);

  final StreamController<SyncEvent> _eventsController =
      StreamController<SyncEvent>.broadcast();
  final StreamController<SyncQueueState> _stateStreamController =
      StreamController<SyncQueueState>.broadcast();

  bool _initialized = false;
  Future<void>? _initFuture;
  bool _isOnline;
  bool _isPaused = false;
  bool _disposed = false;
  bool _isProcessing = false;
  Future<void>? _processingFuture;
  Timer? _retryTimer;

  /// Reactive current state of the queue for Flutter `ValueListenableBuilder`.
  ValueListenable<SyncQueueState> get state => _stateNotifier;

  /// Broadcast stream of [SyncQueueState] transitions.
  Stream<SyncQueueState> get stateStream => _stateStreamController.stream;

  /// Reactive count of tasks waiting to be synced (`pending` or `failed`).
  ValueListenable<int> get pendingCount => _pendingCountNotifier;

  /// Reactive count of tasks that completed with [SyncTaskStatus.succeeded].
  ValueListenable<int> get succeededCount => _succeededCountNotifier;

  /// Reactive count of tasks currently in [SyncTaskStatus.deadLetter].
  ValueListenable<int> get deadLetterCount => _deadLetterCountNotifier;

  /// Broadcast stream of [SyncEvent] lifecycle notifications.
  Stream<SyncEvent> get events => _eventsController.stream;

  /// Whether the queue currently considers the device online.
  bool get isOnline => _isOnline;

  /// Whether the queue is currently paused.
  bool get isPaused => _isPaused;

  /// Whether [dispose] has been called on this queue.
  bool get isDisposed => _disposed;

  /// Initializes the underlying [SyncStorage] and recovers any tasks left in
  /// [SyncTaskStatus.syncing] from an interrupted session.
  ///
  /// Calling this explicitly is optional; queue operations call it lazily if
  /// not yet initialized.
  Future<void> init() => _ensureInitialized();

  Future<void> _ensureInitialized() {
    if (_disposed || _initialized) {
      return Future<void>.value();
    }
    return _initFuture ??= _performInit();
  }

  Future<void> _performInit() async {
    await _storage.init();
    if (_disposed) return;

    final List<SyncTask> tasks = await _storage.getAllTasks();
    if (_disposed) return;

    final List<SyncTask> recovered = <SyncTask>[];
    for (final SyncTask task in tasks) {
      if (task.status == SyncTaskStatus.syncing) {
        recovered.add(task.copyWith(status: SyncTaskStatus.pending));
      }
    }
    if (recovered.isNotEmpty) {
      await _storage.saveAll(recovered);
      if (_disposed) return;
    }

    _initialized = true;
    await _refreshCounts();
  }

  /// Adds [task] to the queue if it is not a duplicate.
  ///
  /// If a non-terminal task (`pending`, `syncing`, or `failed`) with the same
  /// `id` or non-null `idempotencyKey` already exists, that existing task is
  /// returned without creating a duplicate.
  ///
  /// Safely no-ops and returns [task] if the queue has already been disposed.
  Future<SyncTask> enqueue(SyncTask task) async {
    if (_disposed) return task;
    await _ensureInitialized();
    if (_disposed) return task;

    final List<SyncTask> existing = await _storage.getAllTasks();
    if (_disposed) return task;

    for (final SyncTask candidate in existing) {
      final bool isActive =
          candidate.status == SyncTaskStatus.pending ||
          candidate.status == SyncTaskStatus.syncing ||
          candidate.status == SyncTaskStatus.failed;
      if (!isActive) continue;

      if (candidate.id == task.id) {
        return candidate;
      }
      if (task.idempotencyKey != null &&
          candidate.idempotencyKey == task.idempotencyKey) {
        return candidate;
      }
    }

    final SyncTask normalized = task.status == SyncTaskStatus.pending
        ? task
        : task.copyWith(status: SyncTaskStatus.pending);

    await _storage.saveTask(normalized);
    if (_disposed) return normalized;

    await _refreshCounts();
    if (_disposed) return normalized;

    _emitEvent(SyncTaskEnqueued(normalized, timestamp: _clock()));

    if (_autoProcess && _isOnline && !_isPaused) {
      unawaited(processQueue());
    }

    return normalized;
  }

  /// Processes all ready tasks in priority + FIFO order.
  ///
  /// Concurrent calls share the active processing cycle. Returns immediately
  /// if the queue is offline, paused, or disposed.
  Future<void> processQueue() {
    if (_disposed) return Future<void>.value();
    if (_isProcessing && _processingFuture != null) {
      return _processingFuture!;
    }
    final Future<void> future = _runProcessLoop();
    _processingFuture = future;
    return future;
  }

  Future<void> _runProcessLoop() async {
    _isProcessing = true;
    _cancelRetryTimer();

    try {
      await _ensureInitialized();
      if (_disposed) return;

      while (!_disposed && _isOnline && !_isPaused) {
        final SyncTask? nextTask = await _pickNextReadyTask();
        if (_disposed || nextTask == null) {
          break;
        }

        _setState(SyncQueueState.syncing);

        final SyncTask syncingTask = nextTask.copyWith(
          status: SyncTaskStatus.syncing,
        );
        await _storage.saveTask(syncingTask);
        if (_disposed) return;

        _emitEvent(SyncTaskStarted(syncingTask, timestamp: _clock()));

        SyncResult result;
        try {
          result = await _handler(syncingTask);
        } catch (error) {
          result = SyncResult.failure(
            errorMessage: error.toString(),
            retryable: true,
          );
        }

        if (_disposed) return;

        if (result.success) {
          final SyncTask succeededTask = syncingTask.copyWith(
            status: SyncTaskStatus.succeeded,
            clearNextRetryAt: true,
            clearLastError: true,
          );
          await _storage.saveTask(succeededTask);
          if (_disposed) return;

          await _refreshCounts();
          if (_disposed) return;

          _emitEvent(SyncTaskSucceeded(succeededTask, timestamp: _clock()));
        } else {
          final int nextAttempt = syncingTask.attemptCount + 1;
          final bool exhausted =
              !result.retryable || nextAttempt > syncingTask.maxRetries;

          final SyncTask failedSnapshot = syncingTask.copyWith(
            attemptCount: nextAttempt,
            lastError: result.errorMessage,
          );
          _emitEvent(
            SyncTaskFailed(
              failedSnapshot,
              errorMessage: result.errorMessage,
              timestamp: _clock(),
            ),
          );

          if (exhausted) {
            final SyncTask deadTask = failedSnapshot.copyWith(
              status: SyncTaskStatus.deadLetter,
              clearNextRetryAt: true,
            );
            await _storage.saveTask(deadTask);
            if (_disposed) return;

            await _refreshCounts();
            if (_disposed) return;

            _emitEvent(
              SyncTaskDeadLettered(
                deadTask,
                errorMessage: result.errorMessage,
                timestamp: _clock(),
              ),
            );
          } else {
            final Duration delay = _retryPolicy.computeDelay(nextAttempt);
            final DateTime nextRetryAt = _clock().add(delay);
            final SyncTask retryTask = failedSnapshot.copyWith(
              status: SyncTaskStatus.failed,
              nextRetryAt: nextRetryAt,
            );
            await _storage.saveTask(retryTask);
            if (_disposed) return;

            await _refreshCounts();
            if (_disposed) return;

            _emitEvent(
              SyncTaskRetryScheduled(
                retryTask,
                delay: delay,
                nextRetryAt: nextRetryAt,
                timestamp: _clock(),
              ),
            );
          }

          if (result.shouldPauseQueue) {
            pause();
            break;
          }
        }
      }
    } finally {
      _isProcessing = false;
      _processingFuture = null;
      if (!_disposed) {
        _syncIdleState();
        if (_isOnline && !_isPaused) {
          await _scheduleNextRetryTimer();
        }
      }
    }
  }

  Future<SyncTask?> _pickNextReadyTask() async {
    final List<SyncTask> tasks = await _storage.getAllTasks();
    if (_disposed) return null;

    final DateTime now = _clock();
    final List<SyncTask> ready = <SyncTask>[];

    for (final SyncTask task in tasks) {
      final bool isRunnable =
          task.status == SyncTaskStatus.pending ||
          task.status == SyncTaskStatus.failed;
      if (!isRunnable) continue;

      final DateTime? retryAt = task.nextRetryAt;
      if (retryAt != null && retryAt.isAfter(now)) {
        continue;
      }
      ready.add(task);
    }

    if (ready.isEmpty) return null;

    ready.sort((SyncTask a, SyncTask b) {
      final int byPriority = b.priority.weight.compareTo(a.priority.weight);
      if (byPriority != 0) return byPriority;
      final int byCreated = a.createdAt.compareTo(b.createdAt);
      if (byCreated != 0) return byCreated;
      return a.id.compareTo(b.id);
    });

    return ready.first;
  }

  Future<void> _scheduleNextRetryTimer() async {
    if (_disposed || !_isOnline || _isPaused || _isProcessing) return;

    final List<SyncTask> tasks = await _storage.getAllTasks();
    if (_disposed || !_isOnline || _isPaused) return;

    DateTime? earliest;
    for (final SyncTask task in tasks) {
      if (task.status == SyncTaskStatus.failed && task.nextRetryAt != null) {
        if (earliest == null || task.nextRetryAt!.isBefore(earliest)) {
          earliest = task.nextRetryAt;
        }
      }
    }

    if (earliest == null) return;

    final Duration wait = earliest.difference(_clock());
    final Duration clampedWait = wait.isNegative ? Duration.zero : wait;

    _cancelRetryTimer();
    _retryTimer = Timer(clampedWait, () {
      if (!_disposed && _isOnline && !_isPaused) {
        unawaited(processQueue());
      }
    });
  }

  void _cancelRetryTimer() {
    _retryTimer?.cancel();
    _retryTimer = null;
  }

  /// Pauses queue execution.
  ///
  /// New tasks can still be enqueued safely while paused and will flush when
  /// [resume] is called (assuming the queue is online).
  void pause() {
    if (_disposed || _isPaused) return;
    _isPaused = true;
    _cancelRetryTimer();
    _emitEvent(SyncQueuePaused(timestamp: _clock()));
    _syncIdleState();
  }

  /// Resumes queue execution after [pause].
  ///
  /// Automatically triggers [processQueue] if [autoProcess] is enabled and the
  /// queue is online.
  void resume() {
    if (_disposed || !_isPaused) return;
    _isPaused = false;
    _emitEvent(SyncQueueResumed(timestamp: _clock()));
    _syncIdleState();
    if (_autoProcess && _isOnline) {
      unawaited(processQueue());
    }
  }

  /// Updates the connectivity state of the queue.
  ///
  /// When `online` is `false`, pending tasks remain safely stored and retry
  /// timers are cancelled. When `online` transitions to `true`, queued tasks
  /// flush automatically unless paused.
  void setOnline(bool online) {
    if (_disposed || _isOnline == online) return;
    _isOnline = online;
    if (!online) {
      _cancelRetryTimer();
    }
    _syncIdleState();
    if (online && _autoProcess && !_isPaused) {
      unawaited(processQueue());
    }
  }

  /// Moves all [SyncTaskStatus.deadLetter] tasks back to
  /// [SyncTaskStatus.pending] with reset attempt counts.
  ///
  /// Returns the number of dead-letter tasks re-queued.
  Future<int> retryDeadLetters() async {
    if (_disposed) return 0;
    await _ensureInitialized();
    if (_disposed) return 0;

    final List<SyncTask> tasks = await _storage.getAllTasks();
    if (_disposed) return 0;

    final List<SyncTask> toRetry = <SyncTask>[];
    for (final SyncTask task in tasks) {
      if (task.status == SyncTaskStatus.deadLetter) {
        toRetry.add(
          task.copyWith(
            status: SyncTaskStatus.pending,
            attemptCount: 0,
            clearNextRetryAt: true,
            clearLastError: true,
          ),
        );
      }
    }

    if (toRetry.isEmpty) return 0;

    await _storage.saveAll(toRetry);
    if (_disposed) return toRetry.length;

    await _refreshCounts();
    if (_disposed) return toRetry.length;

    if (_autoProcess && _isOnline && !_isPaused) {
      unawaited(processQueue());
    }
    return toRetry.length;
  }

  /// Returns all tasks currently in storage, optionally filtered by [status].
  Future<List<SyncTask>> getTasks({SyncTaskStatus? status}) async {
    if (_disposed) return const <SyncTask>[];
    await _ensureInitialized();
    if (_disposed) return const <SyncTask>[];

    final List<SyncTask> tasks = await _storage.getAllTasks();
    if (status == null) return tasks;
    return List<SyncTask>.unmodifiable(
      tasks.where((SyncTask task) => task.status == status),
    );
  }

  /// Removes all [SyncTaskStatus.succeeded] tasks from storage.
  Future<void> purgeSucceeded() async {
    if (_disposed) return;
    await _ensureInitialized();
    if (_disposed) return;

    final List<SyncTask> tasks = await _storage.getAllTasks();
    for (final SyncTask task in tasks) {
      if (_disposed) return;
      if (task.status == SyncTaskStatus.succeeded) {
        await _storage.deleteTask(task.id);
      }
    }
    if (_disposed) return;
    await _refreshCounts();
  }

  /// Removes all tasks from storage and resets queue counters.
  Future<void> clear() async {
    if (_disposed) return;
    _cancelRetryTimer();
    await _ensureInitialized();
    if (_disposed) return;

    await _storage.clear();
    if (_disposed) return;

    await _refreshCounts();
  }

  /// Cancels active timers, closes stream controllers, disposes notifiers, and
  /// closes the underlying [SyncStorage].
  ///
  /// Safe to call multiple times. Subsequent calls to queue methods become
  /// no-ops without throwing uncaught errors.
  Future<void> dispose() async {
    if (_disposed) return;
    _disposed = true;
    _cancelRetryTimer();

    await _eventsController.close();
    await _stateStreamController.close();

    _stateNotifier.dispose();
    _pendingCountNotifier.dispose();
    _succeededCountNotifier.dispose();
    _deadLetterCountNotifier.dispose();

    await _storage.close();
  }

  Future<void> _refreshCounts() async {
    if (_disposed) return;
    final List<SyncTask> tasks = await _storage.getAllTasks();
    if (_disposed) return;

    int pending = 0;
    int succeeded = 0;
    int deadLetter = 0;

    for (final SyncTask task in tasks) {
      switch (task.status) {
        case SyncTaskStatus.pending:
        case SyncTaskStatus.syncing:
        case SyncTaskStatus.failed:
          pending++;
        case SyncTaskStatus.succeeded:
          succeeded++;
        case SyncTaskStatus.deadLetter:
          deadLetter++;
      }
    }

    _pendingCountNotifier.value = pending;
    _succeededCountNotifier.value = succeeded;
    _deadLetterCountNotifier.value = deadLetter;
  }

  void _syncIdleState() {
    if (_disposed || _isProcessing) return;
    if (!_isOnline) {
      _setState(SyncQueueState.offline);
    } else if (_isPaused) {
      _setState(SyncQueueState.paused);
    } else {
      _setState(SyncQueueState.idle);
    }
  }

  void _setState(SyncQueueState next) {
    if (_disposed || _stateNotifier.value == next) return;
    _stateNotifier.value = next;
    if (!_stateStreamController.isClosed) {
      _stateStreamController.add(next);
    }
  }

  void _emitEvent(SyncEvent event) {
    if (_disposed || _eventsController.isClosed) return;
    _eventsController.add(event);
  }
}
