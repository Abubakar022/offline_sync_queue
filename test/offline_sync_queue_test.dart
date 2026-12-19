import 'dart:async';

import 'package:fake_async/fake_async.dart';
import 'package:flutter_test/flutter_test.dart';
import 'package:dart_offline_sync_queue/dart_offline_sync_queue.dart';

void main() {
  group('OfflineSyncQueue', () {
    test('enqueues and processes tasks in priority then FIFO order', () async {
      final List<String> executedOrder = <String>[];
      final DateTime baseTime = DateTime.utc(2026, 12, 1, 12);

      final OfflineSyncQueue queue = OfflineSyncQueue(
        autoProcess: false,
        handler: (SyncTask task) async {
          executedOrder.add(task.id);
          return const SyncResult.success();
        },
      );

      await queue.enqueue(
        SyncTask(
          id: 'low-1',
          type: 'log',
          priority: SyncPriority.low,
          createdAt: baseTime,
        ),
      );
      await queue.enqueue(
        SyncTask(
          id: 'normal-1',
          type: 'save',
          priority: SyncPriority.normal,
          createdAt: baseTime.add(const Duration(seconds: 1)),
        ),
      );
      await queue.enqueue(
        SyncTask(
          id: 'critical-1',
          type: 'pay',
          priority: SyncPriority.critical,
          createdAt: baseTime.add(const Duration(seconds: 5)),
        ),
      );
      await queue.enqueue(
        SyncTask(
          id: 'normal-2',
          type: 'save',
          priority: SyncPriority.normal,
          createdAt: baseTime.add(const Duration(seconds: 2)),
        ),
      );

      expect(queue.pendingCount.value, 4);
      await queue.processQueue();

      expect(executedOrder, <String>[
        'critical-1',
        'normal-1',
        'normal-2',
        'low-1',
      ]);
      expect(queue.pendingCount.value, 0);
      expect(queue.succeededCount.value, 4);
      expect(queue.state.value, SyncQueueState.idle);

      await queue.dispose();
    });

    test('deduplicates active tasks by idempotencyKey and id', () async {
      final OfflineSyncQueue queue = OfflineSyncQueue(
        initialOnline: false,
        handler: (_) async => const SyncResult.success(),
      );

      final SyncTask first = await queue.enqueue(
        SyncTask(id: 'a1', type: 'order', idempotencyKey: 'order-123'),
      );
      final SyncTask duplicateKey = await queue.enqueue(
        SyncTask(id: 'a2', type: 'order', idempotencyKey: 'order-123'),
      );
      final SyncTask duplicateId = await queue.enqueue(
        SyncTask(id: 'a1', type: 'order'),
      );

      expect(duplicateKey.id, first.id);
      expect(duplicateId.id, first.id);
      expect(queue.pendingCount.value, 1);

      await queue.dispose();
    });

    test('retries with exponential backoff and moves to deadLetter', () {
      fakeAsync((FakeAsync async) {
        int attempts = 0;
        final List<SyncEvent> events = <SyncEvent>[];

        final OfflineSyncQueue queue = OfflineSyncQueue(
          retryPolicy: RetryPolicy(
            maxRetries: 2,
            baseDelay: const Duration(seconds: 2),
            backoffMultiplier: 2.0,
            jitterFactor: 0.0,
          ),
          clock: () => async.getClock(DateTime.utc(2026, 12, 1)).now(),
          handler: (SyncTask task) async {
            attempts++;
            return const SyncResult.failure(errorMessage: 'server 503');
          },
        );

        final StreamSubscription<SyncEvent> sub = queue.events.listen(
          events.add,
        );

        unawaited(
          queue.enqueue(SyncTask(id: 'retry-1', type: 'upload', maxRetries: 2)),
        );

        // Initial attempt runs immediately.
        async.flushMicrotasks();
        expect(attempts, 1);
        expect(queue.pendingCount.value, 1);
        expect(queue.deadLetterCount.value, 0);

        // 1st retry after 2 seconds.
        async.elapse(const Duration(seconds: 2));
        expect(attempts, 2);
        expect(queue.deadLetterCount.value, 0);

        // 2nd retry after 4 seconds -> exhausts maxRetries (2) -> deadLetter.
        async.elapse(const Duration(seconds: 4));
        expect(attempts, 3);
        expect(queue.pendingCount.value, 0);
        expect(queue.deadLetterCount.value, 1);

        expect(events.whereType<SyncTaskRetryScheduled>().length, 2);
        expect(events.whereType<SyncTaskDeadLettered>().length, 1);

        unawaited(sub.cancel());
        unawaited(queue.dispose());
        async.flushMicrotasks();
      });
    });

    test('non-retryable failure moves directly to deadLetter', () async {
      final OfflineSyncQueue queue = OfflineSyncQueue(
        autoProcess: false,
        handler: (_) async => const SyncResult.failure(
          errorMessage: '400 bad request',
          retryable: false,
        ),
      );

      await queue.enqueue(SyncTask(id: 'bad-1', type: 'form', maxRetries: 5));
      await queue.processQueue();

      expect(queue.pendingCount.value, 0);
      expect(queue.deadLetterCount.value, 1);

      final List<SyncTask> dead = await queue.getTasks(
        status: SyncTaskStatus.deadLetter,
      );
      expect(dead.single.lastError, '400 bad request');

      final int retried = await queue.retryDeadLetters();
      expect(retried, 1);
      expect(queue.pendingCount.value, 1);
      expect(queue.deadLetterCount.value, 0);

      await queue.dispose();
    });

    test('handles pause, resume, offline, online, and handler pause', () async {
      int runCount = 0;
      bool shouldPause = true;
      final List<SyncQueueState> states = <SyncQueueState>[];

      final OfflineSyncQueue queue = OfflineSyncQueue(
        initialOnline: false,
        retryPolicy: RetryPolicy(
          baseDelay: Duration.zero,
          maxDelay: Duration.zero,
          jitterFactor: 0.0,
        ),
        handler: (_) async {
          runCount++;
          if (shouldPause) {
            return const SyncResult.pause(errorMessage: 'auth expired');
          }
          return const SyncResult.success();
        },
      );
      final StreamSubscription<SyncQueueState> sub = queue.stateStream.listen(
        states.add,
      );

      expect(queue.state.value, SyncQueueState.offline);
      await queue.enqueue(SyncTask(id: 'p1', type: 'mutation'));
      expect(runCount, 0);

      // Coming online flushes, handler returns SyncResult.pause -> pauses queue.
      queue.setOnline(true);
      await Future<void>.delayed(Duration.zero);
      await Future<void>.delayed(Duration.zero);
      expect(runCount, 1);
      expect(queue.isPaused, isTrue);
      expect(queue.state.value, SyncQueueState.paused);

      // Going offline then online while paused must NOT auto-flush.
      queue.setOnline(false);
      expect(queue.state.value, SyncQueueState.offline);
      queue.setOnline(true);
      expect(queue.state.value, SyncQueueState.paused);
      expect(runCount, 1);

      // Resuming with fixed handler completes the task.
      shouldPause = false;
      queue.resume();
      await Future<void>.delayed(Duration.zero);
      await Future<void>.delayed(Duration.zero);
      await Future<void>.delayed(Duration.zero);

      expect(queue.isPaused, isFalse);
      expect(queue.succeededCount.value, 1);
      expect(states, contains(SyncQueueState.paused));

      await sub.cancel();
      await queue.dispose();
    });

    test('catches thrown handler exceptions as retryable failures', () async {
      final OfflineSyncQueue queue = OfflineSyncQueue(
        autoProcess: false,
        handler: (_) async => throw StateError('network socket closed'),
      );

      await queue.enqueue(SyncTask(id: 'ex-1', type: 'post', maxRetries: 0));
      await queue.processQueue();

      expect(queue.deadLetterCount.value, 1);
      final List<SyncTask> dead = await queue.getTasks(
        status: SyncTaskStatus.deadLetter,
      );
      expect(dead.single.lastError, contains('network socket closed'));

      await queue.dispose();
    });

    test(
      'recovers interrupted syncing tasks on init and purges succeeded',
      () async {
        final InMemorySyncStorage storage = InMemorySyncStorage();
        await storage.saveTask(
          SyncTask(
            id: 'stuck-1',
            type: 'order',
            status: SyncTaskStatus.syncing,
          ),
        );

        final OfflineSyncQueue queue = OfflineSyncQueue(
          storage: storage,
          autoProcess: false,
          handler: (_) async => const SyncResult.success(),
        );
        await queue.init();

        expect(queue.pendingCount.value, 1);
        await queue.processQueue();
        expect(queue.succeededCount.value, 1);

        await queue.purgeSucceeded();
        expect(queue.succeededCount.value, 0);
        expect(await queue.getTasks(), isEmpty);

        await queue.enqueue(SyncTask(id: 'c1', type: 'note'));
        await queue.clear();
        expect(queue.pendingCount.value, 0);

        await queue.dispose();
      },
    );

    test(
      'dispose cancels timers and ignores post-dispose calls safely',
      () async {
        final Completer<SyncResult> inFlight = Completer<SyncResult>();
        final OfflineSyncQueue queue = OfflineSyncQueue(
          handler: (_) => inFlight.future,
        );

        await queue.enqueue(SyncTask(id: 'd1', type: 'slow'));
        await queue.dispose();
        // Calling dispose twice is safe.
        await queue.dispose();

        // Completing the in-flight handler after dispose must not throw.
        inFlight.complete(const SyncResult.success());
        await Future<void>.delayed(Duration.zero);

        // Post-dispose mutations are safe no-ops.
        await queue.enqueue(SyncTask(id: 'd2', type: 'after'));
        await queue.processQueue();
        queue.pause();
        queue.resume();
        queue.setOnline(false);
        expect(await queue.retryDeadLetters(), 0);
        expect(await queue.getTasks(), isEmpty);
        await queue.purgeSucceeded();
        await queue.clear();
        expect(queue.isDisposed, isTrue);
      },
    );
  });
}
