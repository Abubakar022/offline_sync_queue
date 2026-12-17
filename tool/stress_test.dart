import 'dart:async';
import 'dart:math';

import 'package:flutter_test/flutter_test.dart';
import 'package:dart_offline_sync_queue/dart_offline_sync_queue.dart';

void main() {
  test('randomized offline/online flapping and failure stress simulation', () async {
    final Random rng = Random(2026);
    int handlerCalls = 0;
    int simulatedTimeMs = 0;

    final OfflineSyncQueue queue = OfflineSyncQueue(
      initialOnline: false,
      retryPolicy: RetryPolicy(
        maxRetries: 2,
        baseDelay: const Duration(milliseconds: 5),
        maxDelay: const Duration(milliseconds: 25),
        jitterFactor: 0.2,
        random: rng,
      ),
      clock: () => DateTime.fromMillisecondsSinceEpoch(
        1796000000000 + simulatedTimeMs,
        isUtc: true,
      ),
      handler: (SyncTask task) async {
        handlerCalls++;
        final double roll = rng.nextDouble();
        if (roll < 0.20) {
          return const SyncResult.failure(
            errorMessage: 'Simulated 503 Service Unavailable',
            retryable: true,
          );
        }
        if (roll < 0.25) {
          return const SyncResult.failure(
            errorMessage: 'Simulated 422 Validation Error',
            retryable: false,
          );
        }
        return const SyncResult.success();
      },
    );

    final List<String> sampleLogs = <String>[];
    final StreamSubscription<SyncEvent> sub = queue.events.listen((
      SyncEvent event,
    ) {
      if (sampleLogs.length < 12) {
        switch (event) {
          case SyncTaskEnqueued(:final task):
            sampleLogs.add(
              '[ENQUEUED] ${task.id} (${task.priority.name}, type=${task.type})',
            );
          case SyncTaskStarted(:final task):
            sampleLogs.add(
              '[STARTED]  ${task.id} (attempt ${task.attemptCount + 1})',
            );
          case SyncTaskSucceeded(:final task):
            sampleLogs.add('[SUCCEEDED] ${task.id}');
          case SyncTaskRetryScheduled(:final task, :final delay):
            sampleLogs.add(
              '[RETRY]    ${task.id} scheduled in ${delay.inMilliseconds}ms',
            );
          case SyncTaskFailed(:final task, :final errorMessage):
            sampleLogs.add('[FAILED]   ${task.id} -> $errorMessage');
          case SyncTaskDeadLettered(:final task, :final errorMessage):
            sampleLogs.add('[DEAD-LTR] ${task.id} -> $errorMessage');
          case SyncQueuePaused():
            sampleLogs.add('[PAUSED]   queue paused');
          case SyncQueueResumed():
            sampleLogs.add('[RESUMED]  queue resumed');
        }
      }
    });

    const int totalTasks = 120;
    for (int i = 0; i < totalTasks; i++) {
      final SyncPriority priority =
          SyncPriority.values[rng.nextInt(SyncPriority.values.length)];
      final String idempotencyKey = i % 10 == 0
          ? 'shared-key-${i ~/ 10}'
          : 'unique-$i';

      await queue.enqueue(
        SyncTask(
          id: 'task-$i',
          type: i.isEven ? 'create_order' : 'update_note',
          payload: <String, Object?>{'index': i},
          idempotencyKey: idempotencyKey,
          priority: priority,
          maxRetries: 2,
        ),
      );

      // Randomly flap connectivity and pause/resume.
      if (i % 7 == 0) {
        queue.setOnline(rng.nextBool());
      }
      if (i % 23 == 0) {
        queue.pause();
        queue.resume();
      }
      simulatedTimeMs += 5;
      await Future<void>.delayed(const Duration(milliseconds: 2));
    }

    // Bring queue online and allow all retries to settle.
    queue.setOnline(true);
    for (int step = 0; step < 25; step++) {
      simulatedTimeMs += 30;
      await queue.processQueue();
      if (queue.pendingCount.value == 0) break;
      await Future<void>.delayed(const Duration(milliseconds: 10));
    }

    final int succeeded = queue.succeededCount.value;
    final int deadLetter = queue.deadLetterCount.value;
    final int pending = queue.pendingCount.value;

    // Print human-readable summary for visual verification.
    // ignore: avoid_print
    print('=== dart_offline_sync_queue Stress Simulation ===');
    // ignore: avoid_print
    print('Sample Event Trace (first 12 events):');
    for (final String line in sampleLogs) {
      // ignore: avoid_print
      print('  $line');
    }
    // ignore: avoid_print
    print(
      'Final Counts -> Total Enqueued: $totalTasks | '
      'Succeeded: $succeeded | Dead-Letter: $deadLetter | Pending: $pending | '
      'Handler Calls: $handlerCalls',
    );

    expect(pending, 0);
    expect(succeeded + deadLetter, totalTasks);
    expect(queue.state.value, SyncQueueState.idle);

    await sub.cancel();
    await queue.dispose();
  });
}
