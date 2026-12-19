import 'dart:math';

import 'package:flutter_test/flutter_test.dart';
import 'package:dart_offline_sync_queue/dart_offline_sync_queue.dart';

void main() {
  group('SyncTask', () {
    test('serializes and deserializes JSON round-trip accurately', () {
      final DateTime created = DateTime.utc(2026, 12, 1, 10, 30);
      final DateTime retryAt = DateTime.utc(2026, 12, 1, 10, 35);
      final SyncTask original = SyncTask(
        id: 'task-1',
        type: 'create_order',
        payload: const <String, Object?>{'item': 'coffee', 'qty': 2},
        idempotencyKey: 'idem-1',
        priority: SyncPriority.high,
        attemptCount: 1,
        maxRetries: 5,
        createdAt: created,
        nextRetryAt: retryAt,
        status: SyncTaskStatus.failed,
        lastError: 'timeout',
      );

      final Map<String, Object?> json = original.toJson();
      final SyncTask restored = SyncTask.fromJson(json);

      expect(restored, equals(original));
      expect(restored.hashCode, equals(original.hashCode));
      expect(restored.toString(), contains('task-1'));
      expect(() => restored.payload['extra'] = 1, throwsUnsupportedError);
    });

    test('fromJson falls back gracefully on unknown enum values', () {
      final SyncTask task = SyncTask.fromJson(<String, Object?>{
        'id': 't2',
        'type': 'ping',
        'createdAt': '2026-12-01T00:00:00.000Z',
        'priority': 'unknown_priority',
        'status': 'unknown_status',
      });

      expect(task.priority, SyncPriority.normal);
      expect(task.status, SyncTaskStatus.pending);
      expect(task.payload, isEmpty);
      expect(task.nextRetryAt, isNull);
    });

    test('copyWith updates and clears nullable fields', () {
      final SyncTask task = SyncTask(
        id: 't3',
        type: 'sync',
        nextRetryAt: DateTime.utc(2026, 12, 1),
        lastError: 'err',
      );

      final SyncTask updated = task.copyWith(
        status: SyncTaskStatus.succeeded,
        clearNextRetryAt: true,
        clearLastError: true,
      );

      expect(updated.status, SyncTaskStatus.succeeded);
      expect(updated.nextRetryAt, isNull);
      expect(updated.lastError, isNull);
    });
  });

  group('SyncResult', () {
    test('named constructors and value equality', () {
      const SyncResult ok = SyncResult.success();
      const SyncResult fail = SyncResult.failure(
        errorMessage: 'bad',
        retryable: false,
      );
      const SyncResult pause = SyncResult.pause(errorMessage: '401');

      expect(ok.success, isTrue);
      expect(ok.toString(), 'SyncResult.success()');
      expect(fail.retryable, isFalse);
      expect(fail.errorMessage, 'bad');
      expect(pause.shouldPauseQueue, isTrue);
      expect(pause.retryable, isTrue);
      expect(ok, equals(const SyncResult(success: true, retryable: false)));
      expect(ok.hashCode, isNot(equals(fail.hashCode)));
      expect(fail.toString(), contains('retryable: false'));
    });
  });

  group('RetryPolicy', () {
    test(
      'computes exponential backoff without jitter and caps at maxDelay',
      () {
        final RetryPolicy policy = RetryPolicy(
          baseDelay: const Duration(seconds: 2),
          maxDelay: const Duration(seconds: 10),
          backoffMultiplier: 2.0,
          jitterFactor: 0.0,
        );

        expect(policy.computeDelay(1), const Duration(seconds: 2));
        expect(policy.computeDelay(2), const Duration(seconds: 4));
        expect(policy.computeDelay(3), const Duration(seconds: 8));
        expect(policy.computeDelay(4), const Duration(seconds: 10));
      },
    );

    test('applies deterministic seeded jitter within bounds', () {
      final RetryPolicy policyA = RetryPolicy(
        baseDelay: const Duration(seconds: 10),
        maxDelay: const Duration(seconds: 30),
        jitterFactor: 0.2,
        random: Random(42),
      );
      final RetryPolicy policyB = RetryPolicy(
        baseDelay: const Duration(seconds: 10),
        maxDelay: const Duration(seconds: 30),
        jitterFactor: 0.2,
        random: Random(42),
      );

      final Duration delayA = policyA.computeDelay(1);
      final Duration delayB = policyB.computeDelay(1);

      expect(delayA, equals(delayB));
      expect(delayA.inMilliseconds, inInclusiveRange(8000, 12000));
    });

    test('noRetry returns zero delay', () {
      final RetryPolicy policy = RetryPolicy.noRetry();
      expect(policy.maxRetries, 0);
      expect(policy.computeDelay(1), Duration.zero);
    });
  });

  group('InMemorySyncStorage', () {
    test('supports full CRUD lifecycle', () async {
      final InMemorySyncStorage storage = InMemorySyncStorage();
      await storage.init();

      final SyncTask t1 = SyncTask(id: '1', type: 'a');
      final SyncTask t2 = SyncTask(id: '2', type: 'b');

      await storage.saveTask(t1);
      expect(await storage.getTask('1'), equals(t1));

      await storage.saveAll(<SyncTask>[t1, t2]);
      expect((await storage.getAllTasks()).length, 2);

      await storage.deleteTask('1');
      expect(await storage.getTask('1'), isNull);

      await storage.clear();
      expect(await storage.getAllTasks(), isEmpty);
      await storage.close();
    });
  });
}
