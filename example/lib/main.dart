import 'dart:async';

import 'package:flutter/foundation.dart';
import 'package:flutter/widgets.dart';
import 'package:dart_offline_sync_queue/dart_offline_sync_queue.dart';

void main() {
  runApp(const OfflineSyncExampleApp());
}

/// Minimal Flutter demo showcasing [OfflineSyncQueue].
class OfflineSyncExampleApp extends StatelessWidget {
  /// Creates the example application.
  const OfflineSyncExampleApp({super.key});

  @override
  Widget build(BuildContext context) {
    return WidgetsApp(
      title: 'Offline Sync Queue Demo',
      color: const Color(0xFF3F51B5),
      pageRouteBuilder: <T>(RouteSettings settings, WidgetBuilder builder) {
        return PageRouteBuilder<T>(
          settings: settings,
          pageBuilder: (BuildContext context, _, _) => builder(context),
        );
      },
      home: const SyncDemoPage(),
    );
  }
}

/// Interactive demo page for enqueuing tasks, toggling connectivity, and
/// simulating transient server errors.
class SyncDemoPage extends StatefulWidget {
  /// Creates the demo page.
  const SyncDemoPage({super.key});

  @override
  State<SyncDemoPage> createState() => _SyncDemoPageState();
}

class _SyncDemoPageState extends State<SyncDemoPage> {
  late final OfflineSyncQueue _queue;
  StreamSubscription<SyncEvent>? _eventSub;
  final List<String> _logs = <String>[];

  bool _isOnline = true;
  bool _simulateServerFailure = false;
  int _taskCounter = 0;

  @override
  void initState() {
    super.initState();
    _queue = OfflineSyncQueue(
      retryPolicy: RetryPolicy(
        maxRetries: 2,
        baseDelay: const Duration(seconds: 2),
        maxDelay: const Duration(seconds: 10),
        jitterFactor: 0.1,
      ),
      handler: _handleSyncTask,
    );

    _eventSub = _queue.events.listen((SyncEvent event) {
      if (!mounted) return;
      final String entry = switch (event) {
        SyncTaskEnqueued(:final task) => 'Enqueued ${task.id}',
        SyncTaskStarted(:final task) =>
          'Syncing ${task.id} (attempt ${task.attemptCount + 1})',
        SyncTaskSucceeded(:final task) => 'Succeeded ${task.id}',
        SyncTaskRetryScheduled(:final task, :final delay) =>
          'Retry ${task.id} in ${delay.inMilliseconds}ms',
        SyncTaskFailed(:final task, :final errorMessage) =>
          'Failed ${task.id}: $errorMessage',
        SyncTaskDeadLettered(:final task) => 'Dead-lettered ${task.id}',
        SyncQueuePaused() => 'Queue paused',
        SyncQueueResumed() => 'Queue resumed',
      };
      setState(() {
        _logs.insert(0, entry);
        if (_logs.length > 30) {
          _logs.removeLast();
        }
      });
    });
  }

  Future<SyncResult> _handleSyncTask(SyncTask task) async {
    await Future<void>.delayed(const Duration(milliseconds: 350));
    if (_simulateServerFailure) {
      return const SyncResult.failure(
        errorMessage: '503 Service Unavailable',
        retryable: true,
      );
    }
    return const SyncResult.success();
  }

  Future<void> _enqueueOrder() async {
    _taskCounter++;
    await _queue.enqueue(
      SyncTask(
        id: 'order-$_taskCounter',
        type: 'create_order',
        payload: <String, Object?>{'orderNumber': _taskCounter},
        idempotencyKey: 'create_order:$_taskCounter',
        priority: SyncPriority.high,
        maxRetries: 2,
      ),
    );
  }

  @override
  void dispose() {
    unawaited(_eventSub?.cancel());
    unawaited(_queue.dispose());
    super.dispose();
  }

  @override
  Widget build(BuildContext context) {
    return Container(
      color: const Color(0xFFF7F8FA),
      child: SafeArea(
        child: Padding(
          padding: const EdgeInsets.all(16),
          child: Column(
            crossAxisAlignment: CrossAxisAlignment.stretch,
            children: <Widget>[
              const Text(
                'Offline Sync Queue Demo',
                style: TextStyle(
                  fontSize: 20,
                  fontWeight: FontWeight.bold,
                  color: Color(0xFF1A1C1E),
                ),
              ),
              const SizedBox(height: 12),
              Row(
                children: <Widget>[
                  Expanded(
                    child: _CountCard(
                      label: 'Pending',
                      listenable: _queue.pendingCount,
                      color: const Color(0xFFD97706),
                    ),
                  ),
                  const SizedBox(width: 8),
                  Expanded(
                    child: _CountCard(
                      label: 'Succeeded',
                      listenable: _queue.succeededCount,
                      color: const Color(0xFF16A34A),
                    ),
                  ),
                  const SizedBox(width: 8),
                  Expanded(
                    child: _CountCard(
                      label: 'Dead-Letter',
                      listenable: _queue.deadLetterCount,
                      color: const Color(0xFFDC2626),
                    ),
                  ),
                ],
              ),
              const SizedBox(height: 12),
              Wrap(
                spacing: 8,
                runSpacing: 8,
                children: <Widget>[
                  _ActionButton(
                    label: _isOnline ? 'Online: ON' : 'Online: OFF',
                    onTap: () {
                      setState(() => _isOnline = !_isOnline);
                      _queue.setOnline(_isOnline);
                    },
                  ),
                  _ActionButton(
                    label: _simulateServerFailure
                        ? 'Fail 503: ON'
                        : 'Fail 503: OFF',
                    onTap: () {
                      setState(
                        () => _simulateServerFailure = !_simulateServerFailure,
                      );
                    },
                  ),
                  _ActionButton(
                    label: 'Enqueue Order',
                    onTap: _enqueueOrder,
                  ),
                  _ActionButton(
                    label: 'Retry Dead-Letters',
                    onTap: _queue.retryDeadLetters,
                  ),
                  _ActionButton(
                    label: 'Clear All',
                    onTap: _queue.clear,
                  ),
                ],
              ),
              const SizedBox(height: 16),
              const Text(
                'Event Log',
                style: TextStyle(
                  fontWeight: FontWeight.bold,
                  color: Color(0xFF1A1C1E),
                ),
              ),
              const SizedBox(height: 8),
              Expanded(
                child: ListView.builder(
                  itemCount: _logs.length,
                  itemBuilder: (BuildContext context, int index) {
                    return Padding(
                      padding: const EdgeInsets.symmetric(vertical: 2),
                      child: Text(
                        _logs[index],
                        style: const TextStyle(color: Color(0xFF374151)),
                      ),
                    );
                  },
                ),
              ),
            ],
          ),
        ),
      ),
    );
  }
}

class _CountCard extends StatelessWidget {
  const _CountCard({
    required this.label,
    required this.listenable,
    required this.color,
  });

  final String label;
  final ValueListenable<int> listenable;
  final Color color;

  @override
  Widget build(BuildContext context) {
    return Container(
      padding: const EdgeInsets.all(12),
      decoration: BoxDecoration(
        color: const Color(0xFFFFFFFF),
        borderRadius: BorderRadius.circular(8),
      ),
      child: ValueListenableBuilder<int>(
        valueListenable: listenable,
        builder: (BuildContext context, int count, _) {
          return Column(
            children: <Widget>[
              Text(
                '$count',
                style: TextStyle(
                  fontSize: 22,
                  fontWeight: FontWeight.bold,
                  color: color,
                ),
              ),
              const SizedBox(height: 4),
              Text(
                label,
                style: const TextStyle(color: Color(0xFF4B5563)),
              ),
            ],
          );
        },
      ),
    );
  }
}

class _ActionButton extends StatelessWidget {
  const _ActionButton({required this.label, required this.onTap});

  final String label;
  final VoidCallback onTap;

  @override
  Widget build(BuildContext context) {
    return GestureDetector(
      onTap: onTap,
      child: Container(
        padding: const EdgeInsets.symmetric(horizontal: 12, vertical: 8),
        decoration: BoxDecoration(
          color: const Color(0xFF3F51B5),
          borderRadius: BorderRadius.circular(6),
        ),
        child: Text(
          label,
          style: const TextStyle(
            color: Color(0xFFFFFFFF),
            fontWeight: FontWeight.w600,
          ),
        ),
      ),
    );
  }
}
