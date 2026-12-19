import 'package:flutter/foundation.dart';

import 'sync_enums.dart';

/// An immutable unit of offline work to be synchronized when connectivity allows.
///
/// ```dart
/// final task = SyncTask(
///   id: 'order-42',
///   type: 'create_order',
///   payload: {'item': 'coffee', 'qty': 2},
///   idempotencyKey: 'create_order:order-42',
///   priority: SyncPriority.high,
/// );
/// ```
@immutable
class SyncTask {
  /// Creates an immutable [SyncTask].
  SyncTask({
    required this.id,
    required this.type,
    Map<String, Object?> payload = const <String, Object?>{},
    this.idempotencyKey,
    this.priority = SyncPriority.normal,
    this.attemptCount = 0,
    this.maxRetries = 3,
    DateTime? createdAt,
    this.nextRetryAt,
    this.status = SyncTaskStatus.pending,
    this.lastError,
  }) : payload = Map<String, Object?>.unmodifiable(payload),
       createdAt = createdAt ?? DateTime.now().toUtc();

  /// Reconstructs a [SyncTask] from a JSON-compatible map.
  factory SyncTask.fromJson(Map<String, Object?> json) {
    final rawPayload = json['payload'];
    final parsedPayload = rawPayload is Map
        ? rawPayload.map(
            (Object? key, Object? value) => MapEntry(key.toString(), value),
          )
        : const <String, Object?>{};

    final priorityName = json['priority'] as String?;
    final statusName = json['status'] as String?;
    final nextRetryRaw = json['nextRetryAt'] as String?;

    return SyncTask(
      id: json['id']! as String,
      type: json['type']! as String,
      payload: parsedPayload,
      idempotencyKey: json['idempotencyKey'] as String?,
      priority: SyncPriority.values.firstWhere(
        (SyncPriority p) => p.name == priorityName,
        orElse: () => SyncPriority.normal,
      ),
      attemptCount: (json['attemptCount'] as num?)?.toInt() ?? 0,
      maxRetries: (json['maxRetries'] as num?)?.toInt() ?? 3,
      createdAt: DateTime.parse(json['createdAt']! as String),
      nextRetryAt: nextRetryRaw != null ? DateTime.parse(nextRetryRaw) : null,
      status: SyncTaskStatus.values.firstWhere(
        (SyncTaskStatus s) => s.name == statusName,
        orElse: () => SyncTaskStatus.pending,
      ),
      lastError: json['lastError'] as String?,
    );
  }

  /// Unique identifier for this task.
  final String id;

  /// Logical operation name (e.g., `'create_order'`, `'update_profile'`).
  final String type;

  /// JSON-serializable data required to execute this mutation.
  final Map<String, Object?> payload;

  /// Optional deduplication key to prevent duplicate queued mutations.
  ///
  /// When non-null, enqueuing a new task with the same [idempotencyKey] as an
  /// already-active task in the queue returns the existing task instead of
  /// creating a duplicate.
  final String? idempotencyKey;

  /// Scheduling priority for this task.
  final SyncPriority priority;

  /// Number of execution attempts made so far.
  final int attemptCount;

  /// Maximum retry attempts allowed before moving to [SyncTaskStatus.deadLetter].
  final int maxRetries;

  /// Timestamp when this task was created.
  final DateTime createdAt;

  /// Earliest time the task may be retried, or `null` if ready immediately.
  final DateTime? nextRetryAt;

  /// Current lifecycle status of this task.
  final SyncTaskStatus status;

  /// Error message from the most recent failed attempt, if any.
  final String? lastError;

  /// Converts this task into a JSON-compatible map for persistent storage.
  Map<String, Object?> toJson() {
    return <String, Object?>{
      'id': id,
      'type': type,
      'payload': Map<String, Object?>.of(payload),
      'idempotencyKey': idempotencyKey,
      'priority': priority.name,
      'attemptCount': attemptCount,
      'maxRetries': maxRetries,
      'createdAt': createdAt.toUtc().toIso8601String(),
      'nextRetryAt': nextRetryAt?.toUtc().toIso8601String(),
      'status': status.name,
      'lastError': lastError,
    };
  }

  /// Returns a copy of this task with the specified fields updated.
  ///
  /// Pass `clearNextRetryAt: true` or `clearLastError: true` to explicitly
  /// reset those nullable fields to `null`.
  SyncTask copyWith({
    String? id,
    String? type,
    Map<String, Object?>? payload,
    String? idempotencyKey,
    SyncPriority? priority,
    int? attemptCount,
    int? maxRetries,
    DateTime? createdAt,
    DateTime? nextRetryAt,
    bool clearNextRetryAt = false,
    SyncTaskStatus? status,
    String? lastError,
    bool clearLastError = false,
  }) {
    return SyncTask(
      id: id ?? this.id,
      type: type ?? this.type,
      payload: payload ?? this.payload,
      idempotencyKey: idempotencyKey ?? this.idempotencyKey,
      priority: priority ?? this.priority,
      attemptCount: attemptCount ?? this.attemptCount,
      maxRetries: maxRetries ?? this.maxRetries,
      createdAt: createdAt ?? this.createdAt,
      nextRetryAt: clearNextRetryAt ? null : (nextRetryAt ?? this.nextRetryAt),
      status: status ?? this.status,
      lastError: clearLastError ? null : (lastError ?? this.lastError),
    );
  }

  @override
  bool operator ==(Object other) {
    if (identical(this, other)) return true;
    return other is SyncTask &&
        other.id == id &&
        other.type == type &&
        mapEquals(other.payload, payload) &&
        other.idempotencyKey == idempotencyKey &&
        other.priority == priority &&
        other.attemptCount == attemptCount &&
        other.maxRetries == maxRetries &&
        other.createdAt == createdAt &&
        other.nextRetryAt == nextRetryAt &&
        other.status == status &&
        other.lastError == lastError;
  }

  @override
  int get hashCode => Object.hash(
    id,
    type,
    Object.hashAllUnordered(
      payload.entries.map(
        (MapEntry<String, Object?> e) => Object.hash(e.key, e.value),
      ),
    ),
    idempotencyKey,
    priority,
    attemptCount,
    maxRetries,
    createdAt,
    nextRetryAt,
    status,
    lastError,
  );

  @override
  String toString() {
    return 'SyncTask(id: $id, type: $type, status: ${status.name}, '
        'priority: ${priority.name}, attemptCount: $attemptCount/$maxRetries)';
  }
}
