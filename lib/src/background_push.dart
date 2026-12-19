import 'protocol/message.dart';

/// Reference back to a local change so a background ack can update local seqnum cleanly.
class BackgroundChangeRef {
  final int localSeqnum;
  final String tableName;
  final String rowId;

  const BackgroundChangeRef({
    required this.localSeqnum,
    required this.tableName,
    required this.rowId,
  });

  Map<String, dynamic> toMap() => {
        'localSeqnum': localSeqnum,
        'tableName': tableName,
        'rowId': rowId,
      };

  factory BackgroundChangeRef.fromMap(Map<String, dynamic> map) => BackgroundChangeRef(
        localSeqnum: (map['localSeqnum'] as num).toInt(),
        tableName: map['tableName'] as String,
        rowId: map['rowId'] as String,
      );
}

/// One HTTP push batch ready to POST verbatim to [pushUrl].
class BackgroundPushBatch {
  final String topic;
  final String pushUrl;
  final String bodyJson;
  final List<BackgroundChangeRef> changeRefs;

  const BackgroundPushBatch({
    required this.topic,
    required this.pushUrl,
    required this.bodyJson,
    required this.changeRefs,
  });

  Map<String, dynamic> toMap() => {
        'topic': topic,
        'pushUrl': pushUrl,
        'bodyJson': bodyJson,
        'changeRefs': changeRefs.map((r) => r.toMap()).toList(),
      };
}

/// Complete job handed to the native OS background pusher (iOS URLSession / Android WorkManager).
class BackgroundPushJob {
  final String? userId;
  final String clientId;
  final String? refreshUrl;
  final String accessToken;
  final String? refreshToken;
  final List<BackgroundPushBatch> batches;

  const BackgroundPushJob({
    this.userId,
    required this.clientId,
    this.refreshUrl,
    required this.accessToken,
    this.refreshToken,
    required this.batches,
  });

  Map<String, dynamic> toMap() => {
        if (userId != null) 'userId': userId,
        'clientId': clientId,
        if (refreshUrl != null) 'refreshUrl': refreshUrl,
        'accessToken': accessToken,
        if (refreshToken != null) 'refreshToken': refreshToken,
        'batches': batches.map((b) => b.toMap()).toList(),
      };
}

/// Rotated token pair if the native background worker had to refresh an expired JWT.
class BackgroundRotatedTokens {
  final String token;
  final String? refreshToken;

  const BackgroundRotatedTokens({
    required this.token,
    this.refreshToken,
  });

  factory BackgroundRotatedTokens.fromMap(Map<String, dynamic> map) =>
      BackgroundRotatedTokens(
        token: map['token'] as String,
        refreshToken: map['refreshToken'] as String? ?? map['refresh_token'] as String?,
      );
}

/// One settled batch returned by the native background worker.
class BackgroundPushBatchReceipt {
  final String topic;
  final List<ChangeAck> acks;
  final List<BackgroundChangeRef> changeRefs;

  const BackgroundPushBatchReceipt({
    required this.topic,
    required this.acks,
    this.changeRefs = const [],
  });

  factory BackgroundPushBatchReceipt.fromMap(Map<String, dynamic> map) {
    final acksRaw = map['acks'] as List? ?? const [];
    final refsRaw = map['changeRefs'] as List? ?? const [];
    return BackgroundPushBatchReceipt(
      topic: map['topic'] as String? ?? '',
      acks: acksRaw
          .map((a) => ChangeAck.fromMap(Map<String, dynamic>.from(a as Map)))
          .toList(),
      changeRefs: refsRaw
          .map((r) => BackgroundChangeRef.fromMap(Map<String, dynamic>.from(r as Map)))
          .toList(),
    );
  }
}

/// Receipt written by native Swift/Kotlin worker and consumed on next foreground resume.
class BackgroundPushReceipt {
  final String? userId;
  final List<BackgroundPushBatchReceipt> batches;
  final BackgroundRotatedTokens? rotatedTokens;
  final bool authFailed;

  const BackgroundPushReceipt({
    this.userId,
    required this.batches,
    this.rotatedTokens,
    this.authFailed = false,
  });

  factory BackgroundPushReceipt.fromMap(Map<String, dynamic> map) {
    final batchesRaw = map['batches'] as List? ?? const [];
    final rotatedRaw = map['rotatedTokens'];
    return BackgroundPushReceipt(
      userId: map['userId'] as String?,
      batches: batchesRaw
          .map((b) => BackgroundPushBatchReceipt.fromMap(Map<String, dynamic>.from(b as Map)))
          .toList(),
      rotatedTokens: rotatedRaw is Map
          ? BackgroundRotatedTokens.fromMap(Map<String, dynamic>.from(rotatedRaw))
          : null,
      authFailed: map['authFailed'] as bool? ?? false,
    );
  }
}

/// Pluggable native OS adapter (`SynclibBackgroundPush.instance` in `synclib_flutter`).
abstract class BackgroundPushAdapter {
  bool get isSupported;

  /// Persist job + tokens securely and schedule OS-managed background upload.
  Future<void> scheduleBackgroundPush(BackgroundPushJob job);

  /// Cancel any scheduled OS job and wipe pending payload + native-stored tokens.
  Future<void> cancelBackgroundPush();

  /// Read and atomically clear any acks/rotated tokens produced while backgrounded.
  Future<BackgroundPushReceipt?> consumeBackgroundAcks();
}

/// Result of a foreground or headless [SyncClient.flushOutboxOverHttp] drain.
class OutboxFlushResult {
  final int pushed;
  final int failed;
  final int remaining;
  final bool authFailed;

  const OutboxFlushResult({
    required this.pushed,
    required this.failed,
    required this.remaining,
    this.authFailed = false,
  });

  @override
  String toString() =>
      'OutboxFlushResult(pushed: $pushed, failed: $failed, remaining: $remaining, authFailed: $authFailed)';
}
