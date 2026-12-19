import 'dart:async';
import 'dart:convert';
import 'dart:math';
import 'package:logging/logging.dart';
import 'package:synclib_flutter/synclib_flutter.dart';
import 'package:synchronized/synchronized.dart';
import 'package:http/http.dart' as http;
import 'package:flutter/foundation.dart' show visibleForTesting;
import 'connection/websocket_manager.dart';
import 'protocol/message.dart';
import 'protocol/codec.dart';
import 'background_push.dart';

/// Default block size for Merkle verification (rows per block).
/// Server provides this value; this is only a fallback.
const int _defaultMerkleBlockSize = 100;

/// Adapter to bridge SynclibDatabase to MerkleDatabase interface.
class _SynclibMerkleDb implements MerkleDatabase {
  final SynclibDatabase _db;
  _SynclibMerkleDb(this._db);

  @override
  Future<List<Map<String, dynamic>>> read(String sql) => _db.read(sql);
}

/// Sync readiness state (legacy - kept for backwards compatibility)
enum SyncReadyState {
  /// Waiting for initial hello reply from server
  waitingForHello,
  /// Applying schema migrations
  applyingMigrations,
  /// Ready to stream snapshots and sync data
  ready,
}

/// Simplified sync state for the new unified sync handshake
enum SyncState {
  /// Not connected to server
  disconnected,
  /// Connecting to server
  connecting,
  /// Sync operation in progress
  syncing,
  /// Connected and ready
  ready,
  /// Error occurred
  error,
}

/// Progress information during sync operation
class SyncProgress {
  /// Current phase of sync
  final String phase; // 'pushing', 'pulling', 'migrating', 'complete'

  /// Current table being synced (if applicable)
  final String? table;

  /// Row count for current batch (if applicable)
  final int? rowCount;

  /// Number of changes pushed (if applicable)
  final int? changesPushed;

  /// Number of changes acked (if applicable)
  final int? changesAcked;

  const SyncProgress({
    required this.phase,
    this.table,
    this.rowCount,
    this.changesPushed,
    this.changesAcked,
  });

  @override
  String toString() => 'SyncProgress(phase: $phase, table: $table, rowCount: $rowCount)';
}

/// Stats for a single table during sync
class SyncTableStats {
  /// Number of rows pulled from server
  final int rowsPulled;

  /// Number of stripped rows refreshed
  final int strippedRefreshed;

  /// Number of changes pushed to server
  final int changesPushed;

  /// Number of push changes that succeeded
  final int changesSucceeded;

  /// Number of push changes that failed
  final int changesFailed;

  const SyncTableStats({
    this.rowsPulled = 0,
    this.strippedRefreshed = 0,
    this.changesPushed = 0,
    this.changesSucceeded = 0,
    this.changesFailed = 0,
  });

  factory SyncTableStats.fromMap(Map<String, dynamic> map) => SyncTableStats(
    rowsPulled: map['rows'] as int? ?? 0,
    strippedRefreshed: map['stripped'] as int? ?? 0,
    changesPushed: map['total'] as int? ?? 0,
    changesSucceeded: map['success'] as int? ?? 0,
    changesFailed: map['failed'] as int? ?? 0,
  );

  @override
  String toString() => 'SyncTableStats(pulled: $rowsPulled, stripped: $strippedRefreshed, pushed: $changesPushed)';
}

/// Event emitted when a unified sync operation completes
class SyncCompleteEvent {
  /// Stream ID for this sync operation
  final String? streamId;

  /// Final schema version after sync
  final int schemaVersion;

  /// Final per-table seqnums after sync
  final Map<String, int> tableSeqnums;

  /// Whether schema was upgraded during this sync
  final bool schemaUpgraded;

  /// Schema version before upgrade (if upgraded)
  final int? schemaVersionBefore;

  /// Number of schema migrations applied (if upgraded)
  final int migrationsApplied;

  /// Total rows pulled from all tables
  final int totalRowsPulled;

  /// Total changes pushed to server
  final int totalChangesPushed;

  /// Total push changes that succeeded
  final int totalChangesSucceeded;

  /// Total push changes that failed
  final int totalChangesFailed;

  /// Per-table pull stats (rows pulled, stripped refreshed)
  final Map<String, SyncTableStats> pullStats;

  /// Per-table push stats (changes pushed, succeeded, failed)
  final Map<String, SyncTableStats> pushStats;

  /// Tables that had data pulled (non-empty pull)
  List<String> get tablesWithPulledData =>
      pullStats.entries.where((e) => e.value.rowsPulled > 0).map((e) => e.key).toList();

  /// Tables that had changes pushed
  List<String> get tablesWithPushedChanges =>
      pushStats.entries.where((e) => e.value.changesPushed > 0).map((e) => e.key).toList();

  const SyncCompleteEvent({
    this.streamId,
    required this.schemaVersion,
    required this.tableSeqnums,
    this.schemaUpgraded = false,
    this.schemaVersionBefore,
    this.migrationsApplied = 0,
    this.totalRowsPulled = 0,
    this.totalChangesPushed = 0,
    this.totalChangesSucceeded = 0,
    this.totalChangesFailed = 0,
    this.pullStats = const {},
    this.pushStats = const {},
  });

  @override
  String toString() {
    final parts = <String>['SyncCompleteEvent('];
    if (streamId != null) parts.add('stream: $streamId, ');
    parts.add('schema: v$schemaVersion');
    if (schemaUpgraded) parts.add(' (upgraded from v$schemaVersionBefore, $migrationsApplied migrations)');
    if (totalChangesPushed > 0) parts.add(', pushed: $totalChangesSucceeded/$totalChangesPushed');
    if (totalRowsPulled > 0) parts.add(', pulled: $totalRowsPulled rows');
    parts.add(', tables: ${tableSeqnums.keys.toList()})');
    return parts.join();
  }
}

/// Callback for conflict resolution
/// Returns the resolved change, or null to skip
typedef ConflictResolver = Future<ChangeMessage?> Function(
  ChangeMessage local,
  ChangeMessage remote,
);

/// Event emitted when a snapshot stream completes
class SnapshotCompleteEvent {
  final String streamId;
  final String channelId;

  const SnapshotCompleteEvent({
    required this.streamId,
    required this.channelId,
  });
}

/// Event emitted when a snapshot batch is received and processed
class SnapshotBatchEvent {
  final String streamId;
  final String table;
  final int rowCount;

  const SnapshotBatchEvent({
    required this.streamId,
    required this.table,
    required this.rowCount,
  });
}

/// Event emitted when starting to request a snapshot for tables
class SnapshotRequestEvent {
  final List<String> tables;
  final bool incremental;

  const SnapshotRequestEvent({
    required this.tables,
    required this.incremental,
  });
}

/// Info about a single stale table
class StaleTableInfo {
  final String table;
  final int behindBy;
  final int serverSeqnum;

  const StaleTableInfo({
    required this.table,
    required this.behindBy,
    required this.serverSeqnum,
  });

  factory StaleTableInfo.fromMap(Map<String, dynamic> map) {
    return StaleTableInfo(
      table: map['table'] as String,
      behindBy: map['behind_by'] as int,
      serverSeqnum: map['server_seqnum'] as int,
    );
  }
}

/// State of auto-sync operation
enum AutoSyncState {
  /// No stale tables detected or auto-sync not configured
  idle,
  /// Stale tables detected, sync in progress
  syncing,
  /// Auto-sync completed successfully
  completed,
  /// Auto-sync failed
  failed,
}

/// Event emitted when auto-sync state changes
/// Contains both the discovery (what's stale) and progress (syncing/completed)
class AutoSyncEvent {
  final AutoSyncState state;
  final List<StaleTableInfo> staleTables;
  final String? channelTopic;
  final String? error;

  const AutoSyncEvent({
    required this.state,
    this.staleTables = const [],
    this.channelTopic,
    this.error,
  });

  /// Convenience getter for just the table names
  List<String> get tableNames => staleTables.map((t) => t.table).toList();
}

/// Event emitted when Merkle verification completes
/// Fires after background verification, especially useful when repairs occurred
class MerkleVerificationEvent {
  /// Tables that were repaired (empty if all matched)
  final List<String> repairedTables;

  /// Whether any repairs were made
  bool get hadMismatches => repairedTables.isNotEmpty;

  /// True when verification could not finish (a table could not be hashed,
  /// the server request failed, or a repair failed). No result is implied
  /// about the tables, and the next sync retries.
  final bool incomplete;

  const MerkleVerificationEvent({
    required this.repairedTables,
    this.incomplete = false,
  });
}

/// Direction of repair when data differs between client and server.
/// Applies to both seqnum-based sync and merkle tree verification.
enum RepairDirection {
  /// Server is authoritative. Client overwrites local data with server data.
  /// Use for: tribe/shared tables, read-only content.
  pull,

  /// Client is authoritative. Client sends its rows to server.
  /// Use for: user-owned tables (journal entries, measurements, etc.)
  push,

  /// Last-write-wins. Compare last_modified_ms per row;
  /// newer version overwrites in either direction.
  /// Use for: tables where both client and server can modify rows.
  lww,
}

/// Role of a channel in sync topology.
enum ChannelRole {
  /// Client pushes its own data on this channel (e.g., user channel).
  push,

  /// Client pulls shared data from this channel (e.g., tribe channel).
  pull,

  /// Channel supports both push and pull.
  bidirectional,
}

/// A table associated with a sync channel.
///
/// [direction] overrides the channel's default repair direction (derived from
/// [ChannelRole]) for this specific table. If null, the channel default is used.
class SyncTable {
  final String name;

  /// Per-table repair direction override. When null, defaults to the channel
  /// role's implied direction (push channel → push, pull channel → pull,
  /// bidirectional → lww).
  final RepairDirection? direction;

  /// Columns to include in merkle hash computation (besides id which is always
  /// included). When set, only these columns are hashed — skipping jsonb, array,
  /// and other problematic column types entirely. The precomputed row_hash fast
  /// path is bypassed since it includes all columns.
  ///
  /// When null, all columns are hashed (minus skipColumns/jsonbColumns).
  ///
  /// Example: `hashColumns: ['last_modified_ms']` — since last_modified_ms is
  /// updated by a trigger on every write, this is sufficient to detect changes.
  final List<String>? hashColumns;

  const SyncTable(this.name, {this.direction, this.hashColumns});
  const SyncTable.pull(this.name, {this.hashColumns}) : direction = RepairDirection.pull;
  const SyncTable.push(this.name, {this.hashColumns}) : direction = RepairDirection.push;
  const SyncTable.lww(this.name, {this.hashColumns}) : direction = RepairDirection.lww;
}

/// A sync channel: its topic, role, associated tables, and join params.
///
/// Used for both seqnum-based sync (which tables to push/pull) and merkle
/// tree verification (which tables to verify and how to repair).
///
/// Example:
/// ```dart
/// SyncChannel(
///   topic: 'sync:tribe:$tribeId',
///   role: ChannelRole.pull,
///   tables: [
///     SyncTable('exercises'),  // inherits pull from channel role
///     SyncTable('workouts'),
///   ],
/// )
/// ```
class SyncChannel {
  /// The Phoenix channel topic (e.g., "sync:tribe:trainer123", "sync:user:user456")
  final String topic;

  /// Role of this channel in the sync topology.
  final ChannelRole role;

  /// Tables on this channel. Used for both seqnum sync and merkle verification.
  /// Each table's repair direction defaults to the channel role if not overridden.
  final List<SyncTable> tables;

  /// Optional params to send when joining this channel.
  final Map<String, String>? params;

  /// The row-partition scope ids this channel wants synced right now, or null
  /// for unscoped whole-table sync. When set, `syncUnified` fans out one pull
  /// per active scope id (unit = scope, spanning this channel's tables), sending
  /// `scope`/`scope_id` on the wire so the server filters. The application drives
  /// this from its own state (a spatial app's visibility set); the library never
  /// computes membership. An empty list means "scoped, but nothing in view" (no
  /// pulls), distinct from null ("unscoped"). This is the live-path replacement
  /// for the deprecated `streamSnapshot(scope:, scopeId:)` route.
  final List<String>? activeScopes;

  /// The scope KIND sent alongside each scope id (e.g. "zone_voxels"), so the
  /// server's scope filter can dispatch. Optional: a use case whose predicate
  /// keys on the id alone can omit it.
  final String? scopeKind;

  const SyncChannel({
    required this.topic,
    required this.role,
    this.tables = const [],
    this.params,
    this.activeScopes,
    this.scopeKind,
  });

  /// Default repair direction implied by this channel's role.
  RepairDirection get defaultDirection {
    switch (role) {
      case ChannelRole.push:
        return RepairDirection.push;
      case ChannelRole.pull:
        return RepairDirection.pull;
      case ChannelRole.bidirectional:
        return RepairDirection.lww;
    }
  }

  /// Get the effective repair direction for a table, using the table's
  /// override if set, otherwise the channel's default.
  RepairDirection directionFor(SyncTable table) =>
      table.direction ?? defaultDirection;

  /// Get table names for a specific repair direction (accounting for defaults).
  List<String> tablesForDirection(RepairDirection d) =>
      tables.where((t) => directionFor(t) == d).map((t) => t.name).toList();

  /// Get all table names in this channel.
  List<String> get allTableNames => tables.map((t) => t.name).toList();
}

/// Tracks the sync state of an individual channel
class ChannelSyncState {
  final String topic;
  bool joined;
  bool autoSyncInProgress;
  bool autoSyncComplete;
  Completer<void>? completer;
  List<StaleTableInfo> staleTables;

  ChannelSyncState({
    required this.topic,
    this.joined = false,
    this.autoSyncInProgress = false,
    this.autoSyncComplete = false,
    this.completer,
    this.staleTables = const [],
  });

  /// Whether this channel needs auto-sync (has stale tables)
  bool get needsAutoSync => staleTables.isNotEmpty;

  /// Whether this channel is fully ready (joined and sync complete if needed)
  bool get isReady => joined && (!needsAutoSync || autoSyncComplete);
}

/// Configuration for sync client
class SyncClientConfig {
  /// Path to local SQLite database
  final String dbPath;

  /// WebSocket server URL
  final String serverUrl;

  /// Unique client identifier
  final String clientId;

  /// Channels to connect to and sync on.
  /// Each channel defines its topic, role, tables, and optional join params.
  final List<SyncChannel> channels;

  /// Codec for message encoding
  final SyncCodecType codec;

  /// Batch size for pushing changes
  final int pushBatchSize;

  /// Conflict resolution strategy
  final ConflictResolver? onConflict;

  /// Optional metadata to send in hello message
  final Map<String, dynamic>? metadata;

  /// Whether to automatically push changes immediately when writes occur.
  /// If true, subscribes to database localChanges stream and pushes on each write.
  /// Uses debouncing to batch rapid writes (default 100ms debounce).
  /// Defaults to false for backward compatibility.
  final bool syncOnWrite;

  /// Debounce duration for syncOnWrite. Batches rapid writes together.
  /// Only used when syncOnWrite is true.
  /// Defaults to 100ms.
  final Duration syncOnWriteDebounce;

  /// Optional pre-opened database instance.
  /// If provided, SyncClient will use this instead of opening a new connection.
  /// This is useful when you want to share a database connection with other
  /// parts of your app (e.g., a UI layer that also reads from the database).
  final SynclibDatabase? database;

  /// Whether to automatically sync stale tables on connect.
  /// If false, auto-sync can be triggered manually via [SyncClient.runAutoSync()].
  /// Defaults to true.
  final bool autoSyncOnConnect;

  /// Interval for periodic background sync.
  /// When set, a timer calls syncUnified() at this interval.
  /// When null, sync is purely reactive (syncOnWrite + manual calls).
  /// Defaults to null (disabled).
  final Duration? periodicSyncInterval;

  /// Interval for periodic Merkle integrity verification.
  /// When set, the client will periodically verify data integrity
  /// for the specified tables using Merkle tree comparison.
  /// Defaults to null (disabled).
  final Duration? merkleVerifyInterval;

  /// Columns to skip in Merkle hash computation (excluded from SELECT and hash).
  /// Always includes 'row_hash'. Add array columns here that the server skips
  /// via is_array_field? (e.g. triballeaders, subscribedto, participants).
  final List<String> merkleSkipColumns;

  /// Optional native background push adapter (e.g. `SynclibBackgroundPush.instance`
  /// from `synclib_flutter`). Enables zero-VM iOS (`URLSession.background` +
  /// `BGProcessingTask`) and Android (`WorkManager`) outbox flushing.
  final BackgroundPushAdapter? backgroundPush;

  /// Active signed-in user id, used to isolate background push receipts per user.
  final String? userId;

  /// Optional `/api/auth/refresh-token` URL used by the native worker on 401.
  final String? refreshTokenUrl;

  /// Optional provider returning the stored refresh token for native background jobs.
  final Future<String?> Function()? getRefreshToken;

  /// Invoked when a native background push rotated the JWT / refresh token pair.
  final Future<void> Function(BackgroundRotatedTokens tokens)? onTokensRotated;

  const SyncClientConfig({
    required this.dbPath,
    required this.serverUrl,
    required this.clientId,
    required this.channels,
    this.codec = SyncCodecType.json,
    this.pushBatchSize = 100,
    this.onConflict,
    this.metadata,
    this.syncOnWrite = false,
    this.syncOnWriteDebounce = const Duration(milliseconds: 100),
    this.database,
    this.autoSyncOnConnect = true,
    this.periodicSyncInterval,
    this.merkleVerifyInterval,
    this.merkleSkipColumns = const ['row_hash'],
    this.backgroundPush,
    this.userId,
    this.refreshTokenUrl,
    this.getRefreshToken,
    this.onTokensRotated,
  });
}

/// Main sync client orchestrating bidirectional sync
/// Result of one HTTP pull page ([SyncClient.fetchPage]).
class PullPage {
  final String table;

  /// Rows applied locally (received minus per-row skips).
  final int applied;

  /// Rows returned by the server for this page.
  final int received;

  /// Cursor for the next page: the max seqnum in this page, or the request's
  /// `since` when the page was empty.
  final int nextSeqnum;

  /// True when the page filled to `limit`, so another page may exist. The
  /// caller loops with `since: nextSeqnum` until this is false.
  final bool hasMore;

  const PullPage({
    required this.table,
    required this.applied,
    required this.received,
    required this.nextSeqnum,
    required this.hasMore,
  });
}

/// Thrown when an HTTP sync request returns a non-200 status.
class HttpSyncException implements Exception {
  final String message;
  final int statusCode;
  HttpSyncException(this.message, this.statusCode);
  @override
  String toString() => 'HttpSyncException($statusCode): $message';
}

/// Persistent, unit-keyed pull cursors for SCOPED sync (SYNCLIB-SCOPES.md, A1).
///
/// Unscoped whole-table sync keeps deriving its cursor from the table's local
/// `MAX(seqnum)` (unchanged). That model cannot represent a scope, because a
/// scope's rows are interleaved in seqnum with other scopes': pull scope A
/// (rows at seqnum 10,11), then scope B (row at seqnum 5), and the table MAX is
/// 11, so the next scope-B pull would ask `WHERE seqnum > 11` and silently miss
/// its own row. So a scope needs its OWN cursor, keyed by the scope id and
/// spanning the channel's tables, committed only when the scope's sync
/// completes. This store holds exactly those, in a `_synclib_cursors(unit,
/// seqnum)` table. `unit` is the scope id.
class _ScopeCursorStore {
  final SynclibDatabase _db;
  bool _ensured = false;

  _ScopeCursorStore(this._db);

  Future<void> _ensure() async {
    if (_ensured) return;
    await _db.exec(
      'CREATE TABLE IF NOT EXISTS _synclib_cursors (unit TEXT PRIMARY KEY, seqnum INTEGER)',
    );
    _ensured = true;
  }

  static String _esc(String s) => s.replaceAll("'", "''");

  /// Current cursor for a scope unit, or null if it has never been stored.
  Future<int?> getOrNull(String unit) async {
    await _ensure();
    final rows =
        await _db.read("SELECT seqnum FROM _synclib_cursors WHERE unit = '${_esc(unit)}'");
    if (rows.isEmpty) return null;
    final v = rows.first['seqnum'];
    if (v == null) return null;
    return v is int ? v : int.parse(v.toString());
  }

  /// Current cursor for a scope unit, or 0 if it has never completed a sync.
  Future<int> get(String unit) async => (await getOrNull(unit)) ?? 0;

  /// Clear a single cursor unit (e.g. when evicting a scope's local rows).
  Future<void> remove(String unit) async {
    await _ensure();
    await _db.exec("DELETE FROM _synclib_cursors WHERE unit = '${_esc(unit)}'");
  }

  /// Clear stored unscoped cursors for the given tables so the next sync
  /// re-pulls them from seqnum 0 (e.g. after subscription/entitlement changes).
  Future<void> clearForTables(List<String> tables) async {
    await _ensure();
    for (final table in tables) {
      await _db.exec(
        "DELETE FROM _synclib_cursors WHERE unit LIKE 'table:%:${_esc(table)}'",
      );
    }
  }

  /// Advance a scope unit's cursor. Monotonic: never moves backward, so an
  /// out-of-order or empty completion cannot rewind a scope.
  Future<void> commit(String unit, int seqnum) async {
    await _ensure();
    final current = await get(unit);
    if (seqnum <= current) return;
    await _db.exec(
      "INSERT INTO _synclib_cursors (unit, seqnum) VALUES ('${_esc(unit)}', $seqnum) "
      "ON CONFLICT(unit) DO UPDATE SET seqnum = $seqnum",
    );
  }
}

class SyncClient {
  final SyncClientConfig config;
  final Logger _logger = Logger('SyncClient');

  late final WebSocketManager _ws;
  SynclibDatabase? _db;
  MerkleComputer? _merkle;
  /// Merkle block size from server (received in hello response)
  int? _serverMerkleBlockSize;
  /// Hash columns from server, applied to all tables (received in join response)
  List<String>? _serverHashColumns;
  StreamSubscription? _messageSubscription;
  StreamSubscription? _stateSubscription;

  /// Message processing lock — ensures messages are handled one at a time.
  Future<void> _messageLock = Future.value();

  bool _isInitialized = false;
  bool _hasConnectedOnce = false;
  /// Cache of local SQLite column metadata per table:
  /// `table -> { lowercaseColumnName: UPPERCASE_DECLARED_TYPE }`.
  /// Populated via `PRAGMA table_info` and cleared whenever migrations run.
  final Map<String, Map<String, String>> _tableColumnTypesCache = {};

  /// True while a call to [connect] is in progress. Used by
  /// [_handleStateChange] to skip its auto-rejoin of channels when an
  /// explicit caller is already going to call [_joinChannels] itself.
  ///
  /// Without this guard, every reconnect after the first one races two
  /// `_joinChannels()` invocations against each other: one from [connect]'s
  /// `await _joinChannels()` and one from `_handleStateChange`'s fire-and-
  /// forget call. Both push `phx_join` for the same topic; Phoenix replies
  /// to both, but the `phoenix_socket` client only delivers the reply to a
  /// single push completer — the other `await` hangs until the push
  /// timeout fires and throws `ChannelTimeoutException`. Symptom in the
  /// server log: two `JOINED <topic> in ~50ms` events ~50ms apart on the
  /// same device_id; on the client: 30s wait, then ChannelTimeoutException
  /// even though the channel is functionally joined and receiving pushes.
  bool _explicitConnectInProgress = false;
  Completer<void>? _connectDoneCompleter;
  Future<void>? _joinChannelsFuture;
  final Map<String, Future<void>> _inFlightChannelJoins = {};

  int _lastSyncedSeqnum = 0;

  /// Per-install identifier minted on first DB open and persisted in
  /// `_synclib_metadata`. Stable for the life of the SQLite file. Sent on
  /// every join/push so the server can track per-device ack state and
  /// reliably trim the local outbound queue on reconnect.
  String? _deviceId;
  String? get deviceId => _deviceId;

  /// Most recent auth token from [connect]/[updateToken]. The HTTP fallback
  /// ([fetchPage]) authenticates with it, since it runs without the socket.
  String? _currentToken;

  /// HTTP client for the fallback surface. Injectable so the wire logic can be
  /// unit-tested with a mock, defaults to a real client.
  final http.Client _http;
  final Set<int> _pendingAcks = {};
  final Set<String> _syncedScopes = {};

  /// Get all sync table names from all channels.
  List<String> get _allSyncTables =>
      config.channels.expand((c) => c.allTableNames).toSet().toList();

  /// Get channels by role.
  Iterable<SyncChannel> get _pushChannels =>
      config.channels.where((c) => c.role == ChannelRole.push || c.role == ChannelRole.bidirectional);

  Iterable<SyncChannel> get _pullChannels =>
      config.channels.where((c) => c.role == ChannelRole.pull || c.role == ChannelRole.bidirectional);
  /// Track pending changes by local seqnum so we can update server seqnum on ack.
  /// Key is local seqnum from _synclib_changes, value is (table, rowId).
  final Map<int, ({String table, String rowId})> _pendingChangeInfo = {};

  // Stream controller for remote change notifications
  final StreamController<ChangeMessage> _remoteChangeController = StreamController<ChangeMessage>.broadcast();

  // Stream controller for snapshot complete events
  final StreamController<SnapshotCompleteEvent> _snapshotCompleteController = StreamController<SnapshotCompleteEvent>.broadcast();

  // Stream controller for snapshot batch events (per-table progress)
  final StreamController<SnapshotBatchEvent> _snapshotBatchController = StreamController<SnapshotBatchEvent>.broadcast();

  // Stream controller for snapshot request events (when tables are requested)
  final StreamController<SnapshotRequestEvent> _snapshotRequestController = StreamController<SnapshotRequestEvent>.broadcast();

  // Stream controller for job update events
  final StreamController<JobUpdateMessage> _jobUpdateController = StreamController<JobUpdateMessage>.broadcast();

  // Stream controller for livestream events
  final StreamController<LivestreamMessage> _livestreamController = StreamController<LivestreamMessage>.broadcast();

  // Stream controller for conversation events
  final StreamController<ConversationMessage> _conversationController = StreamController<ConversationMessage>.broadcast();

  // Stream controller for presence events (video/livestream viewers)
  final StreamController<PresenceMessage> _presenceController = StreamController<PresenceMessage>.broadcast();

  // Stream controller for feed status events (new videos, online count)
  final StreamController<FeedStatusMessage> _feedStatusController = StreamController<FeedStatusMessage>.broadcast();

  // Stream controller for interaction events (likes, comments, comment likes)
  final StreamController<InteractionMessage> _interactionController = StreamController<InteractionMessage>.broadcast();

  // Stream controller for direct stream events (participant changes, segment availability)
  final StreamController<DirectStreamMessage> _directStreamController = StreamController<DirectStreamMessage>.broadcast();

  // Stream controller for sync ready state changes
  final StreamController<SyncReadyState> _syncReadyStateController = StreamController<SyncReadyState>.broadcast();

  // Stream controller for auto-sync events (stale tables detection + sync progress)
  final StreamController<AutoSyncEvent> _autoSyncController = StreamController<AutoSyncEvent>.broadcast();

  // Stream controller for Merkle verification events (repairs after background verification)
  final StreamController<MerkleVerificationEvent> _merkleVerificationController = StreamController<MerkleVerificationEvent>.broadcast();

  // Stream controller for new simplified sync state
  final StreamController<SyncState> _syncStateController = StreamController<SyncState>.broadcast();

  // Stream controller for sync progress events
  final StreamController<SyncProgress> _syncProgressController = StreamController<SyncProgress>.broadcast();

  // Stream controller for unified sync completion events
  final StreamController<SyncCompleteEvent> _syncCompleteController = StreamController<SyncCompleteEvent>.broadcast();

  // Current sync state
  SyncState _syncState = SyncState.disconnected;

  // Whether a sync operation is currently in progress
  bool _isSyncing = false;

  // Track per-channel sync state
  final Map<String, ChannelSyncState> _channelStates = {};

  // Persistent per-scope cursors for scoped sync (A1). Lazily created once the
  // local database is open. Null until then / for a purely unscoped client that
  // never issues a scoped pull.
  _ScopeCursorStore? _scopeCursors;

  // Runtime overrides for SyncChannel.activeScopes keyed by channel topic,
  // updated via `updateActiveScopes(topic, scopeIds)`.
  final Map<String, List<String>> _activeScopesOverrides = {};

  List<String>? _activeScopesFor(SyncChannel channel) =>
      _activeScopesOverrides[channel.topic] ?? channel.activeScopes;

  /// Change which scopes a channel is actively syncing at runtime and pull
  /// any newly-added scopes. Pass the full desired set for [topic] on each
  /// call (declarative, not a delta). Already-synced scopes are cheap because
  /// their durable cursor is already at the scope's high-water mark.
  Future<void> updateActiveScopes(String topic, List<String> scopeIds) async {
    _activeScopesOverrides[topic] = List<String>.unmodifiable(scopeIds);
    if (_ws.isConnected) {
      await syncUnified();
    }
  }

  /// Reset a scope's durable pull cursor so it re-pulls from seqnum 0 next
  /// time it becomes active (call after deleting that scope's local rows).
  Future<void> resetScopeCursor(String scopeId) async {
    await _scopeCursors?.remove(scopeId);
  }

  // Maps a scoped pull's stream_id to its scope unit, so `_handleSyncComplete`
  // knows which scope cursor to advance (and only advances at completion).
  final Map<String, String> _streamScopes = {};

  /// Unscoped pull streams in flight: stream id -> channel topic. Their
  /// per-table cursors are committed from the server's sync_complete.
  final Map<String, String> _streamTopics = {};

  /// Cursor key for one table on an unscoped channel. Unscoped channels used
  /// the local table's MAX(seqnum), which the client's own acked writes raise
  /// to their new server seqnum: the cursor could then jump past another
  /// device's row that took a lower seqnum and was not pulled yet, and that
  /// row was never pulled. (Tombstones, deleted locally, were also re-pulled
  /// on every sync.) Now, like scopes and the JS client, the cursor is the
  /// server's reported high-water mark, stored in _synclib_cursors.
  static String _tableCursorUnit(String topic, String table) => 'table:$topic:$table';

  // Store join responses for deferred auto-sync
  Map<String, Map<String, dynamic>> _pendingJoinResponses = {};

  // Lock to ensure only one batch operation happens at a time
  final Lock _batchLock = Lock();
  final List<SnapshotBatchMessage> _batchQueue = [];

  // Unified sync: track active sync operations by stream_id
  final Map<String, Completer<void>> _activeSyncCompleters = {};
  // Per-stream inactivity timers so healthy large pulls don't hit a fixed wall-clock limit
  final Map<String, Timer> _activeSyncInactivityTimers = {};
  final Map<String, List<Change>> _activeSyncPendingChanges = {};

  // syncOnWrite: subscription to local changes and debounce timer
  StreamSubscription? _localChangeSubscription;
  Timer? _syncOnWriteDebounceTimer;

  // A sync asked for while another was running. It used to be dropped
  // ("Already syncing"), so a write made during a sync waited for the next
  // unrelated sync. Now the running sync starts one more when it finishes.
  Future<void> Function()? _rerunAfterSync;

  // Periodic background sync timer
  Timer? _periodicSyncTimer;

  SyncReadyState _readyState = SyncReadyState.waitingForHello;

  // Hello handshake gate — completed when server reply to hello is fully processed
  Completer<void>? _helloHandshakeCompleter;

  SyncClient(this.config, {http.Client? httpClient})
      : _http = httpClient ?? http.Client() {
    _ws = WebSocketManager(
      url: config.serverUrl,
      codec: SyncCodecFactory.create(config.codec),
    );
  }

  /// Initialize the sync client
  Future<void> initialize() async {
    if (_isInitialized) {
      _logger.warning('Already initialized');
      return;
    }

    _logger.info('Initializing sync client');

    // Use provided database or open a new one
    if (config.database != null) {
      _db = config.database;
      _logger.info('Using provided database instance');
    } else {
      _db = await SynclibDatabase.open(config.dbPath);
      _logger.info('Database opened: ${config.dbPath}');
    }
    _scopeCursors = _ScopeCursorStore(_db!);
    _merkle = MerkleComputer(
      _SynclibMerkleDb(_db!),
      skipColumns: config.merkleSkipColumns,
    );

    // Skip local hash computation — server computes authoritative row_hash
    await _db!.skipLocalHash(true);

    // One-time migration: switch to server-authoritative row_hash.
    // Set all local row_hash to '' (sentinel) so merkle detects mismatch
    // and triggers repair from server.
    await _migrateToServerAuthoritativeRowHash();

    // Mint (or load) the per-install device_id. Must happen after the
    // metadata table is ensured (done by the migration above).
    await _ensureDeviceId();

    // Subscribe to WebSocket messages (serialized via message lock)
    _messageSubscription = _ws.messages.listen(_enqueueMessage);
    _stateSubscription = _ws.stateChanges.listen(_handleStateChange);

    // Subscribe to local changes for syncOnWrite
    if (config.syncOnWrite) {
      _logger.info('syncOnWrite enabled - subscribing to local changes');
      _localChangeSubscription = _db!.localChanges.listen((_) {
        _onLocalChange();
      });
    }

    _isInitialized = true;
  }

  /// Load the per-install `device_id` from `_synclib_metadata`, or mint and
  /// persist one if it doesn't exist yet. UUID v4 generated with
  /// `Random.secure()` — 122 bits of entropy, no external dependency.
  ///
  /// Belt-and-suspenders: also creates `_synclib_metadata` if it doesn't
  /// exist. The standard init path runs `_migrateToServerAuthoritativeRowHash`
  /// first (which also creates the table), but doing it here too keeps this
  /// method safe to call in isolation and matches the TS port's shape.
  Future<void> _ensureDeviceId() async {
    try {
      await _db!.exec('''
        CREATE TABLE IF NOT EXISTS _synclib_metadata (
          key TEXT PRIMARY KEY,
          value TEXT NOT NULL
        )
      ''');

      final results = await _db!.read(
        "SELECT value FROM _synclib_metadata WHERE key = 'device_id'"
      );
      if (results.isNotEmpty) {
        _deviceId = results.first['value'] as String?;
        _logger.info('Loaded device_id: $_deviceId');
        return;
      }

      // Mint a new UUID v4.
      final r = Random.secure();
      final bytes = List<int>.generate(16, (_) => r.nextInt(256));
      bytes[6] = (bytes[6] & 0x0f) | 0x40; // version 4
      bytes[8] = (bytes[8] & 0x3f) | 0x80; // variant RFC 4122
      String hex(int b) => b.toRadixString(16).padLeft(2, '0');
      final uuid =
          '${hex(bytes[0])}${hex(bytes[1])}${hex(bytes[2])}${hex(bytes[3])}-'
          '${hex(bytes[4])}${hex(bytes[5])}-'
          '${hex(bytes[6])}${hex(bytes[7])}-'
          '${hex(bytes[8])}${hex(bytes[9])}-'
          '${hex(bytes[10])}${hex(bytes[11])}${hex(bytes[12])}${hex(bytes[13])}${hex(bytes[14])}${hex(bytes[15])}';

      // Use INSERT OR IGNORE so a concurrent mint (e.g. two parallel
      // initializations) doesn't error — first writer wins.
      await _db!.exec(
        "INSERT OR IGNORE INTO _synclib_metadata (key, value) VALUES ('device_id', '$uuid')"
      );

      // Tentatively adopt the just-minted UUID immediately — guards against
      // the rare case where the INSERT succeeds but the re-read throws
      // (e.g. transient I/O), which would otherwise leave _deviceId null.
      // The re-read below refines it if a concurrent writer beat us to it.
      _deviceId = uuid;

      try {
        final reread = await _db!.read(
          "SELECT value FROM _synclib_metadata WHERE key = 'device_id'"
        );
        if (reread.isNotEmpty && reread.first['value'] is String) {
          _deviceId = reread.first['value'] as String;
        }
      } catch (e) {
        _logger.warning('device_id re-read failed; keeping tentative mint: $e');
      }

      _logger.info('Minted device_id: $_deviceId');
    } catch (e) {
      _logger.warning('Failed to ensure device_id: $e');
    }
  }

  /// One-time migration: switch to server-authoritative row_hash.
  /// Sets the flag so the client knows server sends authoritative hashes.
  Future<void> _migrateToServerAuthoritativeRowHash() async {
    try {
      await _db!.exec('''
        CREATE TABLE IF NOT EXISTS _synclib_metadata (
          key TEXT PRIMARY KEY,
          value TEXT NOT NULL
        )
      ''');

      final results = await _db!.read(
        "SELECT value FROM _synclib_metadata WHERE key = 'server_authoritative_row_hash'"
      );
      if (results.isNotEmpty) return; // Already migrated

      _logger.info('Migrating to server-authoritative row_hash');

      await _db!.exec(
        "INSERT OR REPLACE INTO _synclib_metadata (key, value) VALUES ('server_authoritative_row_hash', '1')"
      );
      _logger.info('Server-authoritative row_hash migration complete');
    } catch (e) {
      _logger.warning('Failed to migrate row_hash: $e');
    }
  }

  /// Called when a local change occurs (for syncOnWrite).
  /// Uses debouncing to batch rapid writes together.
  void _onLocalChange() {
    if (!_ws.isConnected) return;

    // Cancel any existing debounce timer
    _syncOnWriteDebounceTimer?.cancel();

    // Start a new debounce timer
    _syncOnWriteDebounceTimer = Timer(config.syncOnWriteDebounce, () {
      _logger.fine('syncOnWrite: syncing after debounce');
      syncUnified().catchError((e) {
        _logger.warning('syncOnWrite: syncUnified failed: $e');
      });
    });
  }

  /// Start periodic background sync timer if configured.
  void _startPeriodicSync() {
    _stopPeriodicSync();
    final interval = config.periodicSyncInterval;
    if (interval == null) return;
    _logger.info('Starting periodic sync every $interval');
    _periodicSyncTimer = Timer.periodic(interval, (_) {
      syncUnified().catchError((e) {
        _logger.warning('Periodic sync failed: $e');
      });
    });
  }

  /// Stop periodic background sync timer.
  void _stopPeriodicSync() {
    _periodicSyncTimer?.cancel();
    _periodicSyncTimer = null;
  }

  /// Connect to sync server
  ///
  /// [token] - Authentication token (JWT) required by the server
  /// [extra] - Optional extra Phoenix socket connect params. Used by
  ///   app_builder scaffolds to send `slug` and `env` so the server can
  ///   route to the right per-app Postgres schema ({slug}_dev or {slug}_prod).
  ///
  /// Optionally provide additional channels to subscribe to:
  // should connect to what is passed in to config for possible channels
  Future<void> connect({
    required String token,
    Map<String, String>? extra,
    bool joinWorld = false,
    List<String>? zones,
    List<String>? guilds,
    List<String>? parties,
  }) async {
    if (!_isInitialized) {
      throw StateError('Not initialized. Call initialize() first.');
    }

    _currentToken = token;
    // Remember connect params for the HTTP fallback, which runs without the
    // socket (so `env` still selects the right per-app schema).
    _connectExtra = extra;

    // Reconcile any background push acks written while the app was suspended/killed
    // before we connect and push, so already-delivered rows aren't re-pushed.
    if (config.backgroundPush?.isSupported == true) {
      try {
        await reconcileBackgroundPush();
      } catch (e) {
        _logger.warning('reconcileBackgroundPush on connect failed: $e');
      }
    }

    // Tell [_handleStateChange] to skip its auto-rejoin while we're in
    // here — we'll call [_joinChannels] explicitly below. See the field
    // docstring for the race this prevents.
    _explicitConnectInProgress = true;
    final connectCompleter = Completer<void>();
    _connectDoneCompleter = connectCompleter;
    try {
      // Only disconnect if actually connected or connecting
      // This prevents phoenix_socket's "_joinedOnce" assertion error on reconnect
      // but avoids disrupting operations if we're already disconnected
      if (_ws.isConnected || _ws.state == ConnectionState.connecting) {
        _logger.info('Already connected/connecting (state: ${_ws.state}), disconnecting first...');
        await disconnect();
      }

      final params = <String, String>{
        'token': token,
        'client_id': config.clientId,
      };
      if (extra != null) params.addAll(extra);

      await _ws.connect(params: params);
      await _joinChannels();
    } finally {
      _explicitConnectInProgress = false;
      if (!connectCompleter.isCompleted) {
        connectCompleter.complete();
      }
      if (identical(_connectDoneCompleter, connectCompleter)) {
        _connectDoneCompleter = null;
      }
    }
  }

  /// Update the auth token used by the HTTP fallback ([fetchPage]) without
  /// reconnecting the socket. Call this after a JWT refresh so degraded-mode
  /// requests use the fresh token.
  void updateToken(String token) {
    _currentToken = token;
  }

  /// Fetch one seqnum-ordered page of [table] over HTTP (the WebSocket
  /// fallback), apply it locally, and report the cursor.
  ///
  /// Shares the row-apply path with the socket ([applyServerRows]), so cached
  /// rows and `deleted_at` tombstones land identically. The caller loops with
  /// `since: page.nextSeqnum` until `page.hasMore` is false.
  ///
  /// [scope] is `'user'` or `'tribe'`; the server derives the scope id from the
  /// token's claims, never from the request. [token] overrides the stored token
  /// (from [connect]/[updateToken]).
  ///
  /// Throws [HttpSyncException] on a non-200 response and [StateError] when no
  /// token is available.
  Future<PullPage> fetchPage(
    String table, {
    required String topic,
    int since = 0,
    int limit = 500,
    String? token,
    String? env,
    String? scope,
    String? scopeId,
  }) async {
    final page = await fetchPageRaw(
      table,
      topic: topic,
      since: since,
      limit: limit,
      token: token,
      env: env,
      scope: scope,
      scopeId: scopeId,
    );
    final applied = await applyServerRows(table, page.rows);
    return PullPage(
      table: table,
      applied: applied,
      received: page.rows.length,
      nextSeqnum: page.nextSeqnum,
      hasMore: page.hasMore,
    );
  }

  /// Remembered connect params (`slug`, `env`) so the HTTP fallback sends `env`.
  Map<String, String>? _connectExtra;

  /// Query params every member-sync request carries: the channel [topic] (the
  /// same one joined on the socket — the server rebuilds scope from it) and,
  /// when known, `env` (dev|prod) so HTTP reads the same per-app schema. When a
  /// row-partition [scopeId] is given, `scope_id` (and the `scope` kind) go on
  /// the query so the HTTP member pull filters the same way the socket does;
  /// omitted for an unscoped pull, so behaviour there is unchanged.
  Map<String, String> _scopeQuery(String topic, [String? env, String? scope, String? scopeId]) {
    final e = env ?? _connectExtra?['env'];
    final q = <String, String>{'topic': topic};
    if (e != null) q['env'] = e;
    if (scopeId != null && scopeId.isNotEmpty) {
      q['scope'] = (scope != null && scope.isNotEmpty) ? scope : 'scope';
      q['scope_id'] = scopeId;
    }
    return q;
  }

  /// Fetch + parse one page over HTTP, WITHOUT applying it to the local DB.
  /// [fetchPage] wraps this with [applyServerRows]. Split out so the wire logic
  /// (URI, headers, response parsing, cursor) is unit-testable without a
  /// database or a live server.
  @visibleForTesting
  Future<({List<Map<String, dynamic>> rows, int nextSeqnum, bool hasMore})> fetchPageRaw(
    String table, {
    required String topic,
    int since = 0,
    int limit = 500,
    String? token,
    String? env,
    String? scope,
    String? scopeId,
  }) async {
    final authToken = token ?? _currentToken;
    if (authToken == null) {
      throw StateError(
        'fetchPage: no auth token (call connect(), updateToken(), or pass token)',
      );
    }

    final uri = memberSyncUri('/$table', {
      ..._scopeQuery(topic, env, scope, scopeId),
      'since': '$since',
      'limit': '$limit',
    });

    final resp = await _http.get(uri, headers: {
      'authorization': 'Bearer $authToken',
      'x-client-id': config.clientId,
      'accept': 'application/json',
    });

    if (resp.statusCode != 200) {
      throw HttpSyncException(
        'fetchPage $table failed: ${resp.statusCode} ${resp.body}',
        resp.statusCode,
      );
    }

    final body = jsonDecode(resp.body) as Map<String, dynamic>;
    final rows = (body['rows'] as List? ?? const [])
        .map((r) => Map<String, dynamic>.from(r as Map))
        .toList();
    final nextSeqnum = (body['next_seqnum'] as num?)?.toInt() ?? since;
    final hasMore = body['has_more'] == true;

    return (rows: rows, nextSeqnum: nextSeqnum, hasMore: hasMore);
  }

  /// Fetch specific rows by id over HTTP and apply them locally as a TARGETED
  /// fetch (seqnum 0, so it can't advance the pull cursor). Returns the number
  /// applied. See [applyServerRows]'s `asTargeted`.
  Future<int> fetchByIds(
    String table,
    List<String> ids, {
    required String topic,
    String? token,
    String? env,
  }) async {
    final rows = await fetchByIdsRaw(table, ids, topic: topic, token: token, env: env);
    return applyServerRows(table, rows, asTargeted: true);
  }

  /// Fetch one row by id over HTTP and apply it locally as a targeted fetch.
  /// Returns the row map, or null if the server has no such row in scope.
  Future<Map<String, dynamic>?> fetchById(
    String table,
    String id, {
    required String topic,
    String? token,
    String? env,
  }) async {
    final row = await fetchByIdRaw(table, id, topic: topic, token: token, env: env);
    if (row != null) {
      await applyServerRows(table, [row], asTargeted: true);
    }
    return row;
  }

  /// Fetch + parse rows by id WITHOUT applying (wire logic, testable).
  @visibleForTesting
  Future<List<Map<String, dynamic>>> fetchByIdsRaw(
    String table,
    List<String> ids, {
    required String topic,
    String? token,
    String? env,
  }) async {
    if (ids.isEmpty) return const [];
    final authToken = token ?? _currentToken;
    if (authToken == null) {
      throw StateError('fetchByIds: no auth token (call connect(), updateToken(), or pass token)');
    }

    final resp = await _http.post(
      memberSyncUri('/$table/by-ids', _scopeQuery(topic, env)),
      headers: {
        'authorization': 'Bearer $authToken',
        'x-client-id': config.clientId,
        'content-type': 'application/json',
        'accept': 'application/json',
      },
      body: jsonEncode({'ids': ids}),
    );

    if (resp.statusCode != 200) {
      throw HttpSyncException(
        'fetchByIds $table failed: ${resp.statusCode} ${resp.body}',
        resp.statusCode,
      );
    }

    final body = jsonDecode(resp.body) as Map<String, dynamic>;
    return (body['rows'] as List? ?? const [])
        .map((r) => Map<String, dynamic>.from(r as Map))
        .toList();
  }

  /// Fetch + parse one row by id WITHOUT applying (wire logic, testable).
  /// Returns null on a 404.
  @visibleForTesting
  Future<Map<String, dynamic>?> fetchByIdRaw(
    String table,
    String id, {
    required String topic,
    String? token,
    String? env,
  }) async {
    final authToken = token ?? _currentToken;
    if (authToken == null) {
      throw StateError('fetchById: no auth token (call connect(), updateToken(), or pass token)');
    }

    final resp = await _http.get(
      memberSyncUri('/$table/$id', _scopeQuery(topic, env)),
      headers: {
        'authorization': 'Bearer $authToken',
        'x-client-id': config.clientId,
        'accept': 'application/json',
      },
    );

    if (resp.statusCode == 404) return null;
    if (resp.statusCode != 200) {
      throw HttpSyncException(
        'fetchById $table/$id failed: ${resp.statusCode} ${resp.body}',
        resp.statusCode,
      );
    }

    final body = jsonDecode(resp.body) as Map<String, dynamic>;
    final row = body['row'];
    return row is Map ? Map<String, dynamic>.from(row) : null;
  }

  /// Build a member-sync HTTP URI from the (WebSocket) [SyncClientConfig.serverUrl],
  /// swapping the scheme to http(s) and rooting at `/api/sync/member`.
  @visibleForTesting
  Uri memberSyncUri(String path, [Map<String, String>? query]) {
    final ws = Uri.parse(config.serverUrl);
    final scheme = (ws.scheme == 'wss' || ws.scheme == 'https') ? 'https' : 'http';
    return Uri(
      scheme: scheme,
      host: ws.host,
      port: ws.hasPort ? ws.port : null,
      path: '/api/sync/member$path',
      queryParameters: query,
    );
  }

  /// Join all configured channels (deduplicated if already in flight)
  Future<void> _joinChannels() {
    final existing = _joinChannelsFuture;
    if (existing != null) {
      _logger.info('_joinChannels already in flight, awaiting existing future');
      return existing;
    }
    final future = _joinChannelsImpl();
    _joinChannelsFuture = future;
    future.whenComplete(() {
      if (identical(_joinChannelsFuture, future)) {
        _joinChannelsFuture = null;
      }
    });
    return future;
  }

  Future<void> _joinChannelsImpl() async {
    // Clear channel states for fresh connection
    _channelStates.clear();

    // Get per-table seqnums if auto-sync is configured
    final syncTables = _allSyncTables;
    Map<String, int>? tableSeqnums;
    if (syncTables.isNotEmpty) {
      tableSeqnums = await _getPerTableSeqnums(syncTables);
      _logger.info('Sending table seqnums on join: $tableSeqnums');
    }

    // First, join ALL channels (don't wait for auto-sync)
    // This prevents timeouts from one channel's sync blocking the next join
    final joinResponses = <String, Map<String, dynamic>>{};

    for (final channel in config.channels) {
      final topic = channel.topic;
      _logger.info('Joining channel: $topic');

      // Create channel state
      _channelStates[topic] = ChannelSyncState(topic: topic);

      final joinParams = {
        'client_id': config.clientId,
        if (_deviceId != null) 'device_id': _deviceId,
        ...?channel.params,
        if (tableSeqnums != null) 'table_seqnums': tableSeqnums,
      };

      final response = await _ws.joinChannel(topic, joinParams);
      _logger.info('Channel join response: $response');

      // Extract server-driven hash_columns from join response
      _extractServerHashColumns(response);

      // Reconcile outbound queue with server's per-device, per-channel
      // high-water mark. Runs on every join (not gated on autoSyncOnConnect)
      // so lost-ack cleanup works even when autosync is disabled.
      await _trimQueueFromJoinResponse(response, topic);

      // Mark channel as joined
      _channelStates[topic]!.joined = true;
      joinResponses[topic] = response;
    }

    _logger.info('All channels joined successfully');
    _hasConnectedOnce = true;

    // Configure synclibc with server-driven hash columns (enables precomputed row_hash)
    await _configureHashColumns();

    await _sendHello();

    // Store join responses for potential later auto-sync
    _pendingJoinResponses = joinResponses;

    // Handle stale tables if auto-sync on connect is enabled
    if (config.autoSyncOnConnect) {
      _logger.info('Auto-sync on connect enabled, processing stale tables...');
      for (final entry in joinResponses.entries) {
        await _handleJoinResponse(entry.value, entry.key);
      }
    } else {
      _logger.info('Auto-sync on connect disabled, marking channels as ready');
      // Mark all channels as ready (no auto-sync needed)
      for (final channelState in _channelStates.values) {
        channelState.autoSyncComplete = true;
      }
    }

    // Start periodic background sync if configured
    _startPeriodicSync();
  }

  /// Reconcile the local outbound queue (`_sync_changes`) with the server's
  /// per-device high-water mark reported on the channel join response. If
  /// the server tells us "I've already applied your local_seqnum up to N for
  /// this device on this channel," DELETE everything at or below N from the
  /// queue whose table belongs to this channel — those writes are
  /// guaranteed-committed even if we never saw the ack (network drop, app
  /// crash, server restart between apply and ack send).
  ///
  /// CRITICAL: scope by table_name. Local seqnums in `_sync_changes` are
  /// AUTOINCREMENT-global across the file (one counter for ALL channels),
  /// while the server's high-water mark is per-(device, channel). An
  /// unscoped `markSynced(N)` would `DELETE WHERE seqnum <= N` and could
  /// sweep up unpushed writes for OTHER channels whose seqnums happen to
  /// fall below N. Filtering by the channel's table set keeps the delete
  /// correct in the multi-channel case.
  ///
  /// Called from every join site (initial join loop, dynamic single-channel
  /// rejoin, `joinChannelByTopic`) so reconciliation isn't gated on
  /// `autoSyncOnConnect`.
  Future<void> _trimQueueFromJoinResponse(
      Map<String, dynamic> response, String channelTopic) async {
    final lastAppliedRaw = response['last_applied_local_seqnum'];
    if (lastAppliedRaw is! int || lastAppliedRaw <= 0) return;

    final matches =
        config.channels.where((c) => c.topic == channelTopic).toList();
    if (matches.isEmpty) {
      _logger.warning(
          'No SyncChannel found for topic $channelTopic; skipping trim');
      return;
    }
    final tables = matches.first.allTableNames;
    if (tables.isEmpty) return;

    try {
      final escapedTables =
          tables.map((t) => "'${t.replaceAll("'", "''")}'").join(',');
      await _db!.exec(
        'DELETE FROM _sync_changes '
        'WHERE seqnum <= $lastAppliedRaw '
        'AND table_name IN ($escapedTables)',
      );
      _logger.info(
          'Reconciled outbound queue on $channelTopic: trimmed seqnum <= $lastAppliedRaw scoped to ${tables.length} table(s)');
    } catch (e) {
      _logger.warning(
          'Failed to trim queue at seqnum $lastAppliedRaw on $channelTopic: $e');
    }
  }

  /// Handle join response from server, including stale tables
  Future<void> _handleJoinResponse(Map<String, dynamic> response, String channelTopic) async {
    final channelState = _channelStates[channelTopic];

    // Skip if no sync tables configured - mark channel as ready
    if (_allSyncTables.isEmpty) {
      if (channelState != null) {
        channelState.autoSyncComplete = true;
      }
      return;
    }

    final staleTablesRaw = response['stale_tables'];
    if (staleTablesRaw == null || staleTablesRaw is! List || staleTablesRaw.isEmpty) {
      // No stale tables - mark channel as ready
      if (channelState != null) {
        channelState.autoSyncComplete = true;
      }
      return;
    }

    final staleTables = staleTablesRaw
        .map((t) => StaleTableInfo.fromMap(Map<String, dynamic>.from(t as Map)))
        .toList();

    _logger.info('Server reports ${staleTables.length} stale table(s): ${staleTables.map((t) => '${t.table}(behind by ${t.behindBy})').join(', ')}');

    // Start auto-sync
    final tableNames = staleTables.map((t) => t.table).toList();
    _startAutoSync(staleTables, channelTopic);

    // Use incremental sync since we already have some data
    await streamSnapshot(
      tableNames,
      incremental: true,
      channelTopic: channelTopic,
      waitForReconnect: false, // We're already connected
    );
  }

  /// Start tracking auto-sync operation for a specific channel
  void _startAutoSync(List<StaleTableInfo> staleTables, String channelTopic) {
    final channelState = _channelStates[channelTopic];
    if (channelState == null) {
      _logger.warning('Cannot start auto-sync: channel $channelTopic not found in state map');
      return;
    }

    channelState.staleTables = staleTables;
    channelState.autoSyncInProgress = true;
    channelState.autoSyncComplete = false;
    channelState.completer = Completer<void>();

    _autoSyncController.add(AutoSyncEvent(
      state: AutoSyncState.syncing,
      staleTables: staleTables,
      channelTopic: channelTopic,
    ));

    _logger.info('Auto-sync started for ${staleTables.length} table(s) on $channelTopic');
  }

  /// Called when snapshot stream completes (from snapshot complete handler)
  void _onSnapshotStreamComplete(String channelId) {
    // Find the channel that matches this channelId
    // channelId format: "sync:tribe:xyz" or "sync:user:abc"
    for (final entry in _channelStates.entries) {
      if (entry.value.autoSyncInProgress && channelId.contains(entry.key)) {
        _completeAutoSync(entry.key);
        return;
      }
    }
  }

  /// Complete the auto-sync operation for a specific channel
  void _completeAutoSync(String channelTopic) {
    final channelState = _channelStates[channelTopic];
    if (channelState == null) {
      _logger.warning('Cannot complete auto-sync: channel $channelTopic not found');
      return;
    }

    final staleTables = channelState.staleTables;
    channelState.autoSyncInProgress = false;
    channelState.autoSyncComplete = true;

    _autoSyncController.add(AutoSyncEvent(
      state: AutoSyncState.completed,
      staleTables: staleTables,
      channelTopic: channelTopic,
    ));

    if (channelState.completer != null && !channelState.completer!.isCompleted) {
      channelState.completer!.complete();
    }

    _logger.info('Auto-sync completed for ${staleTables.length} table(s) on $channelTopic');

    // Check if all channels are now synced, and if so, re-emit ready state
    if (allChannelsSynced && _readyState == SyncReadyState.ready) {
      // Small delay to ensure state is consistent
      Future.delayed(const Duration(milliseconds: 100), () {
        if (allChannelsSynced && _readyState == SyncReadyState.ready) {
          _syncReadyStateController.add(SyncReadyState.ready);
          _logger.info('All channels synced - re-emitting ready state');
        }
      });
    }
  }

  /// Manually trigger auto-sync for stale tables.
  /// Use this when [SyncClientConfig.autoSyncOnConnect] is false
  /// and you want to run auto-sync after other initialization steps.
  ///
  /// Returns immediately if auto-sync is already in progress or
  /// if there are no pending join responses to process.
  Future<void> runAutoSync() async {
    if (!_ws.isConnected) {
      throw StateError('Not connected. Call connect() first.');
    }

    if (_pendingJoinResponses.isEmpty) {
      _logger.info('No pending join responses for auto-sync');
      return;
    }

    // Check if any channel is already syncing
    if (isAutoSyncing) {
      _logger.info('Auto-sync already in progress');
      return;
    }

    _logger.info('Running manual auto-sync for ${_pendingJoinResponses.length} channel(s)');

    // Reset channel sync states before running
    for (final channelState in _channelStates.values) {
      channelState.autoSyncComplete = false;
    }

    // Process stored join responses
    for (final entry in _pendingJoinResponses.entries) {
      await _handleJoinResponse(entry.value, entry.key);
    }

    // Clear pending responses after processing
    _pendingJoinResponses = {};
  }

  /// Join an additional channel after initial connection
  ///
  /// Tables to sync are derived from the channel's configured tables.
  /// If stale tables are found, they are automatically synced and an
  /// [AutoSyncEvent] is emitted on [autoSyncEvents].
  ///
  /// Example:
  /// ```dart
  /// await syncClient.joinChannel(
  ///   SyncChannel(
  ///     topic: 'sync:user:$userId',
  ///     role: ChannelRole.push,
  ///     tables: [SyncTable('videos'), SyncTable('users')],
  ///   ),
  /// );
  /// ```
  Future<void> joinChannel(SyncChannel channel) async {
    if (!_ws.isConnected) {
      throw StateError('Not connected. Call connect() first.');
    }

    final topic = channel.topic;

    // If this channel is already joined, return immediately (idempotent).
    if (_ws.isChannelJoined(topic) && (_channelStates[topic]?.joined ?? false)) {
      _logger.info('Channel $topic is already joined, skipping duplicate join');
      return;
    }

    // If connect() or _joinChannels() is currently joining configured channels
    // (including this one), wait for that to finish instead of racing a second
    // phx_join against it.
    final isConfiguredChannel = config.channels.any((c) => c.topic == topic);
    if (isConfiguredChannel) {
      if (_connectDoneCompleter != null) {
        _logger.info('Channel $topic is part of an in-flight connect(), awaiting completion');
        await _connectDoneCompleter!.future;
        if (_ws.isChannelJoined(topic) && (_channelStates[topic]?.joined ?? false)) {
          return;
        }
        if (!_ws.isConnected) {
          throw StateError('Not connected after awaiting connect().');
        }
      } else if (_joinChannelsFuture != null) {
        _logger.info('Channel $topic is being joined by _joinChannels(), awaiting completion');
        await _joinChannelsFuture;
        if (_ws.isChannelJoined(topic) && (_channelStates[topic]?.joined ?? false)) {
          return;
        }
        if (!_ws.isConnected) {
          throw StateError('Not connected after awaiting _joinChannels().');
        }
      }
    }

    // Deduplicate concurrent joinChannel() calls for the same topic.
    final inFlight = _inFlightChannelJoins[topic];
    if (inFlight != null) {
      _logger.info('joinChannel($topic) already in flight, awaiting existing future');
      return inFlight;
    }

    final future = _joinChannelImpl(channel);
    _inFlightChannelJoins[topic] = future;
    try {
      await future;
    } finally {
      if (identical(_inFlightChannelJoins[topic], future)) {
        _inFlightChannelJoins.remove(topic);
      }
    }
  }

  Future<void> _joinChannelImpl(SyncChannel channel) async {
    final topic = channel.topic;
    _logger.info('Joining additional channel: $topic');

    // Create channel state for this dynamic channel
    _channelStates[topic] = ChannelSyncState(topic: topic);

    // Get per-table seqnums if channel has tables
    final autoSyncTables = channel.allTableNames;
    Map<String, int>? tableSeqnums;
    if (autoSyncTables.isNotEmpty) {
      tableSeqnums = await _getPerTableSeqnums(autoSyncTables);
      _logger.info('Sending table seqnums on join: $tableSeqnums');
    }

    final response = await _ws.joinChannel(topic, {
      'client_id': config.clientId,
      if (_deviceId != null) 'device_id': _deviceId,
      ...?channel.params,
      if (tableSeqnums != null) 'table_seqnums': tableSeqnums,
    });

    // Extract server-driven hash_columns from join response
    _extractServerHashColumns(response);

    // Reconcile outbound queue with server's per-device, per-channel mark.
    await _trimQueueFromJoinResponse(response, topic);

    // Configure synclibc with server-driven hash columns
    await _configureHashColumns();

    // Mark channel as joined
    _channelStates[topic]!.joined = true;
    _logger.info('Successfully joined channel: $topic');

    // Handle stale tables from server response (auto-sync if tables specified)
    await _handleJoinResponseDynamic(response, topic, autoSyncTables.isEmpty ? null : autoSyncTables);
  }

  /// Handle join response for dynamically joined channels
  Future<void> _handleJoinResponseDynamic(
    Map<String, dynamic> response,
    String channelTopic,
    List<String>? autoSyncTables,
  ) async {
    final channelState = _channelStates[channelTopic];

    // Skip if auto-sync not requested - mark channel as ready
    if (autoSyncTables == null || autoSyncTables.isEmpty) {
      if (channelState != null) {
        channelState.autoSyncComplete = true;
      }
      return;
    }

    final staleTablesRaw = response['stale_tables'];
    if (staleTablesRaw == null || staleTablesRaw is! List || staleTablesRaw.isEmpty) {
      // No stale tables - mark channel as ready
      if (channelState != null) {
        channelState.autoSyncComplete = true;
      }
      return;
    }

    final staleTables = staleTablesRaw
        .map((t) => StaleTableInfo.fromMap(Map<String, dynamic>.from(t as Map)))
        .toList();

    _logger.info('Server reports ${staleTables.length} stale table(s): ${staleTables.map((t) => '${t.table}(behind by ${t.behindBy})').join(', ')}');

    // Start auto-sync
    final tableNames = staleTables.map((t) => t.table).toList();
    _startAutoSync(staleTables, channelTopic);

    await streamSnapshot(
      tableNames,
      incremental: true,
      channelTopic: channelTopic,
      waitForReconnect: false,
    );
  }

  /// Check if a channel is currently joined
  ///
  /// Example:
  /// ```dart
  /// if (syncClient.isChannelJoined(
  ///   SyncChannel(topic: 'sync:user:$userId', role: ChannelRole.push),
  /// )) {
  ///   _logger.info('Already joined');
  /// }
  /// ```
  bool isChannelJoined(SyncChannel channel) {
    return _ws.isChannelJoined(channel.topic);
  }

  /// Get all currently joined channel topics
  List<String> get joinedChannels => _ws.joinedChannels;

  /// Leave a channel
  ///
  /// Example:
  /// ```dart
  /// await syncClient.leaveChannel(
  ///   SyncChannel(topic: 'sync:user:anon', role: ChannelRole.push),
  /// );
  /// ```
  Future<void> leaveChannel(SyncChannel channel) async {
    _logger.info('Leaving channel: ${channel.topic}');
    await _ws.leaveChannel(channel.topic);
    _logger.info('Left channel: ${channel.topic}');
  }

  /// Leave a channel by its topic ID (e.g., "sync:user:123")
  ///
  /// Example:
  /// ```dart
  /// await syncClient.leaveChannelById('sync:user:123');
  /// ```
  Future<void> leaveChannelById(String channelId) async {
    _logger.info('Leaving channel: $channelId');
    await _ws.leaveChannel(channelId);
    _logger.info('Left channel: $channelId');
  }

  /// Join a channel by its full topic (e.g., "grid:lobby:abc123")
  ///
  /// Use this for channels that don't follow the sync:{name}:{id} pattern.
  ///
  /// Example:
  /// ```dart
  /// await syncClient.joinChannelByTopic('grid:lobby:abc123');
  /// ```
  Future<void> joinChannelByTopic(String topic, {Map<String, dynamic>? params}) async {
    if (!_ws.isConnected) {
      throw StateError('Not connected. Call connect() first.');
    }

    _logger.info('Joining channel by topic: $topic');

    final response = await _ws.joinChannel(topic, {
      'client_id': config.clientId,
      if (_deviceId != null) 'device_id': _deviceId,
      ...?params,
    });

    // Reconcile outbound queue with server's per-device, per-channel mark.
    await _trimQueueFromJoinResponse(response, topic);

    _logger.info('Successfully joined channel: $topic');
  }

  /// Disconnect from sync server
  Future<void> disconnect() async {
    _stopPeriodicSync();
    await _ws.disconnect();
  }

  /// Wait for connection to be established, triggering reconnect if needed.
  ///
  /// This is useful when you want to ensure the client is connected before
  /// sending messages, rather than immediately failing with "Not connected".
  ///
  /// Throws an exception if reconnection fails or times out.
  Future<void> _waitForConnection({Duration timeout = const Duration(seconds: 30)}) async {
    if (_ws.isConnected) return;

    // Trigger reconnect if not already reconnecting
    if (_ws.state == ConnectionState.disconnected || _ws.state == ConnectionState.failed) {
      _logger.info('Not connected, triggering reconnect...');
      // Don't await connect() - it may return before actually connected
      _ws.connect();
    }

    // If already reconnecting, just wait
    if (_ws.state == ConnectionState.reconnecting || _ws.state == ConnectionState.connecting) {
      _logger.info('Reconnection in progress, waiting...');
    }

    // Wait for connected state
    final completer = Completer<void>();
    late final StreamSubscription<ConnectionState> sub;

    sub = _ws.stateChanges.listen((state) {
      if (state == ConnectionState.connected) {
        sub.cancel();
        if (!completer.isCompleted) completer.complete();
      } else if (state == ConnectionState.failed || state == ConnectionState.authFailed) {
        sub.cancel();
        if (!completer.isCompleted) {
          completer.completeError(Exception('Reconnection failed: $state'));
        }
      }
    });

    try {
      await completer.future.timeout(timeout, onTimeout: () {
        throw TimeoutException('Timed out waiting for reconnection', timeout);
      });
    } finally {
      await sub.cancel();
    }
  }

  /// Wait for both socket connection and at least one channel to be joined.
  /// Triggers reconnect if needed, then waits for channels to rejoin.
  Future<void> _waitForConnectionAndChannels({
    Duration timeout = const Duration(seconds: 30),
    String? topic,
  }) async {
    await _waitForConnection(timeout: timeout);

    // After socket connects, channels may still be rejoining. If a specific
    // topic was requested, gate on *that* channel — not just any channel.
    // Without the topic-specific check, callers pinned to a topic (e.g.
    // tribe) get green-lit by an unrelated channel (e.g. user) re-joining
    // faster, and then their sendRaw immediately fails with
    // "Channel is closed, not joined". See websocket_manager.hasJoinedChannelForTopic.
    bool isReady() => topic == null
        ? _ws.hasJoinedChannel
        : _ws.hasJoinedChannelForTopic(topic);

    if (isReady()) return;

    _logger.info(
      'Socket connected but ${topic == null ? "no joined channels" : "channel \"$topic\" not joined"}, waiting for channel rejoin...',
    );
    final completer = Completer<void>();
    // Poll briefly — _handleStateChange calls _joinChannels on reconnect
    final timer = Timer.periodic(const Duration(milliseconds: 200), (t) {
      if (isReady()) {
        t.cancel();
        if (!completer.isCompleted) completer.complete();
      }
    });

    try {
      await completer.future.timeout(timeout, onTimeout: () {
        throw TimeoutException(
          topic == null
              ? 'Timed out waiting for channel rejoin'
              : 'Timed out waiting for channel "$topic" to rejoin',
          timeout,
        );
      });
    } finally {
      timer.cancel();
    }
  }

  /// Manually trigger a sync cycle.
  /// Calls syncUnified() which handles push, pull, schema, and stripped content.
  Future<void> sync() async {
    await syncUnified();
  }

  // ==========================================================================
  // SIMPLIFIED SYNC HANDSHAKE - New unified sync implementation
  // ==========================================================================

  /// Find all rows that have stripped/null documents.
  /// These rows need to be refreshed to get full content.
  Future<List<RowRef>> _findStrippedRows(List<String> tables) async {
    final rows = <RowRef>[];

    for (final table in tables) {
      try {
        final colTypes = await _ensureTableColumnTypes(table);
        final List<Map<String, dynamic>> result;
        if (colTypes == null || colTypes.containsKey('document')) {
          // Document-mode table: stripped content has NULL document OR _stripped flag in document
          result = await _db!.read('''
            SELECT "id" FROM ${_quoteId(table)}
            WHERE "document" IS NULL
               OR json("document") IS NULL
               OR json("document") = 'null'
               OR json_extract("document", '\$._stripped') = 1
               OR json_extract("document", '\$._stripped') = true
          ''');
        } else if (colTypes.containsKey('_stripped')) {
          // Columnar-mode table: server sets top-level _stripped = 1 on paywalled rows
          result = await _db!.read('''
            SELECT "id" FROM ${_quoteId(table)}
            WHERE "_stripped" = 1
          ''');
        } else {
          continue;
        }

        for (final row in result) {
          rows.add(RowRef(table: table, rowId: row['id'] as String));
        }

        if (result.isNotEmpty) {
          _logger.info('Found ${result.length} stripped rows in $table');
        }
      } catch (e, stack) {
        _logger.warning('Could not check stripped rows in $table: $e');
        _logger.fine('Stack trace: $stack');
      }
    }

    return rows;
  }

  /// Detect tables with corrupted JSONB storage (stored as TEXT instead of BLOB)
  /// Returns list of tables that need force refresh to fix corruption
  Future<List<String>> _detectCorruptedJsonbTables(List<String> tables) async {
    final corruptedTables = <String>[];

    for (final table in tables) {
      try {
        // Check if any documents are stored as TEXT instead of BLOB
        // Proper JSONB is stored as BLOB, corrupted data is stored as TEXT
        final result = await _db!.read('''
          SELECT COUNT(*) as cnt FROM ${_quoteId(table)}
          WHERE "document" IS NOT NULL
            AND typeof("document") = 'text'
        ''');

        final corruptedCount = result.isNotEmpty ? result.first['cnt'] as int : 0;

        if (corruptedCount > 0) {
          _logger.warning('JSONB CORRUPTION DETECTED: $table has $corruptedCount rows with document stored as TEXT instead of BLOB');
          corruptedTables.add(table);
        }
      } catch (e) {
        // Table might not have document column - ignore
        _logger.fine('Could not check JSONB corruption in $table: $e');
      }
    }

    if (corruptedTables.isNotEmpty) {
      _logger.warning('Tables with corrupted JSONB will be force-refreshed: $corruptedTables');
    }

    return corruptedTables;
  }

  /// Update sync state and broadcast change
  void _updateSyncState(SyncState newState) {
    if (_syncState != newState) {
      _syncState = newState;
      _syncStateController.add(newState);
      _logger.info('Sync state changed to: $newState');
    }
  }

  /// Emit sync progress event
  void _emitSyncProgress(SyncProgress progress) {
    _syncProgressController.add(progress);
    _logger.fine('Sync progress: $progress');
  }

  /// The ONE unified sync method - handles push, pull, schema, and stripped content
  ///
  /// This is the simplified sync handshake that replaces the multi-step flow
  /// of sendHello(), requestSnapshots(), runAutoSync(), etc.
  ///
  /// [forceRefresh] - Tables to force refresh (ignore seqnums)
  /// [includeStripped] - Auto-detect and refresh stripped rows, has a cost (default: false)
  /// [cleanupLegacyChanges] - Clean up old synced=1 records from legacy sync (default: true on first run)
  Future<void> syncUnified({
    List<String>? forceRefresh,
    bool includeStripped = false,
    bool? cleanupLegacyChanges,
    bool skipMerkle = false,
  }) async {
    if (!_ws.isConnected) {
      _logger.warning('syncUnified: Not connected, waiting for connection...');
      await _waitForConnection();
    }

    if (_isSyncing) {
      _logger.info('syncUnified: Already syncing; will sync again when it finishes');
      _rerunAfterSync = () => syncUnified();
      return;
    }

    _isSyncing = true;
    _updateSyncState(SyncState.syncing);

    try {
      // Backwards compatibility: Clean up old synced=1 records from legacy sync
      // These records were marked synced but never deleted, causing table growth
      if (cleanupLegacyChanges ?? !_hasCleanedUpLegacyChanges) {
        await _cleanupLegacySyncedChanges();
        _hasCleanedUpLegacyChanges = true;
      }

      // Determine which tables to sync
      final tablesToSync = _allSyncTables;
      if (tablesToSync.isEmpty) {
        _logger.warning('syncUnified: No tables configured for sync');
        _isSyncing = false;
        _updateSyncState(SyncState.ready);
        return;
      }

      // 1. Get current schema version first
      final schemaVersion = await _db!.getSchemaVersion();

      // 2. Get pending local changes to push
      _emitSyncProgress(const SyncProgress(phase: 'pushing'));
      final pendingChanges = await _db!.getPendingChanges(limit: config.pushBatchSize);
      _logger.info('syncUnified: ${pendingChanges.length} pending changes to push');

      // Convert to PendingChange format
      final pendingChangeMessages = pendingChanges.map((c) => PendingChange(
        localSeqnum: c.seqnum,
        table: c.tableName,
        rowId: c.rowId,
        operation: c.operation.name,
        data: c.data != null ? _parseJson(c.data!) : null,
      )).toList();

      // 3. Pull cursors come from _synclib_cursors per pull unit (below).

      // 4. Find stripped rows if needed
      List<RowRef>? strippedRows;
      if (includeStripped) {
        _logger.info('syncUnified: Checking for stripped rows in tables: $tablesToSync');
        strippedRows = await _findStrippedRows(tablesToSync);
        if (strippedRows.isNotEmpty) {
          _logger.info('syncUnified: Found ${strippedRows.length} stripped rows to refresh: ${strippedRows.map((r) => '${r.table}:${r.rowId}').join(', ')}');
        } else {
          _logger.info('syncUnified: No stripped rows found');
        }
      }

      // 4b. Detect JSONB corruption (documents stored as TEXT instead of BLOB)
      // If corruption found, auto-add to forceRefresh to fix it
      final corruptedTables = await _detectCorruptedJsonbTables(tablesToSync);
      final effectiveForceRefresh = <String>{
        ...?forceRefresh,
        ...corruptedTables,
      }.toList();

      if (corruptedTables.isNotEmpty) {
        _logger.warning('syncUnified: Auto-forcing refresh for ${corruptedTables.length} corrupted tables');
      }

      // 5. Push pending changes to push channels
      String? streamId;
      final pushStreamIds = <String>[];
      if (pendingChangeMessages.isNotEmpty) {
        for (final channel in _pushChannels) {
          // Filter pending changes to this channel's tables
          final channelTableSet = channel.allTableNames.toSet();
          final channelChanges = pendingChangeMessages
              .where((c) => channelTableSet.contains(c.table))
              .toList();
          if (channelChanges.isEmpty) continue;

          _logger.info('syncUnified: Pushing ${channelChanges.length} changes on ${channel.topic}');
          final pushRequest = SyncRequestMessage(
            clientId: config.clientId,
            deviceId: _deviceId,
            schemaVersion: schemaVersion,
            tableSeqnums: {},
            tables: [],
            pendingChanges: channelChanges,
            role: channel.role.name,
          );

          final pushResponse = await _ws.sendRaw('sync', pushRequest.toMap(), channelTopic: channel.topic);

          // sendRaw() already checks isOk and unwraps the response payload,
          // so pushResponse is {stream_id: "..."}, not {status: "ok", response: {...}}
          streamId = pushResponse['stream_id'] as String?;
          _logger.info('syncUnified: Push complete on ${channel.topic}, stream_id=$streamId');

          // Store pending changes for ack processing, and register a
          // completer so the push stream_id is recognized in
          // _handleSyncComplete (preventing the fallback else-branch
          // from clearing _activeSyncPendingChanges before ACKs arrive).
          if (streamId != null) {
            _activeSyncPendingChanges[streamId] = pendingChanges;
            _activeSyncCompleters[streamId] = Completer<void>();
            pushStreamIds.add(streamId);
          }
        }
      }

      // 5b. Wait for all push streams to complete (ACKs processed, row_hash stored)
      // before starting pull. This ensures:
      //   - Push ACKs with row_hash are applied before pull data could overwrite them
      //   - The pull sees all just-pushed items on the server
      //   - Table seqnums are properly updated from the pull
      for (final pushSid in pushStreamIds) {
        final pushCompleter = _activeSyncCompleters[pushSid];
        if (pushCompleter != null && !pushCompleter.isCompleted) {
          _logger.info('syncUnified: Waiting for push stream $pushSid to complete');
          await pushCompleter.future.timeout(
            const Duration(seconds: 30),
            onTimeout: () {
              _logger.warning('syncUnified: Push stream $pushSid timed out');
              _activeSyncCompleters.remove(pushSid);
              _activeSyncPendingChanges.remove(pushSid);
            },
          );
        }
      }

      // 6. Pull data from each channel. A channel with `activeScopes` fans out
      // into one scoped pull per active scope id (unit = scope, spanning its
      // tables); an unscoped channel keeps its single per-channel pull. This is
      // the live-path scope fan-out (SYNCLIB-SCOPES.md), the replacement for the
      // deprecated streamSnapshot scope route.
      for (final channel in config.channels) {
        final channelTableNames = channel.allTableNames;
        if (channelTableNames.isEmpty) continue;

        final channelTableSet = channelTableNames.toSet();
        final channelForceRefresh = effectiveForceRefresh
            .where((t) => channelTableSet.contains(t))
            .toList();
        final channelStrippedRows = strippedRows
            ?.where((r) => channelTableSet.contains(r.table))
            .toList();

        final active = _activeScopesFor(channel); // null = unscoped
        if (active == null) {
          // Unscoped: one stored cursor per table (see _tableCursorUnit).
          // For pull-only tables that are never pushed by this client, seed
          // an absent cursor from local MAX(seqnum) so preloaded.db bundles
          // and upgrades don't discard existing read-only content and re-pull
          // every table from 0. Push/bidirectional tables still start at 0
          // when absent because acked local writes could inflate MAX(seqnum).
          final pushTableSet = <String>{
            for (final pc in _pushChannels) ...pc.allTableNames,
          };
          final isPullOnlyChannel = channel.role == ChannelRole.pull;
          final channelSeqnums = <String, int>{};
          for (final t in channelTableNames) {
            final stored = await _scopeCursors!.getOrNull(_tableCursorUnit(channel.topic, t));
            if (stored != null) {
              channelSeqnums[t] = stored;
            } else if (isPullOnlyChannel && !pushTableSet.contains(t)) {
              channelSeqnums[t] = await _getMaxSeqnumFromTable(t);
            } else {
              channelSeqnums[t] = 0;
            }
          }
          final upgraded = await _pullUnit(
            channel: channel,
            tables: channelTableNames,
            unitSeqnums: channelSeqnums,
            forceRefresh: channelForceRefresh,
            strippedRows: channelStrippedRows,
            schemaVersion: schemaVersion,
            scopeId: null,
          );
          if (upgraded) {
            _isSyncing = false;
            return syncUnified(
              forceRefresh: forceRefresh,
              includeStripped: includeStripped,
              cleanupLegacyChanges: false,
            );
          }
        } else {
          // Scoped: one pull per active scope id. The scope's cursor is the
          // per-scope stored cursor, shared across the scope's tables. An empty
          // `active` list means "scoped, nothing in view" — no pulls at all.
          for (final scopeId in active) {
            final since = await _scopeCursors!.get(scopeId);
            final scopedSeqnums = {for (final t in channelTableNames) t: since};
            final upgraded = await _pullUnit(
              channel: channel,
              tables: channelTableNames,
              unitSeqnums: scopedSeqnums,
              forceRefresh: channelForceRefresh,
              strippedRows: channelStrippedRows,
              schemaVersion: schemaVersion,
              scopeId: scopeId,
            );
            if (upgraded) {
              _isSyncing = false;
              return syncUnified(
                forceRefresh: forceRefresh,
                includeStripped: includeStripped,
                cleanupLegacyChanges: false,
              );
            }
          }
        }
      }

      // Check if Merkle verification is needed (staleness check).
      // (No syncOnWrite timer is cancelled after it: repair writes go
      // through the untracked bulk path and never arm it, so the only timer
      // a cancel could hit was a user's write made during the sync.)
      if (!skipMerkle) {
        await _checkMerkleVerification();
      }

      _updateSyncState(SyncState.ready);
      _logger.info('syncUnified: Complete');

    } catch (e, stack) {
      _logger.severe('syncUnified: Error - $e', e, stack);
      _updateSyncState(SyncState.error);
      rethrow;
    } finally {
      _isSyncing = false;
      _runDeferredSync();
    }
  }

  /// Start the sync that was asked for while the last one was running.
  void _runDeferredSync() {
    final rerun = _rerunAfterSync;
    if (rerun == null) return;
    _rerunAfterSync = null;
    Timer.run(() {
      rerun().catchError((e) {
        _logger.warning('Deferred sync failed: $e');
      });
    });
  }

  /// Issue one pull request (unscoped, or for a single scope id) and wait for
  /// its stream to complete. Returns `true` if the server asked for a schema
  /// upgrade, in which case the caller restarts [syncUnified].
  ///
  /// A scoped pull carries `scope`/`scope_id` on the wire and registers its
  /// stream in [_streamScopes] so [_handleSyncComplete] advances the right
  /// per-scope cursor — and only at completion, so an interrupted scope re-runs
  /// whole rather than skipping the rows that never arrived.
  Future<bool> _pullUnit({
    required SyncChannel channel,
    required List<String> tables,
    required Map<String, int> unitSeqnums,
    required List<String> forceRefresh,
    List<RowRef>? strippedRows,
    required int schemaVersion,
    required String? scopeId,
  }) async {
    final label = scopeId != null ? '${channel.topic} scope=$scopeId' : channel.topic;
    _logger.info('syncUnified: Pulling ${tables.join(', ')} on $label (schema v$schemaVersion)');

    final pullRequest = SyncRequestMessage(
      clientId: config.clientId,
      deviceId: _deviceId,
      schemaVersion: schemaVersion,
      tableSeqnums: unitSeqnums,
      tables: tables,
      forceRefreshTables: forceRefresh.isNotEmpty ? forceRefresh : null,
      strippedRows: strippedRows?.isNotEmpty == true ? strippedRows : null,
      pendingChanges: null,
      role: channel.role.name,
      scope: scopeId != null ? (channel.scopeKind ?? 'scope') : null,
      scopeId: scopeId,
    );

    final response = await _ws.sendRaw('sync', pullRequest.toMap(), channelTopic: channel.topic);

    if (response['status'] == 'schema_upgrade_required') {
      final targetVersion = response['target_version'] as int;
      _logger.info('syncUnified: Schema upgrade required to v$targetVersion');
      _emitSyncProgress(const SyncProgress(phase: 'migrating'));
      await _applyMigrations({
        'current_version': targetVersion,
        'migrations': response['migrations'],
      });
      _logger.info('syncUnified: Schema upgraded to v$targetVersion, restarting sync');
      return true;
    }

    if (response['status'] == 'error') {
      throw StateError('Sync error on $label: ${response['error']}');
    }

    final pullStreamId = response['stream_id'] as String?;
    if (pullStreamId == null) {
      throw StateError('Server did not return stream_id for $label');
    }

    if (scopeId == null) {
      _streamTopics[pullStreamId] = channel.topic;
    }
    if (scopeId != null) {
      _streamScopes[pullStreamId] = scopeId;
    }

    _logger.info('syncUnified: Got pull stream_id $pullStreamId for $label, waiting for data');

    final completer = Completer<void>();
    _activeSyncCompleters[pullStreamId] = completer;

    // Inactivity timeout (reset on every incoming sync_batch for this stream)
    // so large initial syncs making steady progress on slow networks/devices
    // aren't killed by a fixed 60s wall-clock ceiling, while genuinely stalled
    // streams still fail after 60s of silence.
    _resetSyncInactivityTimer(pullStreamId, label);

    try {
      await completer.future;
    } finally {
      _cancelSyncInactivityTimer(pullStreamId);
    }

    return false;
  }

  void _resetSyncInactivityTimer(String streamId, String label) {
    _activeSyncInactivityTimers[streamId]?.cancel();
    _activeSyncInactivityTimers[streamId] = Timer(const Duration(seconds: 60), () {
      _activeSyncInactivityTimers.remove(streamId);
      final completer = _activeSyncCompleters.remove(streamId);
      _activeSyncPendingChanges.remove(streamId);
      _streamScopes.remove(streamId);
      _streamTopics.remove(streamId);
      if (completer != null && !completer.isCompleted) {
        completer.completeError(
          TimeoutException('Unified sync timed out on $label (60s idle)', const Duration(seconds: 60)),
        );
      }
    });
  }

  void _cancelSyncInactivityTimer(String streamId) {
    _activeSyncInactivityTimers.remove(streamId)?.cancel();
  }

  // ==========================================================================
  // HTTP fallback sync (docs/http_fallback_sync_plan.md)
  // ==========================================================================

  /// HTTP counterpart of [syncUnified] — the WebSocket-fallback sync loop.
  ///
  /// Pushes pending changes per push channel via POST /push, then pulls each
  /// pull channel's tables by looping [fetchPage] with a seqnum cursor until a
  /// page stops filling. Uses the same local queue + apply path as the socket,
  /// so after a transport flip the two are interchangeable. Realtime broadcasts
  /// aren't available over HTTP; call this on a timer or on demand instead.
  Future<void> syncUnifiedOverHttp({List<String>? forceRefresh}) async {
    if (_isSyncing) {
      _logger.info('syncUnifiedOverHttp: Already syncing; will sync again when it finishes');
      _rerunAfterSync = () => syncUnifiedOverHttp();
      return;
    }
    _isSyncing = true;
    _updateSyncState(SyncState.syncing);

    try {
      // 1. Push pending changes per push channel.
      _emitSyncProgress(const SyncProgress(phase: 'pushing'));
      // The server rebuilds the scope from each channel topic, so every channel
      // is eligible — no filtering.
      for (final channel in _pushChannels) {
        await _httpPushChannel(channel, channel.topic);
      }

      // 2. Pull, fanning out by sync UNIT exactly like the WS path: an unscoped
      //    channel pulls each table (unit = table, table-MAX cursor, unchanged);
      //    a channel with `activeScopes` pulls once per active scope id (unit =
      //    scope, spanning tables), sending scope_id on the HTTP query and using
      //    the SAME durable scope cursor the socket uses. So a WS->HTTP degrade
      //    keeps scoping and resumes from the same point.
      final force = (forceRefresh ?? const <String>[]).toSet();
      for (final channel in _pullChannels) {
        final active = _activeScopesFor(channel); // null = unscoped
        if (active == null) {
          for (final table in channel.allTableNames) {
            await _httpPullTable(table, channel.topic, forceRefresh: force.contains(table));
          }
        } else {
          for (final scopeId in active) {
            await _httpPullScope(channel, scopeId, force);
          }
        }
      }

      _updateSyncState(SyncState.ready);
      _logger.info('syncUnifiedOverHttp: Complete');
    } catch (e, stack) {
      _logger.severe('syncUnifiedOverHttp: Error - $e', e, stack);
      _updateSyncState(SyncState.error);
      rethrow;
    } finally {
      _isSyncing = false;
      _runDeferredSync();
    }
  }

  /// Push one channel's pending changes over HTTP and apply the acks to the
  /// local queue (delete acked changes, store the server seqnum) — the same
  /// bookkeeping the socket's change-ack handler does. row_hash isn't in a
  /// unified-sync ack (WS or HTTP); it reconciles on the following pull.
  Future<void> _httpPushChannel(SyncChannel channel, String topic) async {
    final pending = await _db!.getPendingChanges(limit: config.pushBatchSize);
    final tableSet = channel.allTableNames.toSet();
    final changes = pending.where((c) => tableSet.contains(c.tableName)).toList();
    if (changes.isEmpty) return;

    _logger.info('syncUnifiedOverHttp: HTTP-pushing ${changes.length} changes for topic=$topic');

    final changeMaps = changes.map((c) => <String, dynamic>{
          'local_seqnum': c.seqnum,
          'table': c.tableName,
          'row_id': c.rowId,
          'operation': c.operation.name,
          if (c.data != null) 'data': _parseJson(c.data!),
        }).toList();

    final acks = await httpPush(topic, changeMaps);

    for (final ack in acks) {
      if (ack.success) {
        try {
          await _settleAckedChange(ack.localSeqnum,
              pushed: changes.where((c) => c.seqnum == ack.localSeqnum).firstOrNull);
        } catch (e) {
          _logger.warning('Failed to delete change ${ack.localSeqnum}: $e');
        }
        if (ack.serverSeqnum != null) {
          final change = changes.where((c) => c.seqnum == ack.localSeqnum).firstOrNull;
          if (change != null) {
            await _updateLocalSeqnum(change.tableName, change.rowId, ack.serverSeqnum!);
          }
        }
      } else {
        _logger.warning('HTTP push change ${ack.localSeqnum} failed: ${ack.error}');
      }
    }
  }

  /// POST a batch of changes to /api/sync/member/push, returning the acks.
  /// [token] overrides the stored token (used by unit tests).
  @visibleForTesting
  Future<List<ChangeAck>> httpPush(
    String topic,
    List<Map<String, dynamic>> pendingChanges, {
    String? token,
    String? env,
  }) async {
    final authToken = token ?? _currentToken;
    if (authToken == null) {
      throw StateError('httpPush: no auth token (call connect(), updateToken(), or pass token)');
    }

    final resp = await _http.post(
      memberSyncUri('/push'),
      headers: {
        'authorization': 'Bearer $authToken',
        'x-client-id': config.clientId,
        'content-type': 'application/json',
        'accept': 'application/json',
      },
      body: jsonEncode({..._scopeQuery(topic, env), 'pending_changes': pendingChanges}),
    );

    if (resp.statusCode != 200) {
      throw HttpSyncException('push failed: ${resp.statusCode} ${resp.body}', resp.statusCode);
    }

    final decoded = jsonDecode(resp.body) as Map<String, dynamic>;
    final acksRaw = decoded['acks'] as List? ?? const [];
    return acksRaw
        .map((a) => ChangeAck.fromMap(Map<String, dynamic>.from(a as Map)))
        .toList();
  }

  /// Export pending local SQLite outbox rows (`_synclib_changes`) grouped by
  /// push channel into ready-to-POST HTTP batches for native background workers.
  Future<List<BackgroundPushBatch>> exportPendingPushBatches({String? env}) async {
    final channels = _pushChannels;
    if (channels.isEmpty || _db == null) return const [];

    final pending = await _db!.getPendingChanges(limit: config.pushBatchSize * 4);
    if (pending.isEmpty) return const [];

    final pushUrl = memberSyncUri('/push').toString();
    final batches = <BackgroundPushBatch>[];

    for (final channel in channels) {
      final tableSet = channel.allTableNames.toSet();
      final matching = pending.where((c) => tableSet.contains(c.tableName)).toList();
      if (matching.isEmpty) continue;

      for (var i = 0; i < matching.length; i += config.pushBatchSize) {
        final end = (i + config.pushBatchSize < matching.length)
            ? i + config.pushBatchSize
            : matching.length;
        final slice = matching.sublist(i, end);
        final changeMaps = slice
            .map((c) => <String, dynamic>{
                  'local_seqnum': c.seqnum,
                  'table': c.tableName,
                  'row_id': c.rowId,
                  'operation': c.operation.name,
                  if (c.data != null) 'data': _parseJson(c.data!),
                })
            .toList();
        final refs = slice
            .map((c) => BackgroundChangeRef(
                  localSeqnum: c.seqnum,
                  tableName: c.tableName,
                  rowId: c.rowId,
                ))
            .toList();
        batches.add(BackgroundPushBatch(
          topic: channel.topic,
          pushUrl: pushUrl,
          bodyJson: jsonEncode({
            ..._scopeQuery(channel.topic, env),
            'pending_changes': changeMaps,
          }),
          changeRefs: refs,
        ));
      }
    }

    return batches;
  }

  /// Settle acks (and rotated tokens) written by the native background worker
  /// while the app was suspended or killed. Safe to call repeatedly.
  Future<({int settled, int rejected})> applyBackgroundPushReceipt(
    BackgroundPushReceipt receipt,
  ) async {
    if (config.userId != null &&
        receipt.userId != null &&
        receipt.userId != config.userId) {
      return (settled: 0, rejected: 0);
    }

    if (receipt.rotatedTokens != null && receipt.rotatedTokens!.token.isNotEmpty) {
      _currentToken = receipt.rotatedTokens!.token;
      if (config.onTokensRotated != null) {
        await config.onTokensRotated!(receipt.rotatedTokens!);
      }
    }

    int settled = 0;
    int rejected = 0;

    for (final batch in receipt.batches) {
      final refMap = <int, BackgroundChangeRef>{
        for (final r in batch.changeRefs) r.localSeqnum: r,
      };
      for (final ack in batch.acks) {
        try {
          await _settleAckedChange(ack.localSeqnum);
        } catch (e) {
          _logger.warning('Background ack delete failed for ${ack.localSeqnum}: $e');
        }
        if (ack.success) {
          settled++;
          final ref = refMap[ack.localSeqnum];
          if (ref != null && ack.serverSeqnum != null) {
            await _updateLocalSeqnum(ref.tableName, ref.rowId, ack.serverSeqnum!);
          }
        } else {
          rejected++;
          _logger.warning(
              'Background push change ${ack.localSeqnum} rejected: ${ack.error}');
        }
      }
    }

    return (settled: settled, rejected: rejected);
  }

  /// Push-only stateless HTTP outbox drain (no WebSocket connect, no pulls).
  /// Safe for foreground manual flush, connectivity recovery, or headless tasks.
  Future<OutboxFlushResult> flushOutboxOverHttp({
    Duration maxDuration = const Duration(seconds: 20),
    Future<String?> Function()? onAuthExpired,
    String? token,
    String? env,
  }) async {
    if (_db == null) {
      return const OutboxFlushResult(pushed: 0, failed: 0, remaining: 0);
    }
    final channels = _pushChannels;
    if (channels.isEmpty) {
      final rem = (await _db!.getPendingChanges(limit: 1)).length;
      return OutboxFlushResult(pushed: 0, failed: 0, remaining: rem);
    }

    final deadline = DateTime.now().add(maxDuration);
    var authToken = token ?? _currentToken;
    var pushed = 0;
    var failed = 0;
    var authFailed = false;
    var refreshedOnce = false;

    while (DateTime.now().isBefore(deadline)) {
      final pending = await _db!.getPendingChanges(limit: config.pushBatchSize);
      if (pending.isEmpty) break;

      var progressed = false;
      for (final channel in channels) {
        if (!DateTime.now().isBefore(deadline)) break;
        final tableSet = channel.allTableNames.toSet();
        final changes = pending.where((c) => tableSet.contains(c.tableName)).toList();
        if (changes.isEmpty) continue;

        final changeMaps = changes
            .map((c) => <String, dynamic>{
                  'local_seqnum': c.seqnum,
                  'table': c.tableName,
                  'row_id': c.rowId,
                  'operation': c.operation.name,
                  if (c.data != null) 'data': _parseJson(c.data!),
                })
            .toList();

        List<ChangeAck> acks;
        try {
          acks = await httpPush(channel.topic, changeMaps, token: authToken, env: env);
        } on HttpSyncException catch (err) {
          if (err.statusCode == 401 && !refreshedOnce && onAuthExpired != null) {
            refreshedOnce = true;
            final fresh = await onAuthExpired();
            if (fresh != null && fresh.isNotEmpty) {
              authToken = fresh;
              _currentToken = fresh;
              acks = await httpPush(channel.topic, changeMaps, token: authToken, env: env);
            } else {
              authFailed = true;
              break;
            }
          } else if (err.statusCode == 401) {
            authFailed = true;
            break;
          } else {
            rethrow;
          }
        }

        for (final ack in acks) {
          final change = changes.where((c) => c.seqnum == ack.localSeqnum).firstOrNull;
          try {
            await _settleAckedChange(ack.localSeqnum, pushed: change);
            progressed = true;
          } catch (e) {
            _logger.warning('flushOutboxOverHttp delete failed for ${ack.localSeqnum}: $e');
          }
          if (ack.success) {
            pushed++;
            if (change != null && ack.serverSeqnum != null) {
              await _updateLocalSeqnum(change.tableName, change.rowId, ack.serverSeqnum!);
            }
          } else {
            failed++;
          }
        }
      }

      if (authFailed || !progressed) break;
    }

    final remaining = (await _db!.getPendingChanges(limit: 1000)).length;
    return OutboxFlushResult(
      pushed: pushed,
      failed: failed,
      remaining: remaining,
      authFailed: authFailed,
    );
  }

  /// Hand pending offline writes to the configured native background adapter
  /// (iOS URLSession.background / Android WorkManager). No-ops when empty/unsupported.
  Future<bool> scheduleBackgroundPush({String? env, String? token, String? refreshToken}) async {
    final adapter = config.backgroundPush;
    if (adapter == null || !adapter.isSupported) return false;

    final batches = await exportPendingPushBatches(env: env);
    if (batches.isEmpty) {
      await adapter.cancelBackgroundPush();
      return false;
    }

    final authToken = token ?? _currentToken;
    if (authToken == null || authToken.isEmpty) return false;

    final rt = refreshToken ??
        (config.getRefreshToken != null ? await config.getRefreshToken!() : null);

    await adapter.scheduleBackgroundPush(BackgroundPushJob(
      userId: config.userId,
      clientId: config.clientId,
      refreshUrl: config.refreshTokenUrl,
      accessToken: authToken,
      refreshToken: rt,
      batches: batches,
    ));
    return true;
  }

  /// Consume any acks/rotated tokens produced by the native background worker,
  /// settle `_synclib_changes`, and cancel pending OS jobs while foreground takes over.
  Future<({int settled, int rejected})> reconcileBackgroundPush() async {
    final adapter = config.backgroundPush;
    if (adapter == null || !adapter.isSupported) {
      return (settled: 0, rejected: 0);
    }

    final receipt = await adapter.consumeBackgroundAcks();
    final res = receipt != null
        ? await applyBackgroundPushReceipt(receipt)
        : (settled: 0, rejected: 0);
    await adapter.cancelBackgroundPush();
    return res;
  }

  /// Cancel scheduled OS background jobs and wipe native-stored credentials (call on sign-out).
  Future<void> cancelBackgroundPush() async {
    final adapter = config.backgroundPush;
    if (adapter == null || !adapter.isSupported) return;
    await adapter.cancelBackgroundPush();
  }

  /// Lifecycle hook: call when app transitions to background/paused.
  Future<bool> onAppBackground() => scheduleBackgroundPush();

  /// Lifecycle hook: call when app returns to foreground/resumed.
  Future<({int settled, int rejected})> onAppForeground() => reconcileBackgroundPush();

  /// Pull one table over HTTP, paging by seqnum cursor until a page stops
  /// filling. Starts from the table's stored cursor (see [_tableCursorUnit]),
  /// or 0 when [forceRefresh] is set, and commits where it got to.
  Future<void> _httpPullTable(String table, String topic, {bool forceRefresh = false}) async {
    final unit = _tableCursorUnit(topic, table);
    final start = forceRefresh ? 0 : await _scopeCursors!.get(unit);
    int since = start;
    try {
      while (true) {
        final page = await fetchPage(table, topic: topic, since: since, limit: 500);
        if (page.nextSeqnum > since) {
          since = page.nextSeqnum;
        } else if (page.hasMore) {
          _logger.warning('_httpPullTable $table: cursor not advancing at $since, stopping');
          break;
        }
        if (!page.hasMore) break;
      }
    } finally {
      // Commit what was applied, including the last page (the old loop only
      // advanced on full pages and relied on MAX(seqnum) for the rest).
      if (since > start) await _scopeCursors!.commit(unit, since);
    }
  }

  /// Pull one SCOPE over HTTP: all the channel's tables, each starting from the
  /// scope's single durable cursor, committed once to the max seqnum seen across
  /// them. Sends scope_id so the server filters. Mirrors the WS scope fan-out +
  /// commit-on-completion; a scope-wide cursor is required because committing
  /// per table would advance the scope past a lower-seqnum table's unread rows.
  Future<void> _httpPullScope(SyncChannel channel, String scopeId, Set<String> force) async {
    final tables = channel.allTableNames;
    final forceRefresh = tables.any(force.contains);
    final since0 = forceRefresh ? 0 : await _scopeCursors!.get(scopeId);
    int maxSeen = since0;

    for (final table in tables) {
      int since = since0;
      while (true) {
        final page = await fetchPage(
          table,
          topic: channel.topic,
          since: since,
          limit: 500,
          scope: channel.scopeKind,
          scopeId: scopeId,
        );
        if (page.nextSeqnum > since) {
          since = page.nextSeqnum;
          if (since > maxSeen) maxSeen = since;
        } else if (page.hasMore) {
          _logger.warning('_httpPullScope $scopeId/$table: cursor not advancing at $since, stopping');
          break;
        }
        if (!page.hasMore) break;
      }
    }

    if (maxSeen > since0) {
      await _scopeCursors!.commit(scopeId, maxSeen);
    }
  }

  /// Run merkle verification independently of syncUnified().
  /// Safe to call at any time — skips if sync is in progress or disconnected.
  Future<void> runMerkleVerification() async {
    if (_isSyncing) {
      _logger.info('runMerkleVerification: Sync in progress, skipping');
      return;
    }
    if (!_ws.isConnected) {
      _logger.info('runMerkleVerification: Not connected, skipping');
      return;
    }

    _isSyncing = true;
    try {
      await _checkMerkleVerification();
    } finally {
      _isSyncing = false;
      _runDeferredSync();
    }
  }

  /// Track whether we've cleaned up legacy synced changes
  bool _hasCleanedUpLegacyChanges = false;

  /// Clean up old synced=1 records from legacy sync that were never deleted.
  /// This runs once when upgrading to unified sync to prevent table growth.
  Future<void> _cleanupLegacySyncedChanges() async {
    try {
      // Check if there are any synced=1 records
      final result = await _db!.read(
        'SELECT COUNT(*) as count FROM _synclib_changes WHERE synced = 1'
      );
      final count = result.isNotEmpty ? (result.first['count'] as int? ?? 0) : 0;

      if (count > 0) {
        _logger.info('syncUnified: Cleaning up $count legacy synced records');
        await _db!.exec('DELETE FROM _synclib_changes WHERE synced = 1');
        _logger.info('syncUnified: Legacy cleanup complete');
      }
    } catch (e) {
      // Table might not exist or have different schema - that's fine
      _logger.fine('syncUnified: Could not cleanup legacy records: $e');
    }
  }

  /// Handle schema migrations from unified sync
  Future<void> _handleSyncSchemaMigrations(SchemaMigrationsMessage message) async {
    _logger.info('syncUnified: Received schema migrations to v${message.targetVersion}');
    _emitSyncProgress(const SyncProgress(phase: 'migrating'));

    // Apply migrations using existing logic
    await _applyMigrations({
      'current_version': message.targetVersion,
      'migrations': message.migrations,
    });
  }

  /// Handle change acknowledgments from unified sync
  /// Take an acknowledged change off the queue, unless the row was written
  /// again after it was pushed.
  ///
  /// The native queue keeps one entry per row: a second write while the first
  /// is in flight merges into that entry (json_patch) and keeps its seqnum.
  /// Deleting by seqnum on the ack then dropped the newer edit unsent. Here,
  /// in one statement batch (no await between check and write), an entry that
  /// no longer matches what was pushed is re-queued under a fresh seqnum; that
  /// also puts it above the server's high-water mark, so a rejoin trim can't
  /// remove it. The web (drift) queue never merges, so it just deletes.
  Future<void> _settleAckedChange(int seqnum, {Change? pushed}) async {
    pushed ??= _activeSyncPendingChanges.values
        .expand((changes) => changes)
        .where((c) => c.seqnum == seqnum)
        .firstOrNull;

    if (pushed != null) {
      final dataMatch = pushed.data == null ? 'data IS NULL' : "data IS '${pushed.data!.replaceAll("'", "''")}'";
      // synclibc stores insert/update/delete as 1/2/3.
      final op = pushed.operation.index + 1;
      try {
        await _db!.exec('SAVEPOINT synclib_settle; '
            'CREATE TEMP TABLE IF NOT EXISTS _synclib_requeue (table_name TEXT, row_id TEXT, operation INTEGER, data TEXT); '
            'DELETE FROM _synclib_requeue; '
            'INSERT INTO _synclib_requeue SELECT table_name, row_id, operation, data FROM _sync_changes '
            'WHERE seqnum = $seqnum AND NOT (operation = $op AND $dataMatch); '
            'DELETE FROM _sync_changes WHERE seqnum = $seqnum; '
            'INSERT INTO _sync_changes (table_name, row_id, operation, data) '
            'SELECT table_name, row_id, operation, data FROM _synclib_requeue; '
            'RELEASE synclib_settle;');
        return;
      } catch (_) {
        try {
          await _db!.exec('ROLLBACK TO synclib_settle; RELEASE synclib_settle;');
        } catch (_) {}
        // No _sync_changes table: the web queue. Fall through to delete.
      }
    }

    await _db!.deleteChange(seqnum);
  }

  Future<void> _handleSyncChangeAcks(ChangeAcksMessage message) async {
    _logger.info('syncUnified: Received ${message.acks.length} change acknowledgments');

    _emitSyncProgress(SyncProgress(
      phase: 'pushing',
      changesAcked: message.acks.length,
    ));

    // Find the pending changes for this stream (we may have multiple syncs)
    // For simplicity, process acks regardless of which stream they came from
    for (final ack in message.acks) {
      if (ack.success) {
        // DELETE from _sync_changes instead of just marking synced
        // This ensures the table is cleaned up and doesn't grow indefinitely
        try {
          await _settleAckedChange(ack.localSeqnum);
          _logger.fine('Settled acknowledged change: ${ack.localSeqnum}');
        } catch (e) {
          _logger.warning('Failed to delete change ${ack.localSeqnum}: $e');
        }

        // Look up the change info in pending changes to apply server seqnum and row_hash
        if (ack.serverSeqnum != null || ack.rowHash != null) {
          for (final pending in _activeSyncPendingChanges.values) {
            final change = pending.where((c) => c.seqnum == ack.localSeqnum).firstOrNull;
            if (change != null) {
              if (ack.serverSeqnum != null) {
                await _updateLocalSeqnum(change.tableName, change.rowId, ack.serverSeqnum!);
              }
              if (ack.rowHash != null) {
                await _updateLocalRowHash(change.tableName, change.rowId, ack.rowHash!);
              }
              break;
            }
          }
        }
      } else {
        _logger.warning('Change ${ack.localSeqnum} failed: ${ack.error}');
      }
    }
  }

  /// Handle data batch from unified sync
  /// Uses _batchLock to ensure serial processing with other batch operations
  Future<void> _handleSyncDataBatch(SyncDataBatchMessage message) async {
    _logger.info('syncUnified: Received batch for ${message.table} with ${message.rows.length} rows');

    // Reset inactivity timer whenever a batch arrives for an active stream
    if (message.streamId != null && _activeSyncInactivityTimers.containsKey(message.streamId)) {
      _resetSyncInactivityTimer(message.streamId!, message.table);
    }

    _emitSyncProgress(SyncProgress(
      phase: 'pulling',
      table: message.table,
      rowCount: message.rows.length,
    ));

    await applyServerRows(message.table, message.rows);

    // Yield one event-loop turn after each batch so phoenix_socket heartbeat
    // replies and UI frames aren't starved during large initial sync bursts.
    await Future<void>.delayed(Duration.zero);
  }

  /// Apply a batch of server rows into the local table.
  ///
  /// Transport-agnostic: the WebSocket sync-batch handler and the HTTP pull
  /// path (`fetchPage`) both call this with `(table, rows)`, where each row is a
  /// server-shaped map that may carry a `deleted_at` tombstone (soft-deleted
  /// rows are removed locally). Serialized through [_batchLock] so overlapping
  /// batches can't race. Returns the number of rows applied (excludes rows
  /// skipped due to per-row errors).
  ///
  /// row_hash is server-authoritative and travels in the row data, so it is
  /// stored as-is; the client never recomputes it.
  ///
  /// [asTargeted] marks these as an out-of-seqnum-order fetch (by id, by parent,
  /// a query): the rows are stored with `seqnum = 0` so they never inflate the
  /// local `MAX(seqnum)` cursor above the contiguous watermark (which would gap
  /// the next incremental pull). The real row_hash is kept; the next contiguous
  /// sync re-delivers them with their true seqnum. See
  /// docs/http_fallback_sync_plan.md.
  Future<int> applyServerRows(
    String table,
    List<Map<String, dynamic>> rows, {
    bool asTargeted = false,
  }) async {
    // Use lock to ensure serial processing - prevents race conditions when
    // multiple batches arrive faster than they can be processed
    return await _batchLock.synchronized(() async {
      // Check if table exists
      try {
        final tableCheck = await _db!.read(
          "SELECT name FROM sqlite_master WHERE type='table' AND name='$table'"
        );
        if (tableCheck.isEmpty) {
          _logger.warning('Table $table does not exist, skipping batch');
          return 0;
        }
      } catch (e) {
        _logger.severe('Error checking if table $table exists: $e');
        return 0;
      }

      // Warm column-type cache so _generateSql filters server-only columns
      // and picks jsonb() vs plain JSON text based on local SQLite column type.
      await _ensureTableColumnTypes(table);

      // Apply batch
      await _db!.beginBulkRemote();
      int skippedCount = 0;

      try {
        for (final row in rows) {
          try {
            final deletedAt = row['deleted_at'];

            if (deletedAt != null) {
              // Soft-deleted row - delete locally
              final rowId = row['id'] as String;
              final deleteSql = "DELETE FROM ${_quoteId(table)} WHERE \"id\" = '${_escapeSql(rowId)}'";
              await _db!.execBulkRemote(deleteSql);
            } else {
              // Normal row - insert/replace. For targeted fetches, store
              // seqnum 0 so this out-of-order row can't advance the cursor.
              final data = asTargeted ? {...row, 'seqnum': 0} : row;
              final change = ChangeMessage(
                table: table,
                operation: 'insert',
                rowId: row['id'] as String,
                data: data,
              );
              final sql = _generateSql(change);
              await _db!.execBulkRemote(sql);
            }
          } catch (rowErr) {
            skippedCount++;
            _logger.severe('Skipping bad row in $table (id=${row['id']}): $rowErr');
          }
        }
        await _db!.endBulkRemote();
        if (skippedCount > 0) {
          _logger.warning('Skipped $skippedCount bad rows in $table');
        }
        _logger.info('Applied sync batch for $table');
        return rows.length - skippedCount;
      } catch (e) {
        _logger.severe('Failed to apply sync batch for $table: $e');
        await _db!.endBulkRemote(rollback: true);
        return 0;
      }
    });
  }

  /// Handle sync complete from unified sync
  /// Waits for all pending batch operations to complete before signaling done.
  Future<void> _handleSyncComplete(SyncCompleteMessage message) async {
    _logger.info('syncUnified: Sync complete message received - stream ${message.streamId}, '
        'schema v${message.schemaVersion}, '
        'pushed ${message.pushSuccess}/${message.pushTotal}, '
        'pulled ${message.pullTotal} rows, '
        'seqnums: ${message.tableSeqnums}');

    // CRITICAL: Wait for all pending batch operations to complete before
    // signaling sync is done. Without this, merkle verification can run
    // before all DB writes finish, causing false hash mismatches.
    await _batchLock.synchronized(() async {
      _logger.info('syncUnified: All batch operations complete');
    });

    _emitSyncProgress(const SyncProgress(phase: 'complete'));

    // Build per-table stats
    final pullStats = <String, SyncTableStats>{};
    for (final entry in message.pullByTable.entries) {
      pullStats[entry.key] = SyncTableStats.fromMap(entry.value);
    }

    final pushStats = <String, SyncTableStats>{};
    for (final entry in message.pushByTable.entries) {
      pushStats[entry.key] = SyncTableStats.fromMap(entry.value);
    }

    // Emit sync complete event with all details for invalidation
    final event = SyncCompleteEvent(
      streamId: message.streamId,
      schemaVersion: message.schemaVersion,
      tableSeqnums: message.tableSeqnums,
      schemaUpgraded: message.schemaUpgraded,
      migrationsApplied: message.migrationsApplied,
      totalRowsPulled: message.pullTotal,
      totalChangesPushed: message.pushTotal,
      totalChangesSucceeded: message.pushSuccess,
      totalChangesFailed: message.pushFailed,
      pullStats: pullStats,
      pushStats: pushStats,
    );

    _logger.info('syncUnified: Emitting completion event - '
        'tables with pulled data: ${event.tablesWithPulledData}, '
        'tables with pushed changes: ${event.tablesWithPushedChanges}');

    _syncCompleteController.add(event);

    // Scope cursor commit (A1): if this stream was a scoped pull, advance the
    // scope's cursor to the max final seqnum the server reported. Committed ONLY
    // here (at completion), never mid-stream, so an interrupted scope re-runs
    // whole. Unscoped streams commit one cursor per table, below.
    final unscopedTopic = message.streamId != null ? _streamTopics.remove(message.streamId) : null;
    if (unscopedTopic != null && _scopeCursors != null) {
      for (final entry in message.tableSeqnums.entries) {
        await _scopeCursors!.commit(_tableCursorUnit(unscopedTopic, entry.key), entry.value);
      }
    }

    final scopeUnit = message.streamId != null ? _streamScopes.remove(message.streamId) : null;
    if (scopeUnit != null && _scopeCursors != null) {
      final maxSeqnum = message.tableSeqnums.values.isEmpty
          ? 0
          : message.tableSeqnums.values.reduce((a, b) => a > b ? a : b);
      if (maxSeqnum > 0) {
        await _scopeCursors!.commit(scopeUnit, maxSeqnum);
        _logger.info('syncUnified: Committed scope cursor $scopeUnit -> $maxSeqnum');
      }
    }

    // Complete the specific sync operation by streamId if provided
    if (message.streamId != null && _activeSyncCompleters.containsKey(message.streamId)) {
      _cancelSyncInactivityTimer(message.streamId!);
      final completer = _activeSyncCompleters.remove(message.streamId);
      _activeSyncPendingChanges.remove(message.streamId);
      if (completer != null && !completer.isCompleted) {
        completer.complete();
      }
    } else {
      // Fallback: complete all active sync operations
      // In practice there should only be one, but handle multiple just in case
      for (final timer in _activeSyncInactivityTimers.values) {
        timer.cancel();
      }
      _activeSyncInactivityTimers.clear();
      for (final entry in _activeSyncCompleters.entries) {
        if (!entry.value.isCompleted) {
          entry.value.complete();
        }
      }

      // Clean up
      _activeSyncCompleters.clear();
      _activeSyncPendingChanges.clear();
    }
  }

  /// Parse JSON string to map
  static Map<String, dynamic>? _parseJson(String jsonString) {
    try {
      return jsonDecode(jsonString) as Map<String, dynamic>;
    } catch (e) {
      return null;
    }
  }

  /// Get current sync state
  SyncState get syncState => _syncState;

  /// Whether a sync is currently in progress
  bool get isSyncing => _isSyncing;

  /// Stream of sync state changes
  Stream<SyncState> get syncStateChanges => _syncStateController.stream;

  /// Stream of sync progress events (for UI progress indicators)
  Stream<SyncProgress> get syncProgressEvents => _syncProgressController.stream;

  /// Stream of sync completion events (emitted when unified sync completes)
  Stream<SyncCompleteEvent> get syncCompleteEvents => _syncCompleteController.stream;

  // ==========================================================================
  // END SIMPLIFIED SYNC HANDSHAKE
  // ==========================================================================

  /// Send hello message to server
  /// Extract server-driven hash_columns from a channel join response.
  void _extractServerHashColumns(Map<String, dynamic> response) {
    final serverHashCols = response['hash_columns'];
    if (serverHashCols is List && serverHashCols.isNotEmpty) {
      _serverHashColumns = serverHashCols.cast<String>();
      _logger.info('Server hash_columns: ${_serverHashColumns!.join(', ')}');
    }
  }

  /// Configure synclibc with hash column metadata from the server.
  ///
  /// Note: With server-authoritative row_hash (the default), calling
  /// setHashColumns() on the native library is no longer needed — the server
  /// computes row_hash via Postgres triggers and sends it in ACK messages and
  /// row data. The row_hash column is created by server-sent DDL migrations.
  ///
  /// The native setHashColumns() is only useful if you want optional client-side
  /// hash generation (e.g., for local data integrity checks without a server).
  /// It is intentionally not called here to avoid conflicts with server-managed
  /// schema (duplicate column errors).
  ///
  /// _serverHashColumns is still used by merkle repair to tell the server which
  /// columns to hash when computing comparison trees.
  Future<void> _configureHashColumns() async {
    // _serverHashColumns is extracted from the join response and used by merkle
    // repair — no native-side configuration needed for server-authoritative mode.
  }

  Future<void> _sendHello() async {
    // Get current schema version from database
    final schemaVersion = await _db!.getSchemaVersion();

    final hello = HelloMessage(
      clientId: config.clientId,
      lastSeqnum: _lastSyncedSeqnum,
      schemaVersion: schemaVersion,
      metadata: config.metadata,
    );

    // Create a gate so connect() doesn't return until the server reply
    // (which may trigger migrations) is fully processed
    _helloHandshakeCompleter = Completer<void>();
    final helloFuture = _helloHandshakeCompleter!.future;

    await _ws.send(hello, channelTopic: config.channels.first.topic);
    _logger.info('Sent hello message with schema version $schemaVersion');

    await helloFuture.timeout(
      const Duration(seconds: 30),
      onTimeout: () {
        _logger.severe('Hello handshake timed out after 30s');
        if (_helloHandshakeCompleter != null && !_helloHandshakeCompleter!.isCompleted) {
          _helloHandshakeCompleter!.completeError(
            TimeoutException('Hello handshake timed out', const Duration(seconds: 30)),
          );
          _helloHandshakeCompleter = null;
        }
      },
    );
  }

  /// Enqueue a message for serialized processing.
  /// Prevents interleaving when multiple async messages arrive rapidly.
  void _enqueueMessage(SyncMessage message) {
    _messageLock = _messageLock.then((_) => _handleMessage(message));
  }

  /// Handle incoming message from server
  Future<void> _handleMessage(SyncMessage message) async {
    try {
      if (message is ChangeMessage) {
        await _applyRemoteChange(message);
      } else if (message is ChangesBatchMessage) {
        await _applyRemoteChanges(message.changes);
      } else if (message is AckMessage) {
        await _handleAck(message);
      } else if (message is PhoenixReplyMessage) {
        await _handlePhoenixReply(message);
      } else if (message is ErrorMessage) {
        _handleError(message);
      } else if (message is SnapshotBatchMessage) {
        await _queueSnapshotBatch(message);
      } else if (message is SnapshotCompleteMessage) {
        _handleSnapshotComplete(message);
      } else if (message is JobUpdateMessage) {
        _handleJobUpdate(message);
      } else if (message is LivestreamMessage) {
        _handleLivestream(message);
      } else if (message is ConversationMessage) {
        _handleConversation(message);
      } else if (message is PresenceMessage) {
        _handlePresence(message);
      } else if (message is FeedStatusMessage) {
        _handleFeedStatus(message);
      } else if (message is InteractionMessage) {
        _handleInteraction(message);
      } else if (message is DirectStreamMessage) {
        _handleDirectStream(message);
      } else if (message is SchemaUpdateMessage) {
        await _handleSchemaUpdate(message);
      } else if (message is SchemaMigrationsMessage) {
        await _handleSyncSchemaMigrations(message);
      } else if (message is ChangeAcksMessage) {
        await _handleSyncChangeAcks(message);
      } else if (message is SyncDataBatchMessage) {
        await _handleSyncDataBatch(message);
      } else if (message is SyncCompleteMessage) {
        await _handleSyncComplete(message);
      } else if (message is SyncErrorMessage) {
        // Fail the waiting sync now; ignoring this left it hung until the
        // timeout, and every sync in between was skipped.
        if (message.streamId != null) {
          _cancelSyncInactivityTimer(message.streamId!);
        }
        final completer = message.streamId == null ? null : _activeSyncCompleters.remove(message.streamId);
        if (completer != null && !completer.isCompleted) {
          completer.completeError(StateError('Server sync failed: ${message.error ?? 'unknown error'}'));
        }
      } else {
        _logger.warning('Unhandled message type: ${message.runtimeType}');
      }
    } catch (e, stack) {
      _logger.severe('Error handling message: $e', e, stack);
    }
  }

  /// Filter live broadcasts for tables configured exclusively on scoped
  /// channels: only apply a non-delete change if its `scopeIds` intersect the
  /// channel's active scopes, preventing out-of-scope rows from leaking into
  /// local SQLite.
  bool _shouldApplyRemoteChange(ChangeMessage change) {
    if (change.operation == 'delete' || change.data?['deleted_at'] != null) {
      return true;
    }

    final matching = config.channels
        .where((ch) => ch.allTableNames.contains(change.table))
        .toList();
    if (matching.isEmpty) return true;
    if (matching.any((ch) => _activeScopesFor(ch) == null)) return true;

    final active = <String>{};
    for (final ch in matching) {
      final scopes = _activeScopesFor(ch);
      if (scopes != null) active.addAll(scopes);
    }
    if (active.isEmpty) return false;

    List<String>? rowScopes = change.scopeIds;
    if (rowScopes == null && change.data != null) {
      dynamic doc = change.data!['document'];
      if (doc is String) {
        try {
          doc = jsonDecode(doc);
        } catch (_) {
          doc = null;
        }
      }
      if (doc is Map) {
        final raw = doc['scope_ids'] ?? doc['scopeIds'];
        if (raw is List) {
          rowScopes = raw.whereType<String>().toList();
        }
      }
    }
    if (rowScopes == null) return false;
    return rowScopes.any(active.contains);
  }

  /// Apply a single remote change to local database
  Future<void> _applyRemoteChange(ChangeMessage change) async {
    if (!_shouldApplyRemoteChange(change)) {
      return;
    }
    try {
      // Check if this is a soft-deleted row - delete locally instead of inserting
      if (change.data?['deleted_at'] != null) {
        final deleteSql = "DELETE FROM ${_quoteId(change.table)} WHERE \"id\" = '${_escapeSql(change.rowId)}'";
        await _db!.applyRemote(
          tableName: change.table,
          rowId: change.rowId,
          operation: SynclibOperation.delete,
          sql: deleteSql,
          data: null,
        );
        _logger.fine('Soft-deleted row locally: ${change.table}:${change.rowId}');
        _remoteChangeController.add(change);
        return;
      }

      // Check for conflicts with pending local changes
      if (config.onConflict != null) {
        final localChanges = await _db!.getPendingChanges();
        try {
          final conflict = localChanges.firstWhere(
            (c) => c.tableName == change.table && c.rowId == change.rowId,
          );

          // Conflict found - resolve it
          _logger.info('Conflict detected for ${change.table}:${change.rowId}');
          final localChange = ChangeMessage.fromChange(conflict);
          final resolved = await config.onConflict!(localChange, change);
          if (resolved == null) {
            _logger.info('Conflict skipped for ${change.table}:${change.rowId}');
            return;
          }
          // Use resolved change
          change = resolved;
        } catch (e) {
          // No conflict found - proceed normally
          _logger.fine('No conflict for ${change.table}:${change.rowId}');
        }
      }

      await _ensureTableColumnTypes(change.table);

      // Check if change contains JSONB data that needs parameterized query
      final hasJsonbData = change.data != null &&
        (change.data is Map || change.data is List ||
         (change.data is Map<String, dynamic> &&
          (change.data as Map<String, dynamic>).values.any((v) => v is Map || v is List)));

      if (hasJsonbData && (change.operation == 'update' || change.operation == 'insert' || change.operation == 'upsert')) {
        // Use parameterized query for JSONB data
        final result = _generateSqlWithParams(change);
        await _db!.applyRemoteWithParams(
          tableName: change.table,
          rowId: change.rowId,
          operation: change.toSynclibOperation(),
          sql: result.sql,
          params: result.params,
          data: change.data?.toString(),
        );
      } else {
        // Use simple SQL for non-JSONB operations
        final sql = _generateSql(change);
        await _db!.applyRemote(
          tableName: change.table,
          rowId: change.rowId,
          operation: change.toSynclibOperation(),
          sql: sql,
          data: change.data?.toString(),
        );
      }

      _logger.fine('Applied remote change: ${change.operation} on ${change.table}');

      // Notify listeners that a remote change was applied
      _remoteChangeController.add(change);
    } catch (e, stack) {
      _logger.severe('Failed to apply remote change: $e', e, stack);
      // Note: We don't send acks for remote changes - only the server sends acks
    }
  }

  /// Apply multiple remote changes
  Future<void> _applyRemoteChanges(List<ChangeMessage> changes) async {
    _logger.info('Applying ${changes.length} remote changes');

    // Use lock to ensure serial processing with snapshot batches
    await _batchLock.synchronized(() async {
      // Pre-warm column-type caches for all tables in this batch before
      // starting the bulk transaction.
      for (final table in changes.map((c) => c.table).toSet()) {
        await _ensureTableColumnTypes(table);
      }

      // Use bulk mode for efficiency
      await _db!.beginBulkRemote();
      int deletedCount = 0;
      int skippedCount = 0;
      try {
        for (final change in changes) {
          if (!_shouldApplyRemoteChange(change)) continue;
          try {
            // Check if this is a soft-deleted row - delete locally instead of inserting
            if (change.data?['deleted_at'] != null) {
              final deleteSql = "DELETE FROM ${_quoteId(change.table)} WHERE \"id\" = '${_escapeSql(change.rowId)}'";
              await _db!.execBulkRemote(deleteSql);
              deletedCount++;
            } else {
              final sql = _generateSql(change);
              await _db!.execBulkRemote(sql);
            }
          } catch (rowErr) {
            skippedCount++;
            _logger.severe('Skipping bad row in ${change.table} (id=${change.rowId}): $rowErr');
          }
        }
        await _db!.endBulkRemote();
        // row_hash is now server-authoritative — included in row data from server
        if (deletedCount > 0) {
          _logger.info('Soft-deleted $deletedCount rows locally');
        }
        if (skippedCount > 0) {
          _logger.warning('Skipped $skippedCount bad rows in changes batch');
        }
        _logger.info('Successfully applied ${changes.length} changes');

        // Update last synced seqnum
        if (changes.isNotEmpty && changes.last.seqnum != null) {
          _lastSyncedSeqnum = changes.last.seqnum ?? 0;
        }
      } catch (e) {
        _logger.severe('Failed to apply changes batch: $e');
        await _db!.endBulkRemote(rollback: true);
      }
    });
  }

  /// Handle acknowledgment from server
  Future<void> _handleAck(AckMessage ack) async {
    _logger.fine('Received ack for seqnum ${ack.seqnum}: ${ack.success}, server_seqnum: ${ack.serverSeqnum}');

    if (ack.success) {
      _pendingAcks.remove(ack.seqnum);

      // Get the change info for this local seqnum
      final changeInfo = _pendingChangeInfo.remove(ack.seqnum);

      // Mark as synced in local database
      await _db!.markSynced(ack.seqnum);

      // Update the local row's seqnum column with the server-assigned seqnum
      if (ack.serverSeqnum != null && changeInfo != null) {
        await _updateLocalSeqnum(changeInfo.table, changeInfo.rowId, ack.serverSeqnum!);
      }

      // Store server-computed row_hash locally
      if (ack.rowHash != null && changeInfo != null) {
        await _updateLocalRowHash(changeInfo.table, changeInfo.rowId, ack.rowHash!);
      }
    } else {
      _logger.warning('Change ${ack.seqnum} failed: ${ack.error}');
      _pendingChangeInfo.remove(ack.seqnum);
    }
  }

  /// Update the seqnum column on a local row after server assigns it
  Future<void> _updateLocalSeqnum(String table, String rowId, int serverSeqnum) async {
    try {
      final sql = "UPDATE ${_quoteId(table)} SET \"seqnum\" = $serverSeqnum WHERE \"id\" = '${rowId.replaceAll("'", "''")}'";
      await _db!.exec(sql);
      _logger.fine('Updated local seqnum for $table:$rowId to $serverSeqnum');
    } catch (e) {
      // Table might not have seqnum column - this is fine for some tables
      _logger.fine('Could not update seqnum for $table:$rowId (table may not have seqnum column): $e');
    }
  }

  /// Update the row_hash column on a local row with the server-computed value
  Future<void> _updateLocalRowHash(String table, String rowId, String rowHash) async {
    try {
      final escapedRowId = rowId.replaceAll("'", "''");
      final escapedHash = rowHash.replaceAll("'", "''");
      final sql = "UPDATE ${_quoteId(table)} SET \"row_hash\" = '$escapedHash' WHERE \"id\" = '$escapedRowId'";
      await _db!.exec(sql);
      _logger.fine('Updated local row_hash for $table:$rowId');
    } catch (e) {
      _logger.fine('Could not update row_hash for $table:$rowId: $e');
    }
  }

  /// Handle error message from server
  void _handleError(ErrorMessage error) {
    _logger.severe('Server error: ${error.code} - ${error.message}');
    // TODO: Implement error recovery strategies
  }

  /// Queue snapshot batch for processing (ensures batches are processed serially)
  Future<void> _queueSnapshotBatch(SnapshotBatchMessage batch) async {
    _batchQueue.add(batch);
    _logger.info('Queued snapshot batch for ${batch.table}: ${batch.rows.length} rows (queue size: ${_batchQueue.length})');

    // Process the queue - lock ensures only one process runs at a time
    await _processBatchQueue();
  }

  /// Process all batches in the queue serially (protected by lock)
  Future<void> _processBatchQueue() async {
    await _batchLock.synchronized(() async {
      while (_batchQueue.isNotEmpty) {
        final batch = _batchQueue.removeAt(0);
        _logger.info('Processing batch for ${batch.table} (${_batchQueue.length} remaining in queue)');
        await _handleSnapshotBatch(batch);
      }
    });
  }

  /// Handle snapshot batch message (called serially from queue)
  Future<void> _handleSnapshotBatch(SnapshotBatchMessage batch) async {
    final startTime = DateTime.now();
    _logger.info('Received snapshot batch for ${batch.table}: ${batch.rows.length} rows');

    // Check if table exists before trying to insert
    try {
      final tableCheck = await _db!.read("SELECT name FROM sqlite_master WHERE type='table' AND name='${batch.table}'");
      if (tableCheck.isEmpty) {
        _logger.warning('Table ${batch.table} does not exist, skipping batch');
        return;
      }
    } catch (e) {
      _logger.severe('Error checking if table ${batch.table} exists: $e');
      return;
    }

    await _ensureTableColumnTypes(batch.table);

    // Apply each row to the database
    await _db!.beginBulkRemote();
    int processedCount = 0;
    int deletedCount = 0;
    try {
      for (final row in batch.rows) {
        final deletedAt = row['deleted_at'];

        if (deletedAt != null) {
          // Soft-deleted row - delete locally
          final rowId = row['id'] as String;
          final deleteSql = "DELETE FROM ${_quoteId(batch.table)} WHERE \"id\" = '${_escapeSql(rowId)}'";
          await _db!.execBulkRemote(deleteSql);
          deletedCount++;
        } else {
          // Normal row - insert/replace as usual
          final change = ChangeMessage(
            table: batch.table,
            operation: 'insert',
            rowId: row['id'] as String,
            data: row,
          );

          final sql = _generateSql(change);
          // DEBUG: Log first row SQL to verify column names are lowercase
          if (processedCount == 0) {
            _logger.warning('DEBUG: First row SQL for ${batch.table}: $sql');
          }
          await _db!.execBulkRemote(sql);
        }
        processedCount++;
      }
      await _db!.endBulkRemote();
      // row_hash is now server-authoritative — included in row data from server

      if (deletedCount > 0) {
        _logger.info('Soft-deleted $deletedCount rows from ${batch.table}');
      }

      final elapsed = DateTime.now().difference(startTime).inMilliseconds;
      _logger.info('Applied snapshot batch for ${batch.table}: $processedCount/${batch.rows.length} rows in ${elapsed}ms');

      // Emit batch event for UI progress tracking
      _snapshotBatchController.add(SnapshotBatchEvent(
        streamId: batch.streamId,
        table: batch.table,
        rowCount: processedCount,
      ));
    } catch (e, stackTrace) {
      final elapsed = DateTime.now().difference(startTime).inMilliseconds;
      _logger.severe('Failed to apply snapshot batch for ${batch.table} after $processedCount/${batch.rows.length} rows (${elapsed}ms): $e');
      _logger.fine('Stack trace: $stackTrace');
      await _db!.endBulkRemote(rollback: true);
      rethrow;
    }
  }

  /// Handle snapshot complete message
  void _handleSnapshotComplete(SnapshotCompleteMessage message) {
    _logger.info('Snapshot complete for stream ${message.streamId} on channel ${message.channelId}');
    _snapshotCompleteController.add(SnapshotCompleteEvent(
      streamId: message.streamId,
      channelId: message.channelId,
    ));

    // Check if this completes an auto-sync operation
    _onSnapshotStreamComplete(message.channelId);
  }

  /// Handle job update message
  void _handleJobUpdate(JobUpdateMessage message) {
    _logger.info('Job update: ${message.stepType} - step ${message.currentStep}/${message.totalSteps} for job ${message.jobId}');
    _jobUpdateController.add(message);
  }

  /// Handle livestream message
  void _handleLivestream(LivestreamMessage message) {
    _logger.info('Livestream event: ${message.event} - stream ${message.streamId} by user ${message.userId}');
    _livestreamController.add(message);
  }

  /// Handle conversation message
  void _handleConversation(ConversationMessage message) {
    _logger.info('Conversation event: ${message.event} - conversation ${message.conversationId} by user ${message.userId}');
    _conversationController.add(message);
  }

  /// Handle presence message (video/livestream viewers)
  void _handlePresence(PresenceMessage message) {
    _logger.info('Presence event: ${message.presenceType} - video ${message.videoId}, count ${message.viewerCount}');
    _presenceController.add(message);
  }

  /// Handle feed status message (new videos, online count)
  void _handleFeedStatus(FeedStatusMessage message) {
    _logger.info('Feed status event: ${message.statusType} - video ${message.videoId}, online ${message.onlineCount}');
    _feedStatusController.add(message);
  }

  /// Handle interaction message (likes, comments, comment likes)
  void _handleInteraction(InteractionMessage message) {
    _logger.info('Interaction event: ${message.interactionType} - video ${message.videoId}, comment ${message.commentId}');
    _interactionController.add(message);
  }

  /// Handle direct stream message (participant changes, segment availability)
  void _handleDirectStream(DirectStreamMessage message) {
    _logger.info('Direct stream event: ${message.event} - stream ${message.streamId}');
    _directStreamController.add(message);
  }

  /// Handle schema update notification
  Future<void> _handleSchemaUpdate(SchemaUpdateMessage message) async {
    _logger.warning('Schema update notification: server has new version ${message.newVersion}');

    // Get current client schema version
    final currentVersion = await _db!.getSchemaVersion();

    if (message.newVersion > currentVersion) {
      _logger.info('Client schema v$currentVersion is behind server v${message.newVersion}');

      // If migrations are included, apply them directly
      if (message.migrations != null && message.migrations!.isNotEmpty) {
        _logger.info('Applying ${message.migrations!.length} migrations from schema_update notification');
        _updateReadyState(SyncReadyState.applyingMigrations);
        await _applyMigrations({'migrations': message.migrations, 'current_version': message.newVersion});
        _updateReadyState(SyncReadyState.ready);
      } else {
        // Otherwise, log and let app handle (could trigger reconnect)
        _logger.warning('Schema update detected but no migrations provided - may need to reconnect');
      }
    } else {
      _logger.info('Client schema is already up to date (v$currentVersion)');
    }
  }

  /// Handle Phoenix reply messages (especially hello response with migrations)
  Future<void> _handlePhoenixReply(PhoenixReplyMessage reply) async {
    final response = reply.response;

    // Store merkle_block_size from server if provided
    if (response['merkle_block_size'] != null) {
      _serverMerkleBlockSize = response['merkle_block_size'] as int;
      _logger.info('Server merkle_block_size: $_serverMerkleBlockSize');
    }

    // Check if this is a hello response with migrations
    try {
      if (response['status'] == 'upgrade_needed') {
        _logger.info('Schema upgrade needed');
        _updateReadyState(SyncReadyState.applyingMigrations);
        await _applyMigrations(response);
        _updateReadyState(SyncReadyState.ready);
      } else if (response['status'] == 'up_to_date') {
        _logger.info('Schema is up to date');
        _updateReadyState(SyncReadyState.ready);
      } else if (response['status'] == 'ok') {
        _logger.fine('Received OK response');
        // If we were waiting for hello, mark as ready
        if (_readyState == SyncReadyState.waitingForHello) {
          _updateReadyState(SyncReadyState.ready);
        }
      } else if (response['status'] == 'error') {
        final error = response['error'] ?? 'unknown';
        _logger.severe('Hello error from server: $error '
            '(server_version: ${response['server_version']}, '
            'client_version: ${response['client_version']})');
        // Don't throw — syncUnified will also detect schema mismatch and throw
        // a catchable StateError. Logging here ensures the hello error is visible.
      }
    } finally {
      // Always resolve the hello handshake gate so connect() doesn't hang forever
      if (_helloHandshakeCompleter != null && !_helloHandshakeCompleter!.isCompleted) {
        _helloHandshakeCompleter!.complete();
        _helloHandshakeCompleter = null;
      }
    }
  }

  /// Update sync ready state and broadcast change
  void _updateReadyState(SyncReadyState newState) {
    if (_readyState != newState) {
      _readyState = newState;
      _syncReadyStateController.add(newState);
      _logger.info('Sync ready state changed to: $newState');
    }
  }

  /// Apply schema migrations from server
  Future<void> _applyMigrations(Map<String, dynamic> response) async {
    final currentVersion = response['current_version'] as int;
    final migrations = response['migrations'] as List?;

    if (migrations == null || migrations.isEmpty) {
      _logger.warning('No migrations provided');
      return;
    }

    _logger.info('Applying ${migrations.length} migration(s) to reach version $currentVersion');

    for (final migration in migrations) {
      final migrationMap = migration as Map<String, dynamic>;
      final version = migrationMap['version'] as int;
      final description = migrationMap['description'] as String;
      final sqlStatements = migrationMap['sql'] as List;

      _logger.info('Applying migration v$version: $description');

      await _db!.exec('BEGIN TRANSACTION');
      try {
        // Execute each SQL statement
        for (final sql in sqlStatements) {
          _logger.info('Executing: $sql');
          try {
            await _db!.exec(sql as String);
          } catch (e) {
            // Handle idempotent DDL operations (e.g., duplicate column from prior partial migration)
            // Also handle ALTER on missing tables — v1 will recreate them from introspection
            final msg = e.toString().toLowerCase();
            if (msg.contains('duplicate column') || msg.contains('already exists') || msg.contains('no such table')) {
              _logger.info('Skipping non-fatal DDL error: $sql ($e)');
            } else {
              rethrow;
            }
          }
        }

        // Update schema version
        await _db!.setSchemaVersion(version);
        await _db!.exec('COMMIT');
        _tableColumnTypesCache.clear();
        _logger.info('Successfully applied migration v$version');
      } catch (e, stack) {
        await _db!.exec('ROLLBACK');
        _logger.severe('Failed to apply migration v$version: $e', e, stack);
        rethrow;
      }
    }

    // Best-effort confirm — don't fail if connection dropped after local migrations succeeded.
    // On reconnect, client will send fresh hello with correct schema version.
    try {
      final confirm = SchemaConfirmMessage(version: currentVersion);
      await _ws.send(confirm, channelTopic: config.channels.first.topic);
      _logger.info('Confirmed schema migration to server');
    } catch (e) {
      _logger.warning('Could not confirm schema migration to server (will re-sync on reconnect): $e');
    }
  }

  /// Handle connection state changes
  void _handleStateChange(ConnectionState state) {
    _logger.info('Connection state: $state');

    switch (state) {
      case ConnectionState.connected:
        // Update sync state
        _updateSyncState(SyncState.ready);
        // When reconnected (not initial connection), rejoin channels —
        // but ONLY when an explicit caller of [connect] isn't already
        // about to do the rejoin itself. See [_explicitConnectInProgress]
        // for the race this guard prevents.
        if (_hasConnectedOnce && !_explicitConnectInProgress) {
          _logger.info('Reconnected - rejoining channels');
          _joinChannels().catchError((e) {
            _logger.severe('Failed to rejoin channels after reconnect: $e');
          });
        }
        break;
      case ConnectionState.connecting:
      case ConnectionState.reconnecting:
        _updateSyncState(SyncState.connecting);
        break;
      case ConnectionState.disconnected:
      case ConnectionState.failed:
        _stopPeriodicSync();
        // Fail hello handshake completer if pending (prevents hang on flaky connections)
        if (_helloHandshakeCompleter != null && !_helloHandshakeCompleter!.isCompleted) {
          _logger.warning('Connection lost during hello handshake — failing completer');
          _helloHandshakeCompleter!.completeError(
            StateError('WebSocket disconnected during hello handshake'),
          );
          _helloHandshakeCompleter = null;
        }
        // Fail any pending sync completers so syncUnified() doesn't hang
        // waiting for a sync_complete that will never arrive on the dead connection
        if (_activeSyncCompleters.isNotEmpty) {
          _logger.warning('Connection lost with ${_activeSyncCompleters.length} pending sync completers — failing them');
          for (final timer in _activeSyncInactivityTimers.values) {
            timer.cancel();
          }
          _activeSyncInactivityTimers.clear();
          for (final entry in _activeSyncCompleters.entries) {
            if (!entry.value.isCompleted) {
              entry.value.completeError(
                StateError('WebSocket disconnected during sync (stream ${entry.key})'),
              );
            }
          }
          _activeSyncCompleters.clear();
          _activeSyncPendingChanges.clear();
        }
        _updateSyncState(SyncState.disconnected);
        break;
      case ConnectionState.authFailed:
        _updateSyncState(SyncState.error);
        break;
    }
  }

  /// Clear cached local PRAGMA table_info metadata (call after ad-hoc DDL).
  void invalidateSchemaCache() {
    _tableColumnTypesCache.clear();
  }

  /// Ensure local column-type metadata is loaded for [table].
  /// Returns a map of lowercase column name -> UPPERCASE SQLite declared type,
  /// or null if the table cannot be introspected yet.
  Future<Map<String, String>?> _ensureTableColumnTypes(String table) async {
    final cached = _tableColumnTypesCache[table];
    if (cached != null) return cached;
    if (_db == null) return null;

    try {
      final pragma = await _db!.read('PRAGMA table_info(${_quoteId(table)})');
      if (pragma.isEmpty) return null;
      final types = <String, String>{};
      for (final row in pragma) {
        final name = row['name'] as String?;
        if (name != null && name.isNotEmpty) {
          types[name.toLowerCase()] = (row['type'] as String? ?? '').toUpperCase();
        }
      }
      if (types.isNotEmpty) {
        _tableColumnTypesCache[table] = types;
        return types;
      }
    } catch (_) {
      // Table may not exist yet; leave uncached.
    }
    return null;
  }

  /// Whether [colName] should store Map/List values as SQLite binary `jsonb(?)`
  /// rather than plain UTF-8 JSON `TEXT`.
  ///
  /// When [colTypes] is known from `PRAGMA table_info`, only columns declared
  /// as `BLOB` or `JSONB` (e.g. legacy `document BLOB`) use `jsonb()`; `TEXT`
  /// columns on columnar tables store plain JSON strings so web, Expo, and
  /// Flutter SQLite read identical text. When [colTypes] is unknown (e.g.
  /// isolated unit tests without a DB), defaults to `true` for backward compat.
  bool _isJsonbColumn(Map<String, String>? colTypes, String colName) {
    if (colTypes == null) return true;
    final declared = colTypes[colName] ?? '';
    return declared.contains('BLOB') || declared.contains('JSONB');
  }

  @visibleForTesting
  String generateSqlForTest(
    ChangeMessage change, {
    Map<String, String>? columnTypes,
  }) {
    if (columnTypes != null) {
      _tableColumnTypesCache[change.table] = {
        for (final e in columnTypes.entries)
          e.key.toLowerCase(): e.value.toUpperCase(),
      };
    } else {
      _tableColumnTypesCache.remove(change.table);
    }
    return _generateSql(change);
  }

  @visibleForTesting
  ({String sql, List<String?> params}) generateSqlWithParamsForTest(
    ChangeMessage change, {
    Map<String, String>? columnTypes,
  }) {
    if (columnTypes != null) {
      _tableColumnTypesCache[change.table] = {
        for (final e in columnTypes.entries)
          e.key.toLowerCase(): e.value.toUpperCase(),
      };
    } else {
      _tableColumnTypesCache.remove(change.table);
    }
    return _generateSqlWithParams(change);
  }

  /// Generate SQL statement from change message
  String _generateSql(ChangeMessage change) {
    final colTypes = _tableColumnTypesCache[change.table];
    // Filter out server-only fields and map field names
    Map<String, dynamic> filteredData = {};

    if (change.data != null) {
      for (final entry in change.data!.entries) {
        final key = entry.key;
        final value = entry.value;

        // Skip server-only timestamp fields and id (we add id separately)
        if (key == 'inserted_at' || key == 'id') continue;

        // Normalize field names to lowercase to match PostgreSQL column names
        // PostgreSQL identifiers are lowercase by default, so our schema has userid, createdat, etc.
        // But the document JSON has camelCase like userId, createdAt
        String normalizedKey = key.toLowerCase();

        // Drop server-only or not-yet-migrated columns so older clients never
        // fail with "table X has no column named Y".
        if (colTypes != null && !colTypes.containsKey(normalizedKey)) continue;

        filteredData[normalizedKey] = value;
      }
    }

    final qt = _quoteId(change.table);

    switch (change.operation) {
      case 'insert':
      case 'upsert':
        // Use INSERT ON CONFLICT DO UPDATE to only update provided columns.
        // INSERT OR REPLACE wipes all non-provided columns to NULL which
        // destroys data like last_modified_ms when broadcasts send partial rows.
        final columns = ['"id"', ...filteredData.keys.map((k) => _quoteId(k))].join(', ');
        final values = [
          '\'${_escapeSql(change.rowId)}\'',
          ...filteredData.entries.map((e) => _formatSqlValue(e.value, useJsonb: _isJsonbColumn(colTypes, e.key))),
        ].join(', ');
        final updates = filteredData.entries
          .map((e) => '${_quoteId(e.key)} = ${_formatSqlValue(e.value, useJsonb: _isJsonbColumn(colTypes, e.key))}')
          .join(', ');
        if (filteredData.isEmpty) {
          return 'INSERT OR IGNORE INTO $qt ("id") VALUES (\'${_escapeSql(change.rowId)}\')';
        }
        return 'INSERT INTO $qt ($columns) VALUES ($values) '
            'ON CONFLICT("id") DO UPDATE SET $updates';
      case 'update':
        // Use UPSERT so that rows the client hasn't seen yet are created
        // (e.g., server broadcasts an update for a row inserted before the client connected)
        final updateColumns = ['"id"', ...filteredData.keys.map((k) => _quoteId(k))].join(', ');
        final updateValues = [
          '\'${_escapeSql(change.rowId)}\'',
          ...filteredData.entries.map((e) => _formatSqlValue(e.value, useJsonb: _isJsonbColumn(colTypes, e.key))),
        ].join(', ');
        final updates = filteredData.entries
          .map((e) => '${_quoteId(e.key)} = ${_formatSqlValue(e.value, useJsonb: _isJsonbColumn(colTypes, e.key))}')
          .join(', ');
        if (filteredData.isEmpty) {
          return 'INSERT OR IGNORE INTO $qt ("id") VALUES (\'${_escapeSql(change.rowId)}\')';
        }
        return 'INSERT INTO $qt ($updateColumns) VALUES ($updateValues) '
            'ON CONFLICT("id") DO UPDATE SET $updates';

      case 'delete':
        return 'DELETE FROM $qt WHERE "id" = \'${_escapeSql(change.rowId)}\'';

      default:
        throw ArgumentError('Unknown operation: ${change.operation}');
    }
  }

  /// Generate SQL with parameters for JSONB / complex data
  ({String sql, List<String?> params}) _generateSqlWithParams(ChangeMessage change) {
    final colTypes = _tableColumnTypesCache[change.table];
    final data = change.data as Map<String, dynamic>;
    final params = <String?>[];

    // Filter out metadata fields and normalize COLUMN NAMES to lowercase
    // PostgreSQL identifiers are lowercase by default, so our schema has userid, createdat, etc.
    // But the JSON keys from server are camelCase like userId, createdAt
    // Note: This only affects column names - the content inside 'document' is jsonEncoded
    // and preserves its internal camelCase keys (e.g., document: {"someField": "value"})
    final filteredData = <String, dynamic>{};
    for (final entry in data.entries) {
      final key = entry.key;
      final value = entry.value;

      if (key == 'id' || key == 'updated_at' || key == 'inserted_at') continue;

      final normalizedKey = key.toLowerCase();
      if (colTypes != null && !colTypes.containsKey(normalizedKey)) continue;

      // Normalize column name to lowercase to match schema (values stay as-is)
      filteredData[normalizedKey] = value;
    }

    final qt = _quoteId(change.table);

    switch (change.operation) {
      case 'insert':
      case 'upsert':
        final columns = ['"id"', ...filteredData.keys.map((k) => _quoteId(k))].join(', ');

        // Build placeholders - use jsonb(?) for Map/List values in BLOB/JSONB
        // columns, plain ? (JSON text) for TEXT columns.
        final placeholderList = <String>['?']; // id is always a simple value
        for (final entry in filteredData.entries) {
          final value = entry.value;
          if ((value is Map || value is List) && _isJsonbColumn(colTypes, entry.key)) {
            placeholderList.add('jsonb(?)');
          } else {
            placeholderList.add('?');
          }
        }
        final placeholders = placeholderList.join(', ');

        // Build parameters array for INSERT values
        params.add(change.rowId);
        for (final value in filteredData.values) {
          if (value is Map || value is List) {
            params.add(jsonEncode(value));
          } else if (value is bool) {
            params.add(value ? '1' : '0');
          } else {
            params.add(value?.toString());
          }
        }

        // Use INSERT ON CONFLICT DO UPDATE to only update provided columns.
        // INSERT OR REPLACE wipes all non-provided columns to NULL which
        // destroys data like last_modified_ms when broadcasts send partial rows.
        if (filteredData.isEmpty) {
          final insertSql = 'INSERT OR IGNORE INTO $qt ("id") VALUES (?)';
          return (sql: insertSql, params: [change.rowId]);
        }
        final updateClauses = <String>[];
        for (final entry in filteredData.entries) {
          if (entry.value is Map || entry.value is List) {
            final rhs = _isJsonbColumn(colTypes, entry.key) ? 'jsonb(?)' : '?';
            updateClauses.add('${_quoteId(entry.key)} = $rhs');
            params.add(jsonEncode(entry.value));
          } else if (entry.value is bool) {
            updateClauses.add('${_quoteId(entry.key)} = ?');
            params.add(entry.value ? '1' : '0');
          } else {
            updateClauses.add('${_quoteId(entry.key)} = ?');
            params.add(entry.value?.toString());
          }
        }
        final insertSql = 'INSERT INTO $qt ($columns) VALUES ($placeholders) '
            'ON CONFLICT("id") DO UPDATE SET ${updateClauses.join(', ')}';
        return (sql: insertSql, params: params);

      case 'update':
        // Use UPSERT so that rows the client hasn't seen yet are created
        // (e.g., server broadcasts an update for a row inserted before the client connected)
        final updateColumns = ['"id"', ...filteredData.keys.map((k) => _quoteId(k))].join(', ');

        final updatePlaceholderList = <String>['?']; // id
        for (final entry in filteredData.entries) {
          final value = entry.value;
          if ((value is Map || value is List) && _isJsonbColumn(colTypes, entry.key)) {
            updatePlaceholderList.add('jsonb(?)');
          } else {
            updatePlaceholderList.add('?');
          }
        }
        final updatePlaceholders = updatePlaceholderList.join(', ');

        // INSERT values params
        params.add(change.rowId);
        for (final value in filteredData.values) {
          if (value is Map || value is List) {
            params.add(jsonEncode(value));
          } else if (value is bool) {
            params.add(value ? '1' : '0');
          } else {
            params.add(value?.toString());
          }
        }

        // ON CONFLICT UPDATE params
        final updateSetClauses = <String>[];
        for (final entry in filteredData.entries) {
          if (entry.value is Map || entry.value is List) {
            final rhs = _isJsonbColumn(colTypes, entry.key) ? 'jsonb(?)' : '?';
            updateSetClauses.add('${_quoteId(entry.key)} = $rhs');
            params.add(jsonEncode(entry.value));
          } else if (entry.value is bool) {
            updateSetClauses.add('${_quoteId(entry.key)} = ?');
            params.add(entry.value ? '1' : '0');
          } else {
            updateSetClauses.add('${_quoteId(entry.key)} = ?');
            params.add(entry.value?.toString());
          }
        }

        if (filteredData.isEmpty) {
          final ignoreSql = 'INSERT OR IGNORE INTO $qt ("id") VALUES (?)';
          return (sql: ignoreSql, params: [change.rowId]);
        }
        final upsertSql = 'INSERT INTO $qt ($updateColumns) VALUES ($updatePlaceholders) '
            'ON CONFLICT("id") DO UPDATE SET ${updateSetClauses.join(', ')}';
        return (sql: upsertSql, params: params);

      default:
        throw ArgumentError('Unsupported operation for parameterized query: ${change.operation}');
    }
  }

  /// Format a value for SQL
  String _formatSqlValue(dynamic value, {bool useJsonb = true}) {
    if (value == null) {
      return 'null';
    } else if (value is String) {
      return "'${_escapeSql(value)}'";
    } else if (value is bool) {
      return value ? '1' : '0';
    } else if (value is num) {
      return value.toString();
    } else if (value is Map || value is List) {
      final jsonString = jsonEncode(value);
      if (useJsonb) {
        return "jsonb('${_escapeSql(jsonString)}')";
      }
      return "'${_escapeSql(jsonString)}'";
    } else {
      return value.toString();
    }
  }

  /// Quote a SQL identifier (table or column name) to prevent SQL injection.
  String _quoteId(String name) => '"${name.replaceAll('"', '""')}"';

  /// Escape single quotes in SQL strings
  String _escapeSql(String value) {
    return value.replaceAll("'", "''");
  }

  /// Build a SELECT clause for repair that wraps JSONB/BLOB columns with json().
  /// Avoids SELECT * which triggers binary-data warnings for BLOB columns.
  Future<String> _buildRepairSelectSql(String table) async {
    final qt = _quoteId(table);
    final pragmaResult = await _db!.read('PRAGMA table_info($qt)');
    if (pragmaResult.isEmpty) return 'SELECT * FROM $qt';
    final columns = pragmaResult.map((row) {
      final colName = row['name'] as String;
      final colType = (row['type'] as String? ?? '').toUpperCase();
      if (colName == 'row_hash') return null;
      final qc = _quoteId(colName);
      // Wrap BLOB/JSONB columns with json() to avoid binary data warnings
      if (colType.contains('BLOB') || colType.contains('JSONB')) {
        return 'json($qc) as $qc';
      }
      return qc;
    }).where((c) => c != null).join(', ');
    return 'SELECT $columns FROM $qt';
  }

  /// Stream snapshot of tables from server
  ///
  /// Supports incremental sync by querying max seqnum from local tables.
  /// Supports custom ordering via [orderBy] and [orderDesc] parameters.
  ///
  /// Example:
  /// ```dart
  /// // Full sync (all data)
  /// await syncClient.streamSnapshot(['users', 'journal_entries']);
  ///
  /// // Incremental sync (only changes since last sync)
  /// await syncClient.streamSnapshot(['users', 'journal_entries'], incremental: true);
  ///
  /// // With custom ordering (newest first)
  /// await syncClient.streamSnapshot(['videos'], orderBy: 'created_at', orderDesc: true);
  ///
  /// // With scope filtering (demand-driven sync)
  /// await syncClient.streamSnapshot(['stages_weeks'], scope: 'program', scopeId: 'abc123');
  /// ```
  @Deprecated(
    'Use the routine sync path (syncUnified), which pulls via `sync` and, with '
    'SyncChannel.activeScopes set, fans out one scoped pull per active scope. '
    'streamSnapshot is the legacy scope route and is not maintained for scoped '
    'sync. Will be removed in a future release.',
  )
  Future<void> streamSnapshot(
    List<String> tables, {
    bool incremental = false,
    String? channelTopic,
    bool waitForReconnect = true,
    String? orderBy,       // Column name like 'created_at', 'last_modified_ms', 'seqnum'
    bool orderDesc = true, // true = DESC, false = ASC (default descending)
    String? scope,         // Scope name for demand-driven sync (e.g., 'browse', 'program')
    String? scopeId,       // Parameter for parameterized scopes (e.g., programId)
  }) async {
    if (!_ws.isConnected) {
      if (waitForReconnect) {
        _logger.info('streamSnapshot: Not connected, waiting for reconnection...');
        await _waitForConnection();
      } else {
        throw Exception('Not connected to server');
      }
    }

    // Emit request event so UI can show which tables are being requested
    _snapshotRequestController.add(SnapshotRequestEvent(
      tables: tables,
      incremental: incremental,
    ));

    Map<String, int>? tableSeqnums;

    if (incremental) {
      tableSeqnums = await _getPerTableSeqnums(tables);
      _logger.info('Requesting incremental snapshot with per-table seqnums: $tableSeqnums, orderBy: $orderBy, orderDesc: $orderDesc');
    } else {
      _logger.info('Requesting full snapshot, orderBy: $orderBy, orderDesc: $orderDesc');
    }

    final payload = {
      'tables': tables,
      if (tableSeqnums != null) 'table_seqnums': tableSeqnums,
      if (orderBy != null) 'order_by': orderBy,
      if (orderBy != null) 'order_desc': orderDesc,
      if (scope != null) 'scope': scope,
      if (scopeId != null) 'scope_id': scopeId,
    };

    await _ws.sendRaw('stream_snapshot', payload, channelTopic: channelTopic);
  }

  /// Sync a specific scope on demand.
  ///
  /// Deduplicates by scope key — calling this multiple times with the same
  /// scope/parameter will only trigger the sync once.
  ///
  /// Example:
  /// ```dart
  /// // Sync browse scope
  /// await syncClient.syncScope(SyncScopes.browse);
  ///
  /// // Sync parameterized scope
  /// await syncClient.syncScope(SyncScopes.program('abc123'));
  /// ```
  Future<void> syncScope({
    required String name,
    required List<String> tables,
    String? parameter,
    String? parameterKey,
    String? channelTopic,
  }) async {
    final scopeKey = parameter != null ? '$name:$parameter' : name;

    if (_syncedScopes.contains(scopeKey)) {
      _logger.info('Scope "$scopeKey" already synced, skipping');
      return;
    }

    _syncedScopes.add(scopeKey);
    _logger.info('Syncing scope "$scopeKey" with tables: $tables');

    await streamSnapshot(
      tables,
      incremental: true,
      scope: name,
      scopeId: parameter,
      channelTopic: channelTopic,
    );
  }

  /// Reset synced scope tracking (e.g. on reconnection).
  void resetSyncedScopes() {
    _syncedScopes.clear();
  }

  /// Get the max seqnum for each table separately
  /// Returns a map of table name to its max seqnum
  Future<Map<String, int>> _getPerTableSeqnums(List<String> tables) async {
    final result = <String, int>{};

    for (final table in tables) {
      result[table] = await _getMaxSeqnumFromTable(table);
    }

    return result;
  }

  /// Reset the `seqnum` column to 0 on every row of the given tables so the
  /// next sync treats them as needing a full pull (`MAX(seqnum) → 0`, server
  /// ships `WHERE seqnum > 0` → everything).
  ///
  /// Use this after an event that changes the user's access claims (e.g. a
  /// subscription purchase): combined with a fresh-JWT reconnect, the
  /// server re-runs `sanitize_row` against the new claims and the affected
  /// tables come back unstripped on the next autosync.
  ///
  /// Resumability requires the server to stream rows in `seqnum ASC` order
  /// (see `apply_seqnum_filter/2` in sync_server). Without ordered pagination,
  /// an interrupted pull leaves permanent gaps and the override should be
  /// modeled as a separate flag instead.
  ///
  /// Tables without a `seqnum` column are skipped silently — those tables
  /// don't participate in seqnum-based sync anyway.
  ///
  /// Why 0 and not NULL: if the local SQLite schema declares `seqnum` as
  /// `NOT NULL` (the server's Postgres schema does), `UPDATE … = NULL`
  /// throws a constraint violation, the catch below logs it at `fine`
  /// level (typically below the consumer's default log level), and the
  /// nulling silently does nothing — leaving callers convinced they've
  /// armed a re-pull when they haven't.
  Future<void> nullOutSeqnums(List<String> tables) async {
    if (_db == null) {
      _logger.warning('nullOutSeqnums: database not open, skipping');
      return;
    }
    for (final table in tables) {
      try {
        await _db!.exec('UPDATE ${_quoteId(table)} SET "seqnum" = 0');
        _logger.info('nullOutSeqnums: reset seqnums on $table');
      } catch (e) {
        _logger.warning('nullOutSeqnums: failed on $table (likely no seqnum column): $e');
      }
    }
    // Also clear stored unscoped cursors in _synclib_cursors so the next
    // syncUnified() actually pulls from seqnum 0 instead of using the stale
    // cursor from before the entitlement/claim change.
    if (_scopeCursors != null && tables.isNotEmpty) {
      try {
        await _scopeCursors!.clearForTables(tables);
        // Also clear active scope cursors for any scoped channel covering these
        // tables so post-purchase / entitlement re-syncs re-pull scoped rows.
        final tableSet = tables.toSet();
        for (final ch in config.channels) {
          final active = _activeScopesFor(ch);
          if (active == null) continue;
          if (!ch.allTableNames.any(tableSet.contains)) continue;
          for (final scopeId in active) {
            await _scopeCursors!.remove(scopeId);
          }
        }
      } catch (e) {
        _logger.warning('nullOutSeqnums: failed to clear _synclib_cursors: $e');
      }
    }
  }

  /// Query the max seqnum from a local SQLite table
  Future<int> _getMaxSeqnumFromTable(String table) async {
    try {
      final result = await _db!.read('SELECT MAX("seqnum") as max_seqnum FROM ${_quoteId(table)}');

      if (result.isEmpty) {
        return 0;
      }

      final maxSeqnum = result.first['max_seqnum'];
      if (maxSeqnum == null) {
        return 0;
      }

      return maxSeqnum is int ? maxSeqnum : int.parse(maxSeqnum.toString());
    } catch (e) {
      _logger.warning('Failed to get max seqnum for table $table: $e');
      return 0;
    }
  }

  /// Fetch a full row from the server (including JSONB fields)
  ///
  /// Example:
  /// ```dart
  /// final user = await syncClient.fetchRow('users', 'user123');
  /// _logger.info(user['document']); // Access JSONB field
  /// ```
  Future<Map<String, dynamic>> fetchRow(String table, String rowId) async {
    final response = await sendMessage('fetch_row', {
      'table': table,
      'row_id': rowId,
    });
    return response['row'] as Map<String, dynamic>;
  }

  /// Send a custom message to the server and wait for reply
  ///
  /// Example:
  /// ```dart
  /// final response = await syncClient.sendMessage('fetch_row', {
  ///   'table': 'users',
  ///   'row_id': 'user123',
  /// });
  /// ```
  Future<Map<String, dynamic>> sendMessage(
    String event,
    Map<String, dynamic> payload,
    {String? channelTopic, bool waitForReconnect = true}
  ) async {
    // Gate on the requested channel specifically — see
    // [_waitForConnectionAndChannels] for why ANY-channel-joined isn't
    // sufficient when the caller pinned to a topic.
    final isReady = channelTopic == null
        ? _ws.hasJoinedChannel
        : _ws.hasJoinedChannelForTopic(channelTopic);
    if (!_ws.isConnected || !isReady) {
      if (waitForReconnect) {
        _logger.info(
          'sendMessage: ${channelTopic == null ? "Not connected or channel not joined" : "Channel \"$channelTopic\" not joined"}, waiting for reconnection...',
        );
        await _waitForConnectionAndChannels(topic: channelTopic);
      } else {
        throw Exception('Not connected to server');
      }
    }

    try {
      // Send the message and wait for response
      // The Phoenix library handles request/response matching automatically
      final response = await _ws.sendRaw(event, payload, channelTopic: channelTopic);
      return response;
    } catch (e) {
      // If channel was closed (e.g. network switch), reconnect and retry once
      if (waitForReconnect && e is StateError && e.message.contains('not joined')) {
        _logger.info('sendMessage: Channel closed, reconnecting and retrying $event...');
        await _waitForConnectionAndChannels(topic: channelTopic);
        final response = await _ws.sendRaw(event, payload, channelTopic: channelTopic);
        return response;
      }
      _logger.severe('Failed to send message: $e');
      rethrow;
    }
  }

  /// Send a conversation presence event (user_joined or user_left)
  ///
  /// Example:
  /// ```dart
  /// // Notify that user joined a conversation
  /// await syncClient.sendConversationPresence(
  ///   conversationId: 'tribe_123',
  ///   userId: 'user_456',
  ///   event: 'conversation:user_joined',
  /// );
  /// ```
  Future<void> sendConversationPresence({
    required String conversationId,
    required String userId,
    required String event, // 'conversation:user_joined' or 'conversation:user_left'
    String? channelTopic,
    bool waitForReconnect = true,
  }) async {
    if (!_ws.isConnected) {
      if (waitForReconnect) {
        _logger.info('sendConversationPresence: Not connected, waiting for reconnection...');
        await _waitForConnection();
      } else {
        throw Exception('Not connected to server');
      }
    }

    try {
      final payload = {
        'conversation_id': conversationId,
        'user_id': userId,
        'timestamp': DateTime.now().millisecondsSinceEpoch ~/ 1000,
      };

      await _ws.sendRaw(event, payload, channelTopic: channelTopic);
      _logger.info('Sent conversation presence event: $event for conversation $conversationId');
    } catch (e) {
      _logger.severe('Failed to send conversation presence: $e');
      rethrow;
    }
  }

  /// Get current connection state
  ConnectionState get connectionState => _ws.state;

  /// Stream of connection state changes
  Stream<ConnectionState> get stateChanges => _ws.stateChanges;

  /// Stream of remote changes as they are applied
  Stream<ChangeMessage> get remoteChanges => _remoteChangeController.stream;

  /// Stream of local writes as they land in SQLite. Mirrors [remoteChanges]
  /// on the local side — subscribers get one event per tracked row change
  /// BEFORE the sync-on-write debounce fires. Silent during bulk snapshot
  /// ingest (that path uses `beginBulkRemote`/`endBulkRemote` and never
  /// touches the per-row change controller) — subscribe to [snapshotBatches]
  /// for coverage of that path.
  ///
  /// Empty stream when the database isn't open yet.
  Stream<Change> get localChanges =>
      _db?.localChanges ?? const Stream<Change>.empty();

  // ==========================================================================
  // Per-table / per-row / per-parent subscription helpers.
  //
  // These are the primary shape for reactive UI queries. Each helper coalesces
  // all three emission paths (local writes, real-time remote broadcasts, bulk
  // snapshot batches) so a subscriber gets a single stream of "something in my
  // scope changed" events.
  //
  // Design notes:
  //   * SNAPSHOT batches carry table + row_count only (no per-row detail), so
  //     they ALWAYS fire on row-scoped and parent-scoped helpers too. A stray
  //     refresh() is cheap; missing an update is not.
  //   * PARENT-scoped filtering parses `Change.data` (JSON string) for local
  //     writes and reads `ChangeMessage.data` (Map) for remotes. DELETES with
  //     null data always fire — we can't tell if the deleted row belonged to
  //     this parent without the row data.
  //   * Callers that need dedup/coalescing across bursts should debounce on
  //     their end; these primitives are intentionally low-level.
  // ==========================================================================

  /// Local write events filtered to a single table.
  Stream<Change> localChangesFor(String table) =>
      localChanges.where((c) => c.tableName == table);

  /// Real-time remote change events filtered to a single table.
  Stream<ChangeMessage> remoteChangesFor(String table) =>
      remoteChanges.where((c) => c.table == table);

  /// Snapshot batch events filtered to a single table.
  Stream<SnapshotBatchEvent> snapshotBatchesFor(String table) =>
      snapshotBatches.where((e) => e.table == table);

  /// Subscribe to ANY change on a table — local write, real-time broadcast,
  /// or bulk snapshot batch. Returns a cancel function.
  ///
  /// Use for "collection notifier" cases where the notifier holds no scope
  /// narrower than the whole table (e.g. "all workouts I can see").
  void Function() onTableChange(String table, void Function() callback) {
    final localSub = localChangesFor(table).listen((_) => callback());
    final remoteSub = remoteChangesFor(table).listen((_) => callback());
    final batchSub = snapshotBatchesFor(table).listen((_) => callback());
    return () {
      localSub.cancel();
      remoteSub.cancel();
      batchSub.cancel();
    };
  }

  /// Subscribe to changes for a specific row (identified by its SQLite id).
  /// Use for "single document notifier" cases where the id is known up front.
  ///
  /// Snapshot batches carry no per-row detail so they always fire.
  void Function() onRowChange(String table, String rowId, void Function() callback) {
    final localSub = localChangesFor(table)
        .where((c) => c.rowId == rowId)
        .listen((_) => callback());
    final remoteSub = remoteChangesFor(table)
        .where((c) => c.rowId == rowId)
        .listen((_) => callback());
    final batchSub = snapshotBatchesFor(table).listen((_) => callback());
    return () {
      localSub.cancel();
      remoteSub.cancel();
      batchSub.cancel();
    };
  }

  /// Subscribe to changes scoped to a `parent_id`. Use for subcollection
  /// notifiers watching all children under a specific parent — child ids
  /// aren't known up front, so [onRowChange] can't be used.
  ///
  /// How the filter works:
  ///   * LOCAL writes: `Change.data` is the merged document as a JSON string.
  ///     Parsed and compared.
  ///   * REMOTE single broadcasts: `ChangeMessage.data` is already a Map.
  ///   * SNAPSHOT batches: no row detail, always fire.
  ///   * DELETES with null data: always fire.
  void Function() onParentChange(String table, String parentId, void Function() callback) {
    bool localMatches(Change c) {
      final d = c.data;
      if (d == null) return true;
      try {
        final parsed = jsonDecode(d);
        return parsed is Map && parsed['parent_id'] == parentId;
      } catch (_) {
        return true;
      }
    }

    bool remoteMatches(ChangeMessage c) {
      final d = c.data;
      if (d == null) return true;
      return d['parent_id'] == parentId;
    }

    final localSub = localChangesFor(table).where(localMatches).listen((_) => callback());
    final remoteSub = remoteChangesFor(table).where(remoteMatches).listen((_) => callback());
    final batchSub = snapshotBatchesFor(table).listen((_) => callback());
    return () {
      localSub.cancel();
      remoteSub.cancel();
      batchSub.cancel();
    };
  }

  /// Stream of snapshot complete events (emits streamId and channelId when snapshot finishes)
  Stream<SnapshotCompleteEvent> get snapshotComplete => _snapshotCompleteController.stream;

  /// Stream of snapshot batch events (emits table name and row count as each batch is processed)
  /// Use this to show loading progress in the UI
  Stream<SnapshotBatchEvent> get snapshotBatches => _snapshotBatchController.stream;

  /// Stream of snapshot request events (emits when snapshot is requested with list of tables)
  /// Use this to show which tables will be loaded, even for incremental syncs with no batches
  Stream<SnapshotRequestEvent> get snapshotRequests => _snapshotRequestController.stream;

  /// Stream of job update events (from ECS tasks via webhook)
  Stream<JobUpdateMessage> get jobUpdates => _jobUpdateController.stream;

  /// Stream of livestream events (started/stopped notifications)
  Stream<LivestreamMessage> get livestreamEvents => _livestreamController.stream;

  /// Stream of conversation events (user presence, message notifications, online count)
  Stream<ConversationMessage> get conversationEvents => _conversationController.stream;

  /// Stream of presence events (video/livestream viewer updates)
  Stream<PresenceMessage> get presenceEvents => _presenceController.stream;

  /// Stream of feed status events (new videos, online count)
  Stream<FeedStatusMessage> get feedStatusEvents => _feedStatusController.stream;

  /// Stream of interaction events (likes, comments, comment likes)
  Stream<InteractionMessage> get interactionEvents => _interactionController.stream;

  /// Stream of direct stream events (participant changes, segment availability)
  Stream<DirectStreamMessage> get directStreamEvents => _directStreamController.stream;

  /// Stream of sync ready state changes
  /// Listen to this to know when the client is ready to stream snapshots
  /// States: waitingForHello -> applyingMigrations -> ready
  Stream<SyncReadyState> get syncReadyState => _syncReadyStateController.stream;

  /// Get current sync ready state
  SyncReadyState get readyState => _readyState;

  /// Stream of auto-sync events
  /// Emitted when stale tables are detected and auto-sync starts, completes, or fails.
  /// Contains both the discovery (what's stale) and progress (syncing/completed).
  Stream<AutoSyncEvent> get autoSyncEvents => _autoSyncController.stream;

  /// Stream of Merkle verification events
  /// Emitted when background Merkle verification completes, especially if repairs occurred.
  /// Subscribe to this to invalidate caches/refs when data was repaired.
  Stream<MerkleVerificationEvent> get merkleVerificationEvents => _merkleVerificationController.stream;

  /// Per-channel sync states (read-only view)
  Map<String, ChannelSyncState> get channelStates => Map.unmodifiable(_channelStates);

  /// Current auto-sync state (derived from channel states)
  /// Returns syncing if ANY channel is syncing, idle otherwise
  AutoSyncState get autoSyncState {
    if (_channelStates.values.any((c) => c.autoSyncInProgress)) {
      return AutoSyncState.syncing;
    }
    if (_channelStates.values.any((c) => c.autoSyncComplete)) {
      return AutoSyncState.completed;
    }
    return AutoSyncState.idle;
  }

  /// Whether ANY channel is currently auto-syncing
  bool get isAutoSyncing => _channelStates.values.any((c) => c.autoSyncInProgress);

  /// Whether ALL channels have completed their initial sync (or had no stale tables)
  bool get allChannelsSynced => _channelStates.isNotEmpty &&
      _channelStates.values.every((c) => c.isReady);

  /// Wait for ALL channels to complete their auto-sync
  /// Returns immediately if no channels are syncing.
  /// Throws if any auto-sync fails.
  Future<void> waitForAutoSyncComplete() async {
    final pendingCompleters = _channelStates.values
        .where((c) => c.completer != null && !c.completer!.isCompleted)
        .map((c) => c.completer!.future)
        .toList();

    if (pendingCompleters.isEmpty) {
      return;
    }

    await Future.wait(pendingCompleters);
  }

  /// Check if client is ready to stream snapshots
  /// Returns true only when state is SyncReadyState.ready AND all channels are synced.
  /// Use this to gate UI rendering until initial data is loaded.
  bool get isReady => _readyState == SyncReadyState.ready && allChannelsSynced;

  // ==========================================================================
  // MERKLE TREE INTEGRITY VERIFICATION
  // ==========================================================================

  /// Check if Merkle verification is needed based on staleness.
  /// Called at the end of syncUnified to run verification if interval has elapsed.
  Future<void> _checkMerkleVerification() async {
    // Determine if any tables are configured for verification
    final hasChannels = config.channels.any((c) => c.tables.isNotEmpty);

    if (config.merkleVerifyInterval == null || !hasChannels) {
      return;
    }

    try {
      final now = DateTime.now().millisecondsSinceEpoch;

      // Ensure metadata table exists (for merkle verification tracking)
      await _db!.exec('''
        CREATE TABLE IF NOT EXISTS _synclib_metadata (
          key TEXT PRIMARY KEY,
          value TEXT NOT NULL
        )
      ''');

      // Read last verified timestamp from metadata
      final results = await _db!.read(
        "SELECT value FROM _synclib_metadata WHERE key = 'merkle_last_verified'"
      );
      int lastVerified = 0;
      if (results.isNotEmpty) {
        final value = results.first['value'];
        if (value is int) {
          lastVerified = value;
        } else if (value is String) {
          lastVerified = int.tryParse(value) ?? 0;
        }
      }

      // On first run (no timestamp), skip verification but set the timestamp.
      // Seqnum-based sync is sufficient for initial population.
      if (lastVerified == 0) {
        _logger.info('Merkle verification: first run - skipping, setting initial timestamp');
        await _db!.exec(
          "INSERT OR REPLACE INTO _synclib_metadata (key, value) VALUES ('merkle_last_verified', '$now')"
        );
        return;
      }

      final intervalMs = config.merkleVerifyInterval!.inMilliseconds;
      if (now - lastVerified < intervalMs) {
        _logger.info('Merkle verification not needed (last: ${DateTime.fromMillisecondsSinceEpoch(lastVerified)})');
        return;
      }

      _logger.info('Running Merkle verification (last: ${DateTime.fromMillisecondsSinceEpoch(lastVerified)})');

      final blockSize = _serverMerkleBlockSize ?? _defaultMerkleBlockSize;
      final allRepairedTables = <String>[];

      final allChannelsOk = await _merkleVerifyFromChannels(
        config.channels, blockSize, allRepairedTables);

      // Only mark the verification as complete (and skip for the next
      // interval window) when every channel ran cleanly. A timeout or
      // thrown error on any channel previously updated the timestamp
      // silently — flaky network on day 10 → another full interval before
      // retry. Now: incomplete runs leave the timestamp untouched and
      // merkle will retry on the next sync.
      if (allChannelsOk) {
        await _db!.exec(
          "INSERT OR REPLACE INTO _synclib_metadata (key, value) VALUES ('merkle_last_verified', '$now')"
        );

        if (allRepairedTables.isNotEmpty) {
          _logger.info('Merkle verification repaired tables: ${allRepairedTables.join(', ')}');
        } else {
          _logger.info('Merkle verification: all tables match');
        }
      } else {
        _logger.warning(
            'Merkle verification incomplete (one or more channels failed root verification or a repair); '
            'leaving last_verified at ${DateTime.fromMillisecondsSinceEpoch(lastVerified)} so the next sync retries.');
      }

      // Emit event so clients can invalidate caches if repairs occurred.
      // Emitted regardless of allChannelsOk because partial repairs may
      // still have happened and consumers should refresh.
      _merkleVerificationController.add(MerkleVerificationEvent(
        repairedTables: allRepairedTables,
        incomplete: !allChannelsOk,
      ));
    } catch (e) {
      _logger.warning('Merkle verification failed: $e');
      // Don't rethrow - verification failure shouldn't break sync
    }
  }

  /// Merkle verification using the new channels config.
  /// Verifies all tables per channel, then dispatches repair by direction.
  ///
  /// Tables that appear on multiple channels are only verified on the first
  /// channel (typically the tribe/pull channel with the widest server scope).
  /// This avoids false mismatches where the client has rows from a wider
  /// channel that don't exist in the narrower channel's server scope.
  /// Returns true when every channel ran root verification AND every
  /// reported mismatch was repaired without error. Returns false if any
  /// channel timed out, errored on root verification, or had a repair
  /// failure — `_checkMerkleVerification` reads this to decide whether
  /// to advance the `merkle_last_verified` timestamp.
  Future<bool> _merkleVerifyFromChannels(
    List<SyncChannel> channels,
    int blockSize,
    List<String> allRepairedTables,
  ) async {
    final verifiedTables = <String>{};
    bool allOk = true;

    for (final channel in channels) {
      if (channel.tables.isEmpty) continue;
      // Scoped channels intentionally hold only a subset of the table's rows
      // locally (the active/visited scopes), so whole-table Merkle verification
      // would always mismatch and pull every other scope from the server.
      if (_activeScopesFor(channel) != null) {
        _logger.fine('Skipping whole-table Merkle on scoped channel ${channel.topic}');
        continue;
      }

      // Skip tables already verified on a previous (wider-scope) channel.
      final allTables = channel.allTableNames
          .where((t) => !verifiedTables.contains(t))
          .toList();
      if (allTables.isEmpty) continue;
      verifiedTables.addAll(allTables);

      _logger.fine('Merkle verification on ${channel.topic}: ${allTables.join(', ')}');

      // 1. Verify root hashes — wrap in timeout so a slow server response
      //    doesn't block the entire sync for 10s+. On timeout/error, mark
      //    the run as incomplete (allOk = false) so the caller doesn't
      //    advance the last_verified timestamp.
      List<MerkleMismatch> mismatches;
      try {
        mismatches = await _verifyRoots(
          tables: allTables,
          blockSize: blockSize,
          channelTopic: channel.topic,
          hashColumns: _serverHashColumns,
        ).timeout(const Duration(seconds: 8), onTimeout: () {
          throw TimeoutException(
              'Merkle root verification timed out on ${channel.topic}');
        });
      } catch (e) {
        _logger.warning('Merkle root verification failed on ${channel.topic}: $e');
        allOk = false;
        continue;
      }

      // 2. For each mismatch, repair using the appropriate direction.
      //    Each table repair is independently try-caught so one failure
      //    doesn't skip the rest. However, if the channel enters errored
      //    state (e.g. from a timeout), bail out — all subsequent pushes
      //    will fail immediately.
      for (final mismatch in mismatches) {
        // Fixed during verification (ghost rows dropped); nothing to repair.
        if (mismatch.resolved) {
          allRepairedTables.add(mismatch.table);
          continue;
        }

        // Check connection health before attempting repair
        if (!_ws.isConnected) {
          _logger.warning('Merkle repair: connection lost, skipping remaining repairs on ${channel.topic}');
          allOk = false;
          break;
        }

        final tableName = mismatch.table;
        final syncTable = channel.tables
            .where((t) => t.name == tableName)
            .firstOrNull;
        final direction = syncTable != null
            ? channel.directionFor(syncTable)
            : channel.defaultDirection;

        _logger.info('Merkle repair: $tableName on ${channel.topic} direction=${direction.name}');

        try {
          switch (direction) {
            case RepairDirection.pull:
              await _repairTablePull(tableName, blockSize, channelTopic: channel.topic, hashColumns: _serverHashColumns, scopedRowIds: mismatch.rowIds, serverRootHash: mismatch.serverRootHash);
              break;
            case RepairDirection.push:
              await _repairTablePush(tableName, blockSize, channelTopic: channel.topic, hashColumns: _serverHashColumns, scopedRowIds: mismatch.rowIds);
              break;
            case RepairDirection.lww:
              await _repairTableLww(tableName, blockSize, channelTopic: channel.topic, hashColumns: _serverHashColumns, scopedRowIds: mismatch.rowIds);
              break;
          }
          allRepairedTables.add(tableName);
        } catch (e) {
          final msg = e.toString();
          if (msg.contains('errored channel') || msg.contains('ChannelTimeout')) {
            _logger.warning('Merkle repair: channel errored on $tableName, skipping remaining repairs on ${channel.topic}');
            allOk = false;
            break;
          }
          _logger.warning('Merkle repair failed for $tableName on ${channel.topic}: $e — skipping');
          allOk = false;
        }
      }
    }
    return allOk;
  }

  /// Verify data integrity using Merkle trees.
  ///
  /// Compares local Merkle roots against server and repairs any mismatched blocks.
  /// This is a consistency audit that catches:
  /// - Data corruption during development
  /// - Seqnum drift from manual database edits
  /// - Missed changes from network issues
  /// - Any state where seqnums match but data differs
  ///
  /// Returns list of tables that were repaired. Empty list means all tables matched.
  ///
  /// Example:
  /// ```dart
  /// final repairedTables = await syncClient.verifyIntegrity(
  ///   tables: ['users', 'workouts'],
  ///   blockSize: 100,
  /// );
  /// if (repairedTables.isNotEmpty) {
  ///   print('Repaired tables: $repairedTables');
  /// }
  /// ```
  /// Compare local Merkle roots against server and return mismatches.
  /// This is the shared root-verification step used by both the new channels
  /// config path and the legacy verifyIntegrity path.
  Future<List<MerkleMismatch>> _verifyRoots({
    required List<String> tables,
    required int blockSize,
    String? channelTopic,
    List<String>? hashColumns,
  }) async {
    if (!_ws.isConnected) {
      throw StateError('Not connected to server');
    }

    // Compute local Merkle roots
    final tableHashes = <String, MerkleTableInfo>{};
    final failed = <String>[];
    for (final table in tables) {
      try {
        final merkleInfo = await _merkle!.merkleRoot(table, blockSize: blockSize, hashColumns: hashColumns);
        tableHashes[table] = MerkleTableInfo(
          rootHash: merkleInfo.rootHash,
          blockCount: merkleInfo.blockCount,
          rowCount: merkleInfo.rowCount,
        );
        final hashPreview = merkleInfo.rootHash.length >= 16
            ? '${merkleInfo.rootHash.substring(0, 16)}...'
            : merkleInfo.rootHash.isEmpty ? '(empty)' : merkleInfo.rootHash;
        _logger.fine('verifyRoots: $table - root=$hashPreview, '
            'blocks=${merkleInfo.blockCount}, rows=${merkleInfo.rowCount}');
      } catch (e) {
        _logger.warning('verifyRoots: Failed to compute Merkle root for $table: $e');
        failed.add(table);
      }
    }

    // A table left out is a table not verified; reporting nothing about it
    // read as "all tables match" and advanced the verification timestamp.
    if (failed.isNotEmpty) {
      throw StateError('Could not compute merkle roots for: ${failed.join(', ')}');
    }

    if (tableHashes.isEmpty) return [];

    // Send verification request to server
    final payload = <String, dynamic>{
      'table_hashes': tableHashes.map((table, info) => MapEntry(table, {
        'root_hash': info.rootHash,
        'block_count': info.blockCount,
        'row_count': info.rowCount,
      })),
      'block_size': blockSize,
    };

    final responseMap = await _ws.sendRaw('merkle_verify', payload, channelTopic: channelTopic);
    final response = MerkleVerifyResponse.fromMap(responseMap);

    if (response.isOk) {
      return [];
    }

    // Recheck mismatches with server-provided row_ids scoping.
    // The initial check may mismatch because the client has rows from multiple
    // channels (e.g. users from both user + tribe channels). Re-compute using
    // only the server's scoped row_ids — if they now match, it's a false alarm.
    final realMismatches = <MerkleMismatch>[];
    for (final MerkleMismatch mismatch in response.mismatches ?? []) {
      // Rows the server deleted that this client still holds (it missed the
      // tombstone): the tombstone wins, so drop them before rechecking.
      final ghosts = await _localLiveIds(mismatch.table, mismatch.deletedRowIds);
      if (ghosts.isNotEmpty) {
        _logger.info('verifyRoots: ${mismatch.table} dropping ${ghosts.length} rows deleted on the server');
        await _deleteLocalRows(mismatch.table, ghosts);
      }

      if (mismatch.rowIds != null && mismatch.rowIds!.isEmpty && ghosts.isEmpty) {
        // Server has 0 rows in scope for this table on this channel.
        // Client data is from another channel — not a real mismatch.
        _logger.info('verifyRoots: ${mismatch.table} - server has 0 scoped rows, '
            'client data is from another channel (false alarm)');
        continue;
      }
      if (mismatch.rowIds != null) {
        try {
          final scopedInfo = await _merkle!.merkleRoot(
            mismatch.table,
            blockSize: blockSize,
            hashColumns: hashColumns,
            scopedRowIds: mismatch.rowIds,
          );
          if (scopedInfo.rootHash == mismatch.serverRootHash) {
            _logger.info('verifyRoots: ${mismatch.table} matches after scoping '
                '(${scopedInfo.rowCount} scoped rows vs ${tableHashes[mismatch.table]?.rowCount} total)');
            // Matches now. If ghosts were dropped that was the repair;
            // otherwise the extra rows belong to another channel.
            if (ghosts.isNotEmpty) realMismatches.add(mismatch.asResolved());
            continue;
          }
        } catch (e) {
          _logger.warning('verifyRoots: scoped recheck failed for ${mismatch.table}: $e');
        }
      }
      realMismatches.add(mismatch);
    }

    return realMismatches;
  }

  Future<List<String>> verifyIntegrity({
    List<String>? tables,
    int blockSize = 100,
    String? channelTopic,
  }) async {
    if (!_ws.isConnected) {
      _logger.warning('verifyIntegrity: Not connected');
      throw StateError('Not connected to server');
    }

    final tablesToVerify = tables ?? _allSyncTables;
    if (tablesToVerify.isEmpty) {
      _logger.warning('verifyIntegrity: No tables specified');
      return [];
    }

    _logger.info('verifyIntegrity: Starting integrity check for ${tablesToVerify.length} tables');

    // 1. Compute local Merkle roots for each table
    final tableHashes = <String, MerkleTableInfo>{};
    for (final table in tablesToVerify) {
      try {
        final merkleInfo = await _merkle!.merkleRoot(table, blockSize: blockSize);
        tableHashes[table] = MerkleTableInfo(
          rootHash: merkleInfo.rootHash,
          blockCount: merkleInfo.blockCount,
          rowCount: merkleInfo.rowCount,
        );
        final hashPreview = merkleInfo.rootHash.length >= 16
            ? '${merkleInfo.rootHash.substring(0, 16)}...'
            : merkleInfo.rootHash.isEmpty ? '(empty)' : merkleInfo.rootHash;
        _logger.fine('verifyIntegrity: $table - root=$hashPreview, '
            'blocks=${merkleInfo.blockCount}, rows=${merkleInfo.rowCount}');
      } catch (e) {
        _logger.warning('verifyIntegrity: Failed to compute Merkle root for $table: $e');
        // Skip tables that fail - they may not exist or have no id column
      }
    }

    if (tableHashes.isEmpty) {
      _logger.warning('verifyIntegrity: No valid tables to verify (merkle methods may not be implemented)');
      throw StateError('No valid tables to verify - merkleRoot() may not be implemented on database');
    }

    // 2. Send verification request to server
    // Build payload matching MerkleVerifyMessage structure
    final payload = <String, dynamic>{
      'table_hashes': tableHashes.map((table, info) => MapEntry(table, {
        'root_hash': info.rootHash,
        'block_count': info.blockCount,
        'row_count': info.rowCount,
      })),
      'block_size': blockSize,
    };

    try {
      final responseMap = await _ws.sendRaw('merkle_verify', payload, channelTopic: channelTopic);
      _logger.fine('verifyIntegrity: Response received: $responseMap');
      final response = MerkleVerifyResponse.fromMap(responseMap);

      if (response.isOk) {
        _logger.info('verifyIntegrity: All tables verified OK');
        return [];
      }

      // 3. Handle mismatches - repair each table
      final repairedTables = <String>[];
      for (final mismatch in response.mismatches ?? []) {
        final localHash = tableHashes[mismatch.table]?.rootHash ?? '';
        final serverHash = mismatch.serverRootHash;
        final localPreview = localHash.length >= 16 ? '${localHash.substring(0, 16)}...' : localHash.isEmpty ? '(empty)' : localHash;
        final serverPreview = serverHash.length >= 16 ? '${serverHash.substring(0, 16)}...' : serverHash.isEmpty ? '(empty)' : serverHash;
        _logger.info('verifyIntegrity: Mismatch detected for ${mismatch.table} - '
            'local: $localPreview, server: $serverPreview');

        await _repairTablePull(
          mismatch.table,
          blockSize,
          channelTopic: channelTopic,
          scopedRowIds: mismatch.rowIds,
          serverRootHash: mismatch.serverRootHash,
        );
        repairedTables.add(mismatch.table);
      }

      _logger.info('verifyIntegrity: Repaired ${repairedTables.length} tables');
      return repairedTables;

    } catch (e, stack) {
      _logger.severe('verifyIntegrity: Error - $e', e, stack);
      rethrow;
    }
  }

  /// Repair a table by fetching differing rows/blocks from server (pull: server → client).
  ///
  /// Two-tier repair strategy:
  ///   1. **ID-set diff fast path** (when scopedRowIds is provided): compare
  ///      the server's full id list against local. If client is missing rows
  ///      OR has extras, fetch only the specific missing ids and delete the
  ///      extras. Then recheck the local scoped root against the server's —
  ///      if matched, we're done and skip block diff entirely.
  ///
  ///      This is the common bug shape: a previous seqnum-corruption bug
  ///      left N specific rows missing from local. Pre-fix, block-by-block
  ///      diff would mismatch on ~every block due to id-ordered alignment
  ///      cascade (one missing row shifts all subsequent blocks). Fetching
  ///      ~all blocks of a 5000-row table to recover 50 rows wastes
  ///      enormous bandwidth. ID-set diff fetches exactly those 50 rows.
  ///
  ///   2. **Block diff fallback** (existing behavior): when id sets match
  ///      but root still differs, the issue is *content drift* on existing
  ///      rows. Block alignment is now correct (no cascade), so only the
  ///      truly drifted blocks differ.
  Future<void> _repairTablePull(
    String table,
    int blockSize, {
    String? channelTopic,
    List<String>? hashColumns,
    List<String>? scopedRowIds,
    String? serverRootHash,
  }) async {
    try {
      // ----- Fast path: id-set diff -----
      if (scopedRowIds != null) {
        final localIds = await _merkle!.getAllRowIds(table);
        final scopedSet = scopedRowIds.toSet();
        final localSet = localIds.toSet();
        final missingFromLocal = scopedSet.difference(localSet).toList();
        final extraOnLocal = localSet.difference(scopedSet).toList();

        if (missingFromLocal.isNotEmpty || extraOnLocal.isNotEmpty) {
          _logger.info('verifyIntegrity: $table id-set diff: '
              '${missingFromLocal.length} missing locally, '
              '${extraOnLocal.length} extra locally');

          if (missingFromLocal.isNotEmpty) {
            await _fetchAndApplyRowsByIds(table, missingFromLocal, channelTopic: channelTopic);
          }
          if (extraOnLocal.isNotEmpty) {
            await _deleteLocalRows(table, extraOnLocal);
          }

          // Recheck scoped root locally — if it now matches the server's
          // we can skip block diff entirely (the common gap-only case).
          if (serverRootHash != null) {
            try {
              final reverifiedInfo = await _merkle!.merkleRoot(
                table,
                blockSize: blockSize,
                hashColumns: hashColumns,
                scopedRowIds: scopedRowIds,
              );
              if (reverifiedInfo.rootHash == serverRootHash) {
                _logger.info('verifyIntegrity: $table - id-set repair sufficient, '
                    'skipping block diff');
                return;
              }
              _logger.info('verifyIntegrity: $table - id-set repair done but root '
                  'still differs (content drift), proceeding to block diff');
            } catch (e) {
              _logger.warning('verifyIntegrity: $table - root recheck failed, '
                  'falling through to block diff: $e');
            }
          }
        }
      }

      // ----- Slow path: block-by-block diff (content drift) -----
      // Either no scopedRowIds (legacy path), or id sets match but content
      // differs. With sets aligned, block-diff is now correctly aligned and
      // only flags blocks with actual content differences.
      final blockHashes = await _merkle!.merkleBlockHashes(table, blockSize: blockSize, hashColumns: hashColumns, scopedRowIds: scopedRowIds);
      _logger.fine('verifyIntegrity: $table has ${blockHashes.length} blocks');

      final payload = <String, dynamic>{
        'table': table,
        'block_hashes': blockHashes,
        'block_size': blockSize,
      };

      final responseMap = await _ws.sendRaw('merkle_block_hashes', payload, channelTopic: channelTopic);
      final response = MerkleBlockHashesResponse.fromMap(responseMap);

      if (response.differingBlocks.isEmpty && scopedRowIds == null) {
        _logger.info('verifyIntegrity: $table - no differing blocks (hash collision resolved)');
        return;
      }

      if (response.differingBlocks.isNotEmpty) {
        _logger.info('verifyIntegrity: $table - ${response.differingBlocks.length} differing blocks: '
            '${response.differingBlocks}');

        for (final blockIndex in response.differingBlocks) {
          await _fetchAndApplyBlock(table, blockIndex, blockSize, channelTopic: channelTopic);
        }
      }

      // Legacy delete-out-of-scope pass — kept for the no-scopedRowIds
      // path (the new fast path above already handled extras when scoped).
      if (scopedRowIds != null && response.differingBlocks.isNotEmpty) {
        final allLocalIds = await _merkle!.getAllRowIds(table);
        final scopedSet = scopedRowIds.toSet();
        final outOfScope = allLocalIds.where((id) => !scopedSet.contains(id)).toList();
        if (outOfScope.isNotEmpty) {
          _logger.info('verifyIntegrity: $table - deleting ${outOfScope.length} out-of-scope rows');
          await _deleteLocalRows(table, outOfScope);
        }
      }

      _logger.info('verifyIntegrity: $table - repair complete');
    } catch (e) {
      _logger.severe('verifyIntegrity: Failed to repair $table: $e');
      rethrow;
    }
  }

  /// Fetch a specific list of rows from server by id and apply to local DB.
  /// Used by the id-set-diff fast path in `_repairTablePull` to heal gaps
  /// without paying the per-block alignment cascade cost.
  Future<void> _fetchAndApplyRowsByIds(
    String table,
    List<String> rowIds, {
    String? channelTopic,
  }) async {
    if (rowIds.isEmpty) return;

    // Chunk the request to avoid pathological message sizes for huge gaps.
    // 500 ids per request keeps payload well under the WS frame size cap.
    const chunkSize = 500;
    var applied = 0;
    for (var i = 0; i < rowIds.length; i += chunkSize) {
      final chunk = rowIds.sublist(i, i + chunkSize > rowIds.length ? rowIds.length : i + chunkSize);
      final payload = <String, dynamic>{
        'table': table,
        'row_ids': chunk,
      };

      final responseMap = await _ws.sendRaw('merkle_fetch_rows_by_id', payload, channelTopic: channelTopic);
      final rawRows = (responseMap['rows'] as List?) ?? [];
      final rows = rawRows.map((r) => Map<String, dynamic>.from(r as Map)).toList();

      _db!.beginBulkRemote();
      try {
        for (final row in rows) {
          final rowId = row['id']?.toString();
          if (rowId == null) continue;
          final change = ChangeMessage(
            table: table,
            // Use 'insert' — _generateSql for inserts produces INSERT OR
            // REPLACE on SQLite, which correctly handles either branch
            // (id new locally → insert; id already present → replace).
            operation: 'insert',
            rowId: rowId,
            data: row,
          );
          final sql = _generateSql(change);
          _db!.execBulkRemote(sql);
          applied++;
        }
        await _db!.endBulkRemote();
      } catch (e) {
        await _db!.endBulkRemote(rollback: true);
        rethrow;
      }
    }

    _logger.info('verifyIntegrity: $table - id-set repair applied $applied/${rowIds.length} rows');
  }

  /// Delete a specific list of local row ids. Used by repair paths that
  /// detect extras the server's scope doesn't include.
  /// Which of [ids] exist locally as live rows.
  Future<List<String>> _localLiveIds(String table, List<String> ids) async {
    final found = <String>[];
    for (var i = 0; i < ids.length; i += 500) {
      final chunk = ids
          .sublist(i, i + 500 > ids.length ? ids.length : i + 500)
          .map((id) => "'${id.replaceAll("'", "''")}'")
          .join(',');
      final rows = await _db!.read('SELECT id FROM "$table" WHERE deleted_at IS NULL AND id IN ($chunk)');
      for (final r in rows) {
        found.add(r['id'].toString());
      }
    }
    return found;
  }

  Future<void> _deleteLocalRows(String table, List<String> rowIds) async {
    if (rowIds.isEmpty) return;
    _db!.beginBulkRemote();
    try {
      for (final rowId in rowIds) {
        final change = ChangeMessage(
          table: table,
          operation: 'delete',
          rowId: rowId,
        );
        final sql = _generateSql(change);
        _db!.execBulkRemote(sql);
      }
      await _db!.endBulkRemote();
    } catch (e) {
      await _db!.endBulkRemote(rollback: true);
      rethrow;
    }
  }

  /// Fetch a block from server and apply to local database
  Future<void> _fetchAndApplyBlock(
    String table,
    int blockIndex,
    int blockSize, {
    String? channelTopic,
  }) async {
    final payload = <String, dynamic>{
      'table': table,
      'blocks': [blockIndex],
      'block_size': blockSize,
    };

    try {
      final responseMap = await _ws.sendRaw('merkle_fetch_blocks', payload, channelTopic: channelTopic);
      final response = MerkleFetchBlocksResponse.fromMap(responseMap);

      // Get existing row IDs in this block to detect deletions
      final existingRowIds = await _merkle!.getBlockRowIds(table, blockIndex, blockSize: blockSize);
      final serverRowIds = response.rows.map((r) => r['id']?.toString() ?? '').toSet();

      // Use bulk operations for efficiency (no individual logging)
      _db!.beginBulkRemote();
      var updatedCount = 0;
      var insertedCount = 0;
      var deletedCount = 0;

      try {
        // Apply each row from server (inserts or updates)
        for (final row in response.rows) {
          final rowId = row['id']?.toString();
          if (rowId == null) continue;

          final isUpdate = existingRowIds.contains(rowId);
          final change = ChangeMessage(
            table: table,
            operation: isUpdate ? 'update' : 'insert',
            rowId: rowId,
            data: row,
          );
          final sql = _generateSql(change);
          _db!.execBulkRemote(sql);
          if (isUpdate) {
            updatedCount++;
          } else {
            insertedCount++;
          }
        }

        // Delete rows that exist locally but not on server
        for (final localRowId in existingRowIds) {
          if (!serverRowIds.contains(localRowId)) {
            final change = ChangeMessage(
              table: table,
              operation: 'delete',
              rowId: localRowId,
            );
            final sql = _generateSql(change);
            _db!.execBulkRemote(sql);
            deletedCount++;
          }
        }

        await _db!.endBulkRemote();

        // row_hash is now server-authoritative — included in row data from server via _generateSql

        _logger.info('verifyIntegrity: $table block $blockIndex - applied ${response.rows.length} rows '
            '(updated: $updatedCount, inserted: $insertedCount, deleted: $deletedCount)');
      } catch (e) {
        await _db!.endBulkRemote(rollback: true);
        rethrow;
      }

    } catch (e) {
      _logger.severe('verifyIntegrity: Failed to fetch block $blockIndex for $table: $e');
      rethrow;
    }
  }

  /// Repair a table by pushing local rows to server (push: client → server).
  ///
  /// Used for user-owned tables where the client is authoritative.
  /// Server applies each row through its authorization checks.
  Future<void> _repairTablePush(
    String table,
    int blockSize, {
    String? channelTopic,
    List<String>? hashColumns,
    List<String>? scopedRowIds,
  }) async {
    // 1. Get block hashes and find differing blocks (same as pull)
    // When scopedRowIds is empty (server has 0 rows), compute over ALL local
    // rows so the server can identify which blocks the client needs to push.
    final effectiveScope = (scopedRowIds != null && scopedRowIds.isEmpty) ? null : scopedRowIds;
    final blockHashes = await _merkle!.merkleBlockHashes(table, blockSize: blockSize, hashColumns: hashColumns, scopedRowIds: effectiveScope);
    _logger.fine('repairPush: $table has ${blockHashes.length} blocks');

    final payload = <String, dynamic>{
      'table': table,
      'block_hashes': blockHashes,
      'block_size': blockSize,
    };

    try {
      final responseMap = await _ws.sendRaw('merkle_block_hashes', payload, channelTopic: channelTopic);
      final response = MerkleBlockHashesResponse.fromMap(responseMap);

      if (response.differingBlocks.isEmpty) {
        _logger.info('repairPush: $table - no differing blocks');
        return;
      }

      _logger.info('repairPush: $table - ${response.differingBlocks.length} differing blocks: '
          '${response.differingBlocks}');

      // 2. For each differing block, read local rows and push to server
      for (final blockIndex in response.differingBlocks) {
        await _pushBlockToServer(table, blockIndex, blockSize, channelTopic: channelTopic, scopedRowIds: scopedRowIds);
      }

      _logger.info('repairPush: $table - push repair complete');

    } catch (e) {
      _logger.severe('repairPush: Failed to repair $table: $e');
      rethrow;
    }
  }

  /// Read local rows for a block and push them to the server.
  Future<void> _pushBlockToServer(
    String table,
    int blockIndex,
    int blockSize, {
    String? channelTopic,
    List<String>? scopedRowIds,
  }) async {
    // Read local row IDs for this block
    final rowIds = await _merkle!.getBlockRowIds(table, blockIndex, blockSize: blockSize, scopedRowIds: scopedRowIds);

    // Build SELECT with json() for JSONB columns to avoid binary warnings
    final selectSql = await _buildRepairSelectSql(table);

    // Read full row data for each ID, skipping stripped rows (document IS NULL)
    final rows = <Map<String, dynamic>>[];
    for (final rowId in rowIds) {
      final rowData = await _db!.read(
        "$selectSql WHERE id = '${_escapeSql(rowId)}'"
      );
      if (rowData.isNotEmpty) {
        final row = rowData.first;
        // Skip stripped rows — client doesn't have the real content
        if (row.containsKey('document') && row['document'] == null) {
          _logger.fine('repairPush: skipping stripped row $table:$rowId');
          continue;
        }
        rows.add(row);
      }
    }

    // Push to server
    final payload = <String, dynamic>{
      'table': table,
      'block_index': blockIndex,
      'block_size': blockSize,
      'rows': rows,
      'client_row_ids': rowIds,
    };

    try {
      final responseMap = await _ws.sendRaw('merkle_push_blocks', payload, channelTopic: channelTopic);
      final response = MerklePushBlocksResponse.fromMap(responseMap);

      _logger.info('repairPush: $table block $blockIndex - '
          'applied: ${response.applied}, rejected: ${response.rejected}, deleted: ${response.deleted}');

      if (response.errors.isNotEmpty) {
        for (final error in response.errors) {
          _logger.warning('repairPush: $table block $blockIndex - error: $error');
        }
      }
    } catch (e) {
      _logger.severe('repairPush: Failed to push block $blockIndex for $table: $e');
      rethrow;
    }
  }

  /// Repair a table using last-write-wins (LWW) resolution.
  ///
  /// Sends local rows to server which compares last_modified_ms timestamps.
  /// Server returns rows where it wins (client should overwrite local data),
  /// and accepts rows where client wins.
  Future<void> _repairTableLww(
    String table,
    int blockSize, {
    String? channelTopic,
    List<String>? hashColumns,
    List<String>? scopedRowIds,
  }) async {
    // 1. Get block hashes and find differing blocks (same as pull/push)
    // When scopedRowIds is empty (server has 0 rows), compute over ALL local
    // rows so the server can identify which blocks differ.
    final effectiveScope = (scopedRowIds != null && scopedRowIds.isEmpty) ? null : scopedRowIds;
    final blockHashes = await _merkle!.merkleBlockHashes(table, blockSize: blockSize, hashColumns: hashColumns, scopedRowIds: effectiveScope);
    _logger.fine('repairLww: $table has ${blockHashes.length} blocks');

    final payload = <String, dynamic>{
      'table': table,
      'block_hashes': blockHashes,
      'block_size': blockSize,
    };

    try {
      final responseMap = await _ws.sendRaw('merkle_block_hashes', payload, channelTopic: channelTopic);
      final response = MerkleBlockHashesResponse.fromMap(responseMap);

      if (response.differingBlocks.isEmpty) {
        _logger.info('repairLww: $table - no differing blocks');
        return;
      }

      _logger.info('repairLww: $table - ${response.differingBlocks.length} differing blocks: '
          '${response.differingBlocks}');

      // 2. For each differing block, resolve via LWW
      for (final blockIndex in response.differingBlocks) {
        await _lwwResolveBlock(table, blockIndex, blockSize, channelTopic: channelTopic, scopedRowIds: scopedRowIds);
      }

      _logger.info('repairLww: $table - lww repair complete');

    } catch (e) {
      _logger.severe('repairLww: Failed to repair $table: $e');
      rethrow;
    }
  }

  /// Resolve a single block using last-write-wins.
  Future<void> _lwwResolveBlock(
    String table,
    int blockIndex,
    int blockSize, {
    String? channelTopic,
    List<String>? scopedRowIds,
  }) async {
    // Read local rows for this block
    final rowIds = await _merkle!.getBlockRowIds(table, blockIndex, blockSize: blockSize, scopedRowIds: scopedRowIds);
    final selectSql = await _buildRepairSelectSql(table);
    final localRows = <Map<String, dynamic>>[];
    for (final rowId in rowIds) {
      final rowData = await _db!.read(
        "$selectSql WHERE id = '${_escapeSql(rowId)}'"
      );
      if (rowData.isNotEmpty) {
        final row = rowData.first;
        // Skip stripped rows — client doesn't have the real content
        if (row.containsKey('document') && row['document'] == null) {
          _logger.fine('repairLww: skipping stripped row $table:$rowId');
          continue;
        }
        // base_row_hash: the server version this copy came from. The server
        // lets it win only if that is still the current version.
        final base = await _db!.read("SELECT row_hash FROM ${_quoteId(table)} WHERE id = '${_escapeSql(rowId)}'");
        localRows.add({...row, 'base_row_hash': base.isEmpty ? null : base.first['row_hash']});
      }
    }

    // Send to server for LWW resolution
    final payload = <String, dynamic>{
      'table': table,
      'block_index': blockIndex,
      'block_size': blockSize,
      'rows': localRows,
      'client_row_ids': rowIds,
    };

    try {
      final responseMap = await _ws.sendRaw('merkle_lww_blocks', payload, channelTopic: channelTopic);
      final response = MerkleLwwBlocksResponse.fromMap(responseMap);

      // Apply server-wins rows locally
      if (response.serverWins.isNotEmpty) {
        _db!.beginBulkRemote();
        try {
          for (final row in response.serverWins) {
            final rowId = row['id']?.toString();
            if (rowId == null) continue;

            // A tombstone (deleted on the server) removes the local copy, as
            // a pull does. Writing it back left the ghost in place.
            final isDelete = row['deleted_at'] != null;
            final existsLocally = rowIds.contains(rowId);
            final change = ChangeMessage(
              table: table,
              operation: isDelete ? 'delete' : existsLocally ? 'update' : 'insert',
              rowId: rowId,
              data: row,
            );
            final sql = _generateSql(change);
            _db!.execBulkRemote(sql);
          }
          await _db!.endBulkRemote();
          // row_hash is now server-authoritative — included in row data from server via _generateSql
        } catch (e) {
          await _db!.endBulkRemote(rollback: true);
          rethrow;
        }
      }

      _logger.info('repairLww: $table block $blockIndex - '
          'client_wins: ${response.appliedFromClient}, '
          'server_wins: ${response.serverWins.length}');

    } catch (e) {
      _logger.severe('repairLww: Failed to resolve block $blockIndex for $table: $e');
      rethrow;
    }
  }

  // ==========================================================================
  // END MERKLE TREE INTEGRITY VERIFICATION
  // ==========================================================================

  /// Dispose resources
  Future<void> dispose() async {
    _stopPeriodicSync();
    _syncOnWriteDebounceTimer?.cancel();
    for (final timer in _activeSyncInactivityTimers.values) {
      timer.cancel();
    }
    _activeSyncInactivityTimers.clear();
    await _localChangeSubscription?.cancel();
    await _messageSubscription?.cancel();
    await _stateSubscription?.cancel();
    await _remoteChangeController.close();
    await _snapshotCompleteController.close();
    await _snapshotBatchController.close();
    await _snapshotRequestController.close();
    await _jobUpdateController.close();
    await _livestreamController.close();
    await _conversationController.close();
    await _presenceController.close();
    await _feedStatusController.close();
    await _interactionController.close();
    await _directStreamController.close();
    await _syncReadyStateController.close();
    await _autoSyncController.close();
    await _syncStateController.close();
    await _syncProgressController.close();
    await _ws.dispose();
    await _db?.close();
    _isInitialized = false;
  }
}
