import 'dart:async';
import 'dart:convert';
import 'dart:ffi';
import 'dart:io';

import 'package:flutter_test/flutter_test.dart';
import 'package:synclib_flutter/synclib_flutter.dart';
import 'package:synclib_sync/synclib_sync.dart';

/// Minimal in-process Phoenix V2 JSON WebSocket server for deterministic
/// host-runnable unit tests of SyncClient cursor seeding, scoped isolation,
/// nullOutSeqnums cursor clearing, and streaming sync_batch completion.
class _FakePhoenixServer {
  late HttpServer _httpServer;
  final List<WebSocket> _sockets = [];
  final List<Map<String, dynamic>> receivedSyncPayloads = [];
  int _streamCounter = 0;

  /// Optional handler called on every incoming `sync` event.
  /// Returns a list of `(table, rows)` batches to stream before `sync_complete`,
  /// plus the final `tableSeqnums` map for `sync_complete`.
  Future<({
    List<({String table, List<Map<String, dynamic>> rows, Duration delay})> batches,
    Map<String, int> tableSeqnums,
  })> Function(String topic, Map<String, dynamic> payload)? onSync;

  String get wsUrl => 'ws://127.0.0.1:${_httpServer.port}/socket/websocket';

  void _send(WebSocket ws, Object data) {
    if (ws.readyState == WebSocket.open) {
      try {
        ws.add(jsonEncode(data));
      } catch (_) {}
    }
  }

  Future<void> start() async {
    _httpServer = await HttpServer.bind(InternetAddress.loopbackIPv4, 0);
    _httpServer.listen((HttpRequest request) async {
      if (!WebSocketTransformer.isUpgradeRequest(request)) {
        request.response.statusCode = 404;
        await request.response.close();
        return;
      }
      final ws = await WebSocketTransformer.upgrade(request);
      _sockets.add(ws);
      ws.listen((raw) async {
        if (raw is! String) return;
        final frame = jsonDecode(raw) as List<dynamic>;
        final joinRef = frame[0];
        final ref = frame[1];
        final topic = frame[2] as String;
        final event = frame[3] as String;
        final payload = Map<String, dynamic>.from(frame[4] as Map);

        if (event == 'heartbeat') {
          _send(ws, [null, ref, 'phoenix', 'phx_reply', {'status': 'ok', 'response': {}}]);
          return;
        }

        if (event == 'phx_join') {
          _send(ws, [
            joinRef,
            ref,
            topic,
            'phx_reply',
            {'status': 'ok', 'response': {'hash_columns': {}}},
          ]);
          return;
        }

        if (event == 'phx_leave' || event == 'hello') {
          _send(ws, [
            joinRef,
            ref,
            topic,
            'phx_reply',
            {'status': 'ok', 'response': {'status': 'ok', 'current_version': payload['schema_version'] ?? 1}},
          ]);
          return;
        }

        if (event == 'sync') {
          receivedSyncPayloads.add({'topic': topic, ...payload});
          final streamId = 'stream_${++_streamCounter}';
          _send(ws, [
            joinRef,
            ref,
            topic,
            'phx_reply',
            {'status': 'ok', 'response': {'status': 'ok', 'stream_id': streamId}},
          ]);

          final plan = onSync != null
              ? await onSync!(topic, payload)
              : (batches: <({String table, List<Map<String, dynamic>> rows, Duration delay})>[], tableSeqnums: <String, int>{});

          // Yield slightly so the client registers its stream completer after phx_reply
          await Future<void>.delayed(const Duration(milliseconds: 20));

          var totalPulled = 0;
          for (final b in plan.batches) {
            if (b.delay > Duration.zero) {
              await Future<void>.delayed(b.delay);
            }
            totalPulled += b.rows.length;
            _send(ws, [
              joinRef,
              null,
              topic,
              'sync_batch',
              {
                'stream_id': streamId,
                'table': b.table,
                'rows': b.rows,
              },
            ]);
          }

          _send(ws, [
            joinRef,
            null,
            topic,
            'sync_complete',
            {
              'stream_id': streamId,
              'schema_version': payload['schema_version'] ?? 1,
              'table_seqnums': plan.tableSeqnums,
              'pull_total': totalPulled,
              'push_total': 0,
              'push_success': 0,
              'push_failed': 0,
              'pull_by_table': {},
              'push_by_table': {},
            },
          ]);
        }
      });
    });
  }

  Future<void> stop() async {
    for (final ws in _sockets) {
      await ws.close();
    }
    _sockets.clear();
    await _httpServer.close(force: true);
  }
}

Future<({SynclibDatabase db, String path})> _openTempDb(String prefix) async {
  final dbPath =
      '${Directory.systemTemp.path}/${prefix}_${DateTime.now().microsecondsSinceEpoch}.db';
  final db = await SynclibDatabase.open(dbPath);
  await db.setSchemaVersion(1);
  for (final table in ['stages_weeks', 'users', 'measurements']) {
    await db.exec('''
      CREATE TABLE IF NOT EXISTS $table (
        id TEXT PRIMARY KEY,
        document TEXT,
        last_modified_ms INTEGER,
        seqnum INTEGER,
        deleted_at TEXT,
        row_hash TEXT
      )
    ''');
  }
  return (db: db, path: dbPath);
}

void main() {
  setUpAll(() {
    DynamicLibrary.open('/Users/phil/projects/sync/synclibc/libsynclib.dylib');
  });

  test('seeds absent cursor from MAX(seqnum) for pull-only tables, but starts writable/push tables at 0', () async {
    final server = _FakePhoenixServer();
    await server.start();
    final opened = await _openTempDb('synclib_cursor_seed');
    final db = opened.db;

    try {
      // Preload local rows WITHOUT any _synclib_cursors entries (simulates preloaded.db or upgrade)
      await db.exec(
        "INSERT INTO stages_weeks (id, document, seqnum) VALUES ('sw1', '{\"title\":\"W1\"}', 500)",
      );
      await db.exec(
        "INSERT INTO users (id, document, seqnum) VALUES ('u1', '{\"name\":\"Me\"}', 700)",
      );

      server.onSync = (topic, payload) async {
        if (topic == 'sync:tribe:t1') {
          return (
            batches: [
              (
                table: 'stages_weeks',
                rows: [
                  {'id': 'sw2', 'document': {'title': 'W2'}, 'seqnum': 505, 'row_hash': 'h2'},
                ],
                delay: Duration.zero,
              ),
            ],
            tableSeqnums: {'stages_weeks': 505},
          );
        }
        return (
          batches: <({String table, List<Map<String, dynamic>> rows, Duration delay})>[],
          tableSeqnums: {'users': 710},
        );
      };

      final client = SyncClient(
        SyncClientConfig(
          dbPath: opened.path,
          serverUrl: server.wsUrl,
          clientId: 'client2',
          database: db,
          autoSyncOnConnect: false,
          codec: SyncCodecType.json,
          channels: const [
            SyncChannel(
              topic: 'sync:user:u1',
              role: ChannelRole.bidirectional,
              tables: [SyncTable('users')],
            ),
            SyncChannel(
              topic: 'sync:tribe:t1',
              role: ChannelRole.pull,
              tables: [SyncTable('stages_weeks')],
            ),
          ],
        ),
      );

      await client.initialize();
      await client.connect(token: 'test-jwt');
      await client.syncUnified(skipMerkle: true);

      // Verify first sync payloads
      final userPull = server.receivedSyncPayloads.firstWhere(
        (p) => p['topic'] == 'sync:user:u1' && p['role'] == 'bidirectional',
      );
      final tribePull = server.receivedSyncPayloads.firstWhere(
        (p) => p['topic'] == 'sync:tribe:t1' && p['role'] == 'pull',
      );

      expect((userPull['table_seqnums'] as Map)['users'], 0,
          reason: 'Writable/bidirectional tables without cursor must start at 0');
      expect((tribePull['table_seqnums'] as Map)['stages_weeks'], 500,
          reason: 'Pull-only tables without cursor must seed from local MAX(seqnum)');

      // Verify cursors committed in _synclib_cursors
      final cursors = await db.read('SELECT unit, seqnum FROM _synclib_cursors');
      final cursorMap = {for (final r in cursors) r['unit'] as String: r['seqnum'] as int};
      expect(cursorMap['table:sync:tribe:t1:stages_weeks'], 505);
      expect(cursorMap['table:sync:user:u1:users'], 710);

      // Second sync must use committed cursor (505 / 710)
      server.receivedSyncPayloads.clear();
      await client.syncUnified(skipMerkle: true);
      final secondTribePull = server.receivedSyncPayloads.firstWhere(
        (p) => p['topic'] == 'sync:tribe:t1',
      );
      expect((secondTribePull['table_seqnums'] as Map)['stages_weeks'], 505);

      await client.dispose();
    } finally {
      await server.stop();
    }
  });

  test('scoped channels (activeScopes != null) never seed from table MAX(seqnum)', () async {
    final server = _FakePhoenixServer();
    await server.start();
    final opened = await _openTempDb('synclib_scoped_isolated');
    final db = opened.db;

    try {
      await db.exec(
        "INSERT INTO measurements (id, document, seqnum) VALUES ('m1', '{}', 999)",
      );

      server.onSync = (topic, payload) async {
        return (
          batches: [
            (
              table: 'measurements',
              rows: [
                {'id': 'm2', 'document': {}, 'seqnum': 1005, 'row_hash': 'hm2'},
              ],
              delay: Duration.zero,
            ),
          ],
          tableSeqnums: {'measurements': 1005},
        );
      };

      final client = SyncClient(
        SyncClientConfig(
          dbPath: opened.path,
          serverUrl: server.wsUrl,
          clientId: 'client2',
          database: db,
          autoSyncOnConnect: false,
          codec: SyncCodecType.json,
          channels: const [
            SyncChannel(
              topic: 'sync:app:demo',
              role: ChannelRole.pull,
              tables: [SyncTable('measurements')],
              activeScopes: ['scopeA'],
              scopeKind: 'user_scope',
            ),
          ],
        ),
      );

      await client.initialize();
      await client.connect(token: 'test-jwt');
      await client.syncUnified(skipMerkle: true);

      final pull = server.receivedSyncPayloads.single;
      expect(pull['scope_id'], 'scopeA');
      expect((pull['table_seqnums'] as Map)['measurements'], 0,
          reason: 'Scoped channel must start at 0 even when local table has rows');

      final cursors = await db.read('SELECT unit, seqnum FROM _synclib_cursors');
      final cursorMap = {for (final r in cursors) r['unit'] as String: r['seqnum'] as int};
      expect(cursorMap['scopeA'], 1005);
      expect(cursorMap.keys.where((k) => k.startsWith('table:')), isEmpty);

      await client.dispose();
    } finally {
      await server.stop();
    }
  });

  test('nullOutSeqnums clears _synclib_cursors so next sync re-pulls from 0', () async {
    final server = _FakePhoenixServer();
    await server.start();
    final opened = await _openTempDb('synclib_nullout_cursors');
    final db = opened.db;

    try {
      await db.exec(
        "INSERT INTO stages_weeks (id, document, seqnum) VALUES ('sw1', '{\"title\":\"Stripped\"}', 500)",
      );

      server.onSync = (topic, payload) async {
        return (
          batches: <({String table, List<Map<String, dynamic>> rows, Duration delay})>[],
          tableSeqnums: {'stages_weeks': 500},
        );
      };

      final client = SyncClient(
        SyncClientConfig(
          dbPath: opened.path,
          serverUrl: server.wsUrl,
          clientId: 'client2',
          database: db,
          autoSyncOnConnect: false,
          codec: SyncCodecType.json,
          channels: const [
            SyncChannel(
              topic: 'sync:tribe:t1',
              role: ChannelRole.pull,
              tables: [SyncTable('stages_weeks')],
            ),
          ],
        ),
      );

      await client.initialize();
      await client.connect(token: 'test-jwt');
      await client.syncUnified(skipMerkle: true);

      // Cursor is now 500 in _synclib_cursors
      var cursors = await db.read('SELECT unit, seqnum FROM _synclib_cursors');
      expect(cursors.length, 1);
      expect(cursors.first['seqnum'], 500);

      // Entitlement change triggers nullOutSeqnums
      await client.nullOutSeqnums(['stages_weeks']);

      cursors = await db.read('SELECT unit, seqnum FROM _synclib_cursors');
      expect(cursors, isEmpty, reason: 'nullOutSeqnums must delete _synclib_cursors entries');

      // Next sync must request seqnum 0
      server.receivedSyncPayloads.clear();
      await client.syncUnified(skipMerkle: true);
      final pull = server.receivedSyncPayloads.single;
      expect((pull['table_seqnums'] as Map)['stages_weeks'], 0);

      await client.dispose();
    } finally {
      await server.stop();
    }
  });

  test('multi-batch stream applies all rows cleanly with event-loop yield and timer cleanup', () async {
    final server = _FakePhoenixServer();
    await server.start();
    final opened = await _openTempDb('synclib_multibatch');
    final db = opened.db;

    try {
      server.onSync = (topic, payload) async {
        return (
          batches: [
            (
              table: 'stages_weeks',
              rows: [
                {'id': 'b1', 'document': {'n': 1}, 'seqnum': 10, 'row_hash': 'h1'},
                {'id': 'b2', 'document': {'n': 2}, 'seqnum': 20, 'row_hash': 'h2'},
              ],
              delay: const Duration(milliseconds: 50),
            ),
            (
              table: 'stages_weeks',
              rows: [
                {'id': 'b3', 'document': {'n': 3}, 'seqnum': 30, 'row_hash': 'h3'},
              ],
              delay: const Duration(milliseconds: 50),
            ),
          ],
          tableSeqnums: {'stages_weeks': 30},
        );
      };

      final client = SyncClient(
        SyncClientConfig(
          dbPath: opened.path,
          serverUrl: server.wsUrl,
          clientId: 'client2',
          database: db,
          autoSyncOnConnect: false,
          codec: SyncCodecType.json,
          channels: const [
            SyncChannel(
              topic: 'sync:tribe:t1',
              role: ChannelRole.pull,
              tables: [SyncTable('stages_weeks')],
            ),
          ],
        ),
      );

      await client.initialize();
      await client.connect(token: 'test-jwt');
      await client.syncUnified(skipMerkle: true);

      final rows = await db.read('SELECT id FROM stages_weeks ORDER BY id');
      expect(rows.map((r) => r['id']).toList(), ['b1', 'b2', 'b3']);

      await client.dispose();
    } finally {
      await server.stop();
    }
  });
}
