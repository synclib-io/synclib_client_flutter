import 'package:flutter_test/flutter_test.dart';
import 'package:synclib_sync/synclib_sync.dart';

SyncClient _makeClient() => SyncClient(
      SyncClientConfig(
        dbPath: '/tmp/unused_columnar_test.db',
        serverUrl: 'ws://localhost:4242/socket/websocket',
        clientId: 'app_test',
        channels: const [],
        codec: SyncCodecType.json,
      ),
    );

void main() {
  group('columnar + document remote SQL generation', () {
    test('filters out server-only columns and stores TEXT JSON as plain string', () {
      final client = _makeClient();
      final change = ChangeMessage(
        table: 'tasks',
        operation: 'insert',
        rowId: 't1',
        data: {
          'id': 't1',
          'title': "Ship O'alo columns",
          'done': true,
          'priority': 3,
          'tags': ['sync', 'sqlite'],
          'meta': {'a': 1},
          // Server-only columns absent from local SQLite:
          'embedding': [0.1, 0.2],
          'scope_ids': ['room:1'],
          'editors': ['user-2'],
          'seqnum': 42,
          'row_hash': 'h42',
        },
      );

      final colTypes = {
        'id': 'TEXT',
        'title': 'TEXT',
        'done': 'INTEGER',
        'priority': 'INTEGER',
        'tags': 'TEXT',
        'meta': 'TEXT',
        'seqnum': 'INTEGER',
        'row_hash': 'TEXT',
      };

      final sql = client.generateSqlForTest(change, columnTypes: colTypes);
      expect(sql, contains('INSERT INTO "tasks"'));
      expect(sql, contains('ON CONFLICT("id") DO UPDATE SET'));
      expect(sql, contains("'Ship O''alo columns'"));
      expect(sql, contains('"done" = 1'));
      expect(sql, contains('"tags" = \'["sync","sqlite"]\''));
      expect(sql, isNot(contains('jsonb(')));
      expect(sql, isNot(contains('embedding')));
      expect(sql, isNot(contains('scope_ids')));
      expect(sql, isNot(contains('editors')));

      final paramRes = client.generateSqlWithParamsForTest(change, columnTypes: colTypes);
      expect(paramRes.sql, isNot(contains('jsonb(?)')));
      expect(paramRes.sql, isNot(contains('embedding')));
      expect(paramRes.params, contains('["sync","sqlite"]'));
      expect(paramRes.params, contains('{"a":1}'));
    });

    test('preserves jsonb() binding for BLOB document columns (regression)', () {
      final client = _makeClient();
      final change = ChangeMessage(
        table: 'notes',
        operation: 'insert',
        rowId: 'n1',
        data: {
          'id': 'n1',
          'document': {'body': 'hello', 'pinned': true},
          'owner_id': 'u1',
          'scope_ids': ['room:1'],
          'seqnum': 7,
          'row_hash': 'rh7',
        },
      );

      final colTypes = {
        'id': 'TEXT',
        'document': 'BLOB',
        'owner_id': 'TEXT',
        'seqnum': 'INTEGER',
        'row_hash': 'TEXT',
      };

      final sql = client.generateSqlForTest(change, columnTypes: colTypes);
      expect(sql, contains('jsonb(\'{"body":"hello","pinned":true}\')'));
      expect(sql, isNot(contains('scope_ids')));

      final paramRes = client.generateSqlWithParamsForTest(change, columnTypes: colTypes);
      expect(paramRes.sql, contains('jsonb(?)'));
      expect(paramRes.sql, isNot(contains('scope_ids')));
    });

    test('falls back to INSERT OR IGNORE when all remote columns are unknown', () {
      final client = _makeClient();
      final change = ChangeMessage(
        table: 'tasks',
        operation: 'update',
        rowId: 't_empty',
        data: {'id': 't_empty', 'future_col': 'v2'},
      );

      final sql = client.generateSqlForTest(
        change,
        columnTypes: {'id': 'TEXT', 'title': 'TEXT'},
      );
      expect(sql, 'INSERT OR IGNORE INTO "tasks" ("id") VALUES (\'t_empty\')');
    });
  });
}
