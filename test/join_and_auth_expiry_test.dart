import 'dart:async';
import 'dart:convert';
import 'dart:ffi';
import 'dart:io';

import 'package:flutter_test/flutter_test.dart';
import 'package:synclib_flutter/synclib_flutter.dart';
import 'package:synclib_sync/synclib_sync.dart';

String _makeJwt({required int expSeconds}) {
  final header = base64Url.encode(utf8.encode(jsonEncode({'alg': 'HS256', 'typ': 'JWT'})));
  final payload = base64Url.encode(utf8.encode(jsonEncode({'sub': 'u1', 'exp': expSeconds})));
  return '$header.$payload.sig';
}

Future<(SynclibDatabase, String)> _openTempDb() async {
  final dir = await Directory.systemTemp.createTemp('synclib_join_auth_test_');
  final path = '${dir.path}/test.db';
  final db = await SynclibDatabase.open(path);
  await db.setSchemaVersion(1);
  return (db, path);
}

void main() {
  setUpAll(() {
    final libPath = '/Users/phil/projects/sync/synclibc/libsynclib.dylib';
    if (File(libPath).existsSync()) {
      DynamicLibrary.open(libPath);
    }
  });

  group('Channel join deduplication', () {
    test('concurrent joinChannel during connect() awaits _joinChannels and sends only one phx_join', () async {
      final joinCounts = <String, int>{};
      final leaveCounts = <String, int>{};

      final server = await HttpServer.bind(InternetAddress.loopbackIPv4, 0);
      final sockets = <WebSocket>[];
      server.listen((req) async {
        final ws = await WebSocketTransformer.upgrade(req);
        sockets.add(ws);
        ws.listen((raw) async {
          final frame = jsonDecode(raw as String) as List;
          final joinRef = frame[0];
          final ref = frame[1];
          final topic = frame[2] as String;
          final event = frame[3] as String;

          void send(Object data) {
            if (ws.readyState == WebSocket.open) {
              try {
                ws.add(jsonEncode(data));
              } catch (_) {}
            }
          }

          if (event == 'heartbeat') {
            send([
              null,
              ref,
              'phoenix',
              'phx_reply',
              {'status': 'ok', 'response': {}},
            ]);
          } else if (event == 'phx_join') {
            joinCounts[topic] = (joinCounts[topic] ?? 0) + 1;
            // Delay join replies so mounted-widget listeners race with _joinChannels()
            await Future.delayed(Duration(milliseconds: topic.contains('user') ? 60 : 80));
            send([
              joinRef,
              ref,
              topic,
              'phx_reply',
              {'status': 'ok', 'response': {'status': 'connected'}},
            ]);
          } else if (event == 'phx_leave') {
            leaveCounts[topic] = (leaveCounts[topic] ?? 0) + 1;
            send([
              joinRef,
              ref,
              topic,
              'phx_reply',
              {'status': 'ok', 'response': {}},
            ]);
          } else if (event == 'hello') {
            final payload = Map<String, dynamic>.from(frame[4] as Map);
            send([
              joinRef,
              ref,
              topic,
              'phx_reply',
              {
                'status': 'ok',
                'response': {
                  'status': 'ok',
                  'current_version': payload['schema_version'] ?? 1,
                },
              },
            ]);
          }
        });
      });

      final (db, dbPath) = await _openTempDb();
      final userChannel = const SyncChannel(
        topic: 'sync:user:u1',
        role: ChannelRole.bidirectional,
        tables: [],
      );
      final tribeChannel = const SyncChannel(
        topic: 'sync:tribe:t1',
        role: ChannelRole.pull,
        tables: [],
      );

      final client = SyncClient(SyncClientConfig(
        dbPath: dbPath,
        database: db,
        serverUrl: 'ws://127.0.0.1:${server.port}/socket/websocket',
        clientId: 'test-client',
        channels: [userChannel, tribeChannel],
        autoSyncOnConnect: false,
      ));
      await client.initialize();

      // Simulate 3 widgets reacting immediately when ConnectionState.connected fires
      // (before _joinChannels() has finished joining userChannel + tribeChannel).
      final widgetJoinFutures = <Future<void>>[];
      final sub = client.stateChanges.listen((state) {
        if (state == ConnectionState.connected && widgetJoinFutures.isEmpty) {
          widgetJoinFutures.add(client.joinChannel(tribeChannel));
          widgetJoinFutures.add(client.joinChannel(tribeChannel));
          widgetJoinFutures.add(client.joinChannel(tribeChannel));
        }
      });

      final futureToken = _makeJwt(
        expSeconds: DateTime.now().millisecondsSinceEpoch ~/ 1000 + 3600,
      );
      await client.connect(token: futureToken);
      await Future.wait(widgetJoinFutures);

      // Calling joinChannel again after already joined must also be a no-op
      await client.joinChannel(tribeChannel);

      expect(client.isChannelJoined(userChannel), isTrue);
      expect(client.isChannelJoined(tribeChannel), isTrue);
      expect(joinCounts['sync:user:u1'], equals(1));
      expect(joinCounts['sync:tribe:t1'], equals(1));
      expect(leaveCounts['sync:tribe:t1'] ?? 0, equals(0));

      await sub.cancel();
      await client.dispose();
      await db.close();
      for (final s in sockets) {
        await s.close();
      }
      await server.close(force: true);
    });
  });

  group('WebSocketManager auth failure and JWT expiration', () {
    test('HTTP 403 upgrade rejection emits authFailed and stops retrying', () async {
      int attempts = 0;
      final server = await HttpServer.bind(InternetAddress.loopbackIPv4, 0);
      server.listen((req) async {
        attempts++;
        req.response.statusCode = HttpStatus.forbidden;
        await req.response.close();
      });

      final ws = WebSocketManager(
        url: 'ws://127.0.0.1:${server.port}/socket/websocket',
        codec: JsonSyncCodec(),
        reconnectDelay: const Duration(milliseconds: 100),
      );
      final states = <ConnectionState>[];
      final sub = ws.stateChanges.listen(states.add);

      final validLookingToken = _makeJwt(
        expSeconds: DateTime.now().millisecondsSinceEpoch ~/ 1000 + 3600,
      );

      await expectLater(
        ws.connect(params: {'token': validLookingToken}),
        throwsA(anything),
      );

      // Wait to make sure neither WebSocketManager nor phoenix_socket retries
      await Future.delayed(const Duration(milliseconds: 400));

      expect(states, contains(ConnectionState.authFailed));
      expect(ws.state, equals(ConnectionState.authFailed));
      expect(attempts, equals(1));

      await sub.cancel();
      await ws.dispose();
      await server.close(force: true);
    });

    test('JWT expiring mid-session emits authFailed on disconnect even after > 2s', () async {
      int attempts = 0;
      WebSocket? serverSocket;
      final server = await HttpServer.bind(InternetAddress.loopbackIPv4, 0);
      server.listen((req) async {
        attempts++;
        if (attempts == 1) {
          serverSocket = await WebSocketTransformer.upgrade(req);
          serverSocket!.listen((raw) {
            final frame = jsonDecode(raw as String) as List;
            if (frame[3] == 'heartbeat' && serverSocket!.readyState == WebSocket.open) {
              serverSocket!.add(jsonEncode([
                null,
                frame[1],
                'phoenix',
                'phx_reply',
                {'status': 'ok', 'response': {}},
              ]));
            }
          });
        } else {
          req.response.statusCode = HttpStatus.forbidden;
          await req.response.close();
        }
      });

      final ws = WebSocketManager(
        url: 'ws://127.0.0.1:${server.port}/socket/websocket',
        codec: JsonSyncCodec(),
        reconnectDelay: const Duration(milliseconds: 100),
      );

      final authFailedCompleter = Completer<void>();
      final sub = ws.stateChanges.listen((s) {
        if (s == ConnectionState.authFailed && !authFailedCompleter.isCompleted) {
          authFailedCompleter.complete();
        }
      });

      // Expire 6s from now: valid at connect time (beyond 5s skew), expired
      // once we've stayed connected past the 2-second quick-failure window.
      final soonExpiringJwt = _makeJwt(
        expSeconds: DateTime.now().millisecondsSinceEpoch ~/ 1000 + 6,
      );
      await ws.connect(params: {'token': soonExpiringJwt});
      expect(ws.isConnected, isTrue);

      // Stay connected past the 2-second quick-failure window AND into the 5s expiry skew
      await Future.delayed(const Duration(milliseconds: 2200));

      // Server drops the socket (ALB timeout / network blip)
      await serverSocket!.close(WebSocketStatus.goingAway, 'server drop');

      // Must immediately transition to authFailed instead of looping forever
      await authFailedCompleter.future.timeout(const Duration(seconds: 3));
      expect(ws.state, equals(ConnectionState.authFailed));

      // Ensure no zombie retries hit the server afterward
      await Future.delayed(const Duration(milliseconds: 400));
      expect(attempts, equals(1));

      await sub.cancel();
      await ws.dispose();
      await server.close(force: true);
    });
  });
}
