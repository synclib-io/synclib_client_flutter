import 'package:flutter_test/flutter_test.dart';
import 'package:synclib_sync/synclib_sync.dart';

void main() {
  group('BackgroundPush serialization & receipts', () {
    test('BackgroundPushJob serializes batches and metadata cleanly', () {
      const job = BackgroundPushJob(
        userId: 'usr-1',
        clientId: 'client-1',
        refreshUrl: 'https://base.oalo.ai/api/auth/refresh-token',
        accessToken: 'jwt-1',
        refreshToken: 'rt-1',
        batches: [
          BackgroundPushBatch(
            topic: 'sync:scope:room:1',
            pushUrl: 'https://base.oalo.ai/api/sync/member/push',
            bodyJson: '{"topic":"sync:scope:room:1","pending_changes":[]}',
            changeRefs: [
              BackgroundChangeRef(localSeqnum: 7, tableName: 'messages', rowId: 'm-1'),
            ],
          ),
        ],
      );

      final map = job.toMap();
      expect(map['userId'], 'usr-1');
      expect(map['clientId'], 'client-1');
      expect(map['refreshUrl'], 'https://base.oalo.ai/api/auth/refresh-token');
      expect(map['accessToken'], 'jwt-1');
      expect(map['refreshToken'], 'rt-1');
      final batches = map['batches'] as List;
      expect(batches.length, 1);
      final b0 = batches.first as Map<String, dynamic>;
      expect(b0['topic'], 'sync:scope:room:1');
      expect((b0['changeRefs'] as List).length, 1);
    });

    test('BackgroundPushReceipt parses acks, changeRefs, and rotatedTokens', () {
      final receipt = BackgroundPushReceipt.fromMap({
        'userId': 'usr-1',
        'rotatedTokens': {'token': 'jwt-2', 'refreshToken': 'rt-2'},
        'batches': [
          {
            'topic': 'sync:scope:room:1',
            'acks': [
              {'local_seqnum': 7, 'success': true, 'server_seqnum': 42},
              {'local_seqnum': 8, 'success': false, 'error': 'scope_forbidden'},
            ],
            'changeRefs': [
              {'localSeqnum': 7, 'tableName': 'messages', 'rowId': 'm-1'},
            ],
          },
        ],
      });

      expect(receipt.userId, 'usr-1');
      expect(receipt.rotatedTokens?.token, 'jwt-2');
      expect(receipt.rotatedTokens?.refreshToken, 'rt-2');
      expect(receipt.batches.length, 1);
      expect(receipt.batches.first.acks.length, 2);
      expect(receipt.batches.first.acks.first.success, isTrue);
      expect(receipt.batches.first.acks.first.serverSeqnum, 42);
      expect(receipt.batches.first.acks[1].success, isFalse);
      expect(receipt.batches.first.changeRefs.first.rowId, 'm-1');
    });
  });
}
