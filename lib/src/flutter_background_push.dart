import 'package:flutter/foundation.dart' show defaultTargetPlatform, kIsWeb, TargetPlatform;
import 'package:flutter/services.dart';
import 'background_push.dart';

/// Ready-to-use Flutter [BackgroundPushAdapter] backed by `synclib_flutter`'s
/// native iOS (`URLSession.background` + `BGProcessingTask`) and Android
/// (`WorkManager`) background workers over the `synclib_flutter` MethodChannel.
///
/// Safe on web, desktop, and older native plugin builds: degrades cleanly to a
/// no-op when unsupported or if `MissingPluginException` is thrown.
///
/// Usage:
/// ```dart
/// SyncClientConfig(
///   ...,
///   backgroundPush: SynclibBackgroundPush.instance,
/// )
/// ```
class SynclibBackgroundPush implements BackgroundPushAdapter {
  SynclibBackgroundPush._();

  static final SynclibBackgroundPush instance = SynclibBackgroundPush._();
  static const MethodChannel _channel = MethodChannel('synclib_flutter');

  @override
  bool get isSupported =>
      !kIsWeb &&
      (defaultTargetPlatform == TargetPlatform.iOS ||
          defaultTargetPlatform == TargetPlatform.android);

  @override
  Future<void> scheduleBackgroundPush(BackgroundPushJob job) async {
    if (!isSupported) return;
    try {
      await _channel.invokeMethod('scheduleBackgroundPush', job.toMap());
    } on MissingPluginException {
      // Older native plugin binary without background push handler: safe no-op.
    }
  }

  @override
  Future<void> cancelBackgroundPush() async {
    if (!isSupported) return;
    try {
      await _channel.invokeMethod('cancelBackgroundPush');
    } on MissingPluginException {
      // Safe no-op.
    }
  }

  @override
  Future<BackgroundPushReceipt?> consumeBackgroundAcks() async {
    if (!isSupported) return null;
    try {
      final raw = await _channel.invokeMethod<dynamic>('consumeBackgroundAcks');
      if (raw is Map) {
        return BackgroundPushReceipt.fromMap(Map<String, dynamic>.from(raw));
      }
      return null;
    } on MissingPluginException {
      return null;
    }
  }
}
