import 'dart:math' show max, min;

import 'package:PiliPlus/models/common/video/multi_thread_cdn_mode.dart';

/// What is known about a CDN host, shared by all files: a host that is slow or cannot be
/// reached from here stays so for the next video, and the video and audio streams load
/// the same hosts.
class _HostHealth {
  double bps = 0;
  int measuredAt = 0;
  int failures = 0;
  int blockedUntil = 0;
  int inflight = 0;
}

/// A CDN address of a media file and what is known about it.
class MediaNode {
  MediaNode(this.url)
    : uri = Uri.parse(url),
      _host = _hosts.putIfAbsent(Uri.parse(url).host, _HostHealth.new);

  static final _hosts = <String, _HostHealth>{};

  final String url;
  final Uri uri;
  final _HostHealth _host;

  /// Measured bytes per second, smoothed.
  double get bps => _host.bps;
  set bps(double value) => _host.bps = value;
  int get measuredAt => _host.measuredAt;
  set measuredAt(int value) => _host.measuredAt = value;
  int get failures => _host.failures;
  set failures(int value) => _host.failures = value;
  int get blockedUntil => _host.blockedUntil;
  set blockedUntil(int value) => _host.blockedUntil = value;
  int get inflight => _host.inflight;
  set inflight(int value) => _host.inflight = value;

  // Refusals concern this file's signed address, not the host.
  bool succeeded = false;
  int emptyFailures = 0;
  bool banned = false;

  @override
  String toString() => uri.host;
}

/// One media file (a DASH representation) and the CDN addresses it can be read from.
///
/// Ported from Bilibili-thread-ripper's cdn-resolver.js:
/// https://github.com/MrTangLuyao/Bilibili-thread-ripper
class MediaSource {
  MediaSource(this.nodes);

  final List<MediaNode> nodes;

  /// The file size, once any response told it.
  int? size;

  // A measured speed is trusted this long; a node left out for being slow gets another try
  // afterwards, since routes change.
  static const _measurementTtl = 90000;
  // Transfers shorter than this say little about a node's speed: they measure its latency
  // and the burst it sends before settling (or stalling).
  static const _minSampleBytes = 192 * 1024;
  static const _defaultBps = 1024 * 1024.0;

  static bool _isAkamai(Uri uri) => uri.host.endsWith('.akamaized.net');

  static bool _isMediaUri(Uri uri) {
    final host = uri.host;
    return (uri.scheme == 'https' || uri.scheme == 'http') &&
        (host.endsWith('.bilivideo.com') ||
            host.endsWith('.bilivideo.cn') ||
            host.endsWith('.akamaized.net')) &&
        uri.path.contains('/upgcxcode/');
  }

  static String _swapHost(Uri uri, String host) =>
      uri.replace(scheme: 'https', host: host, port: 443).toString();

  /// The addresses to download [playUrls] from: those Bilibili handed out that lie on the
  /// nodes of [mode] (or [preferredHost]), followed by the same signed path on every such
  /// node. Empty when none of [playUrls] is an ordinary UPOS address.
  static List<String> candidateUrls(
    Iterable<String> playUrls,
    MultiThreadCdnMode mode, {
    String? preferredHost,
  }) {
    final originals = <Uri>[];
    for (final url in playUrls) {
      final uri = Uri.tryParse(url);
      if (uri != null && _isMediaUri(uri) && !originals.contains(uri)) {
        originals.add(uri);
      }
    }
    if (originals.isEmpty) return const [];

    final hosts = {?preferredHost, ...mode.hosts};
    final donor = originals.where((e) => !_isAkamai(e)).firstOrNull;
    // Some overseas accounts get nothing but akamaized.net addresses; the nodes accept
    // those signatures too. Any of them may be refused, so each is tried.
    final synthetic = donor != null
        ? hosts.map((host) => _swapHost(donor, host))
        : hosts.expand(
            (host) => originals.map((uri) => _swapHost(uri, host)),
          );
    return {
      for (final uri in originals)
        if (hosts.contains(uri.host)) uri.toString(),
      ...synthetic,
    }.toList();
  }

  bool _fresh(MediaNode node, int now) =>
      node.measuredAt != 0 && now - node.measuredAt < _measurementTtl;

  double _estimate(MediaNode node, int now) {
    if (_fresh(node, now) && node.bps > 0) return node.bps;
    // Unmeasured: optimistic while idle so that it gets tried, then modest.
    double best = 0;
    for (final e in nodes) {
      if (_fresh(e, now)) best = max(best, e.bps);
    }
    if (best == 0) return _defaultBps;
    return node.inflight == 0 ? best * 1.2 : best * 0.5;
  }

  /// The node for the next request: the one expected to deliver soonest given what it is
  /// already carrying. Blocked and banned nodes are used only when nothing else is left.
  MediaNode pick([Set<MediaNode> exclude = const {}]) {
    final now = DateTime.now().millisecondsSinceEpoch;
    Iterable<MediaNode> pool = nodes.where(
      (e) => !e.banned && e.blockedUntil <= now && !exclude.contains(e),
    );
    if (pool.isEmpty) {
      pool = nodes.where((e) => !e.banned && !exclude.contains(e));
    }
    if (pool.isEmpty) pool = nodes.where((e) => !exclude.contains(e));
    if (pool.isEmpty) pool = nodes;
    MediaNode? best;
    double bestScore = double.infinity;
    for (final node in pool) {
      final score = (node.inflight + 1) / _estimate(node, now);
      if (score < bestScore) {
        bestScore = score;
        best = node;
      }
    }
    return best!;
  }

  /// The node for a rescue copy: among those with a fresh measurement, the one expected to
  /// deliver soonest; [pick] when none is measured. Untested nodes are for exploring, not
  /// for rescuing.
  MediaNode pickProven([Set<MediaNode> exclude = const {}]) {
    final now = DateTime.now().millisecondsSinceEpoch;
    MediaNode? best;
    double bestScore = double.infinity;
    for (final node in nodes) {
      if (node.banned ||
          node.blockedUntil > now ||
          exclude.contains(node) ||
          !_fresh(node, now) ||
          node.bps <= 0) {
        continue;
      }
      final score = (node.inflight + 1) / node.bps;
      if (score < bestScore) {
        bestScore = score;
        best = node;
      }
    }
    return best ?? pick(exclude);
  }

  void _measure(
    MediaNode node,
    int bytes,
    int elapsedMs, {
    bool force = false,
  }) {
    if ((bytes < _minSampleBytes && !force) || elapsedMs <= 0) return;
    final bps = bytes * 1000 / elapsedMs;
    node
      ..bps = node.bps == 0 ? bps : node.bps * 0.65 + bps * 0.35
      ..measuredAt = DateTime.now().millisecondsSinceEpoch;
  }

  void success(MediaNode node, int bytes, int elapsedMs) {
    _measure(node, bytes, elapsedMs);
    node
      ..succeeded = true
      ..failures = 0
      ..emptyFailures = 0
      ..blockedUntil = 0;
  }

  /// A transfer cut off on purpose (a faster copy won): only its speed counts.
  void sample(MediaNode node, int bytes, int elapsedMs) =>
      _measure(node, bytes, elapsedMs);

  void failure(MediaNode node, int receivedBytes, int elapsedMs) {
    node
      ..failures += 1
      ..blockedUntil =
          DateTime.now().millisecondsSinceEpoch +
          min(60000, 3000 * (1 << min(node.failures, 4)));
    // A stalled transfer's speed is worth knowing, however little arrived: it makes the
    // node less attractive.
    _measure(node, receivedBytes, elapsedMs, force: elapsedMs >= 1000);
    // A node that twice fails without sending a byte, and never delivered, is dropped for
    // this file (it lacks the file or refuses the signature).
    if (receivedBytes == 0 && ++node.emptyFailures >= 2 && !node.succeeded) {
      node.banned = true;
    }
  }

  /// Bytes per request to [node]: about a second of its measured speed, so that fast nodes
  /// carry the larger share and a slow one cannot hold up much.
  int chunkSizeFor(MediaNode node) {
    final now = DateTime.now().millisecondsSinceEpoch;
    final int size;
    if (_fresh(node, now) && node.bps > 0) {
      size = node.bps.round();
    } else {
      double sum = 0;
      int count = 0;
      for (final e in nodes) {
        if (_fresh(e, now) && e.bps > 0) {
          sum += e.bps;
          count++;
        }
      }
      size = count == 0 ? 1024 * 1024 : (sum / count).round();
    }
    const unit = 64 * 1024;
    return (size.clamp(256 * 1024, 4 * 1024 * 1024) ~/ unit) * unit;
  }
}
