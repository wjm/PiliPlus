import 'dart:async';
import 'dart:collection';
import 'dart:io';
import 'dart:math' show min;
import 'dart:typed_data';

import 'package:PiliPlus/http/browser_ua.dart';
import 'package:PiliPlus/http/constants.dart';
import 'package:PiliPlus/models/common/video/multi_thread_cdn_mode.dart';
import 'package:PiliPlus/services/multi_thread/media_source.dart';
import 'package:PiliPlus/utils/storage_pref.dart';
import 'package:flutter/foundation.dart'
    show kDebugMode, debugPrint, visibleForTesting;
import 'package:media_kit/media_kit.dart';
import 'package:media_kit_stream/media_kit_stream.dart';

/// Multi-connection media download, after Bilibili-thread-ripper
/// (https://github.com/MrTangLuyao/Bilibili-thread-ripper).
///
/// mpv reads `btr://<id>` URLs through libmpv's stream callbacks (package:media_kit_stream).
/// Each read position is served by splitting the file into byte ranges that are downloaded
/// concurrently from several CDN nodes, checked, and handed to mpv in order.
abstract final class MultiThreadDownloader {
  static const protocol = 'btr';

  static bool enabled = Pref.multiThreadDownload;
  static int threads = Pref.multiThreadCount;
  static MultiThreadCdnMode cdnMode = Pref.multiThreadCdnMode;

  /// Whether a player accepted the protocol; [wrap] returns nothing before.
  static bool _available = false;

  static final _sources = <int, MediaSource>{};
  static int _nextId = 0;

  static HttpClient? _httpClient;
  static HttpClient get _client => _httpClient ??= HttpClient()
    ..connectionTimeout = const Duration(seconds: 8)
    ..idleTimeout = const Duration(seconds: 15)
    ..autoUncompress = false;

  /// Makes [player] able to open the URLs from [wrap]. Call once per player.
  static void attach(NativePlayer player) {
    try {
      if (!MpvStreamProtocol.isSupported) return;
      final error = MpvStreamProtocol.register(player, protocol, _onOpen);
      if (error == 0) {
        _available = true;
      } else if (kDebugMode) {
        debugPrint('mpv_stream_cb_add_ro: $error');
      }
    } catch (e) {
      if (kDebugMode) debugPrint('MultiThreadDownloader.attach: $e');
    }
  }

  /// A `btr://` URL reading the file behind [playUrls] (a representation's base and backup
  /// URLs), or null when multi-thread download is off or does not apply.
  static String? wrap(Iterable<String> playUrls, {String? preferredHost}) {
    if (!enabled || !_available) return null;
    final urls = MediaSource.candidateUrls(
      playUrls,
      cdnMode,
      preferredHost: preferredHost,
    );
    if (urls.isEmpty) return null;
    final id = _nextId++;
    _sources[id] = MediaSource(urls.map(MediaNode.new).toList());
    // Keep the recent ones: mpv reopens a URL when it reloads or seeks far.
    while (_sources.length > 16) {
      _sources.remove(_sources.keys.first);
    }
    return '$protocol://$id';
  }

  /// Serves [urls] as they are, without a player; for tests.
  @visibleForTesting
  static String debugServe(List<String> urls) {
    MpvStreamProtocol.handle(protocol, _onOpen);
    final id = _nextId++;
    _sources[id] = MediaSource(urls.map(MediaNode.new).toList());
    return '$protocol://$id';
  }

  static void _onOpen(MpvStream stream) {
    final id = int.tryParse(stream.uri.substring(protocol.length + 3));
    final source = id == null ? null : _sources[id];
    if (source == null) {
      stream.fail();
      return;
    }
    _Session(stream, source);
  }
}

/// One stream mpv opened; restarts the transfer on every seek.
class _Session {
  _Session(this.stream, this.source) {
    stream
      ..onSeek = _start
      ..onDrain = (() => _transfer?._drained())
      ..onClose = (() => _transfer?.cancel());
    if (source.size case final size?) _onSize(size);
    _start(0);
  }

  final MpvStream stream;
  final MediaSource source;
  _Transfer? _transfer;
  bool _opened = false;

  void _start(int offset) {
    _transfer?.cancel();
    if (_opened && offset >= source.size!) return;
    _transfer = _Transfer(this, stream.generation, offset)..run();
  }

  void _onSize(int size) {
    if (_opened) return;
    _opened = true;
    stream.open(size);
  }

  void _fail(int generation) {
    if (!_opened || stream.generation == generation) stream.fail();
  }
}

class _Cancelled implements Exception {
  const _Cancelled();
}

class _TransferError implements Exception {
  const _TransferError(this.message);
  final String message;

  @override
  String toString() => message;
}

class _Chunk {
  _Chunk(this.start, this.end) {
    completer.future.ignore();
  }

  final int start;
  int end;
  final completer = Completer<Uint8List>();
  final hedge = Completer<void>();
  _Attempt? primary;

  /// mpv waits for this chunk: its transfers get less patience with stalls.
  bool urgent = false;

  int get length => end - start + 1;

  /// Asks for a second copy of the rest when the current one will not arrive in time: for
  /// the chunk mpv waits for, when it is projected to take long; for the ones right behind
  /// it, when they stalled.
  void considerHedge({required bool waited}) {
    final attempt = primary;
    if (attempt == null || hedge.isCompleted) return;
    if (!waited) {
      if (attempt.idleMs > 2000) hedge.complete();
      return;
    }
    final elapsed = attempt.elapsedMs;
    if (elapsed < 800) return;
    final remaining = attempt.length - attempt.received;
    if (remaining <= 0) return;
    final rate = attempt.received / elapsed;
    if (rate > 0 && remaining / rate < 1200) return;
    hedge.complete();
  }
}

/// One HTTP range request.
class _Attempt {
  _Attempt(this.transfer, this.chunk, this.node, this.start, this.end);

  final _Transfer transfer;
  final _Chunk chunk;
  final MediaNode node;
  final int start;
  int end;

  final _data = BytesBuilder(copy: false);
  int received = 0;
  final _watch = Stopwatch();
  int _lastData = 0;
  bool _cancelled = false;
  HttpClientRequest? _request;
  StreamSubscription<List<int>>? _subscription;
  Completer<void>? _body;

  static const _headersTimeout = Duration(seconds: 10);
  static const _stallMs = 8000;
  static const _urgentStallMs = 2500;
  static final _contentRange = RegExp(r'^bytes (\d+)-(\d+)/(\d+|\*)$');

  int get length => end - start + 1;
  int get elapsedMs => _watch.elapsedMilliseconds;
  int get idleMs => elapsedMs - _lastData;

  MediaSource get _source => transfer.session.source;

  /// Runs the request; true when all of [start]..[end] arrived. Never throws.
  Future<bool> run() async {
    node.inflight++;
    transfer._attempts.add(this);
    _watch.start();
    Timer? watchdog;
    try {
      final request = _request = await MultiThreadDownloader._client.getUrl(
        node.uri,
      );
      if (_cancelled) throw const _Cancelled();
      request.headers
        ..set(HttpHeaders.rangeHeader, 'bytes=$start-$end')
        ..set(HttpHeaders.userAgentHeader, BrowserUa.pc)
        ..set(HttpHeaders.refererHeader, '${HttpString.baseUrl}/');
      final response = await request.close().timeout(_headersTimeout);
      if (_cancelled) throw const _Cancelled();
      _checkHeaders(response);

      final body = _body = Completer<void>();
      _lastData = elapsedMs;
      watchdog = Timer.periodic(const Duration(seconds: 1), (_) {
        if (idleMs > (chunk.urgent ? _urgentStallMs : _stallMs) &&
            !body.isCompleted) {
          _subscription?.cancel();
          body.completeError(const _TransferError('stalled'));
        }
      });
      _subscription = response.listen(
        (data) {
          _lastData = elapsedMs;
          final room = length - received;
          if (data.length > room) {
            _data.add(data.sublist(0, room));
            received += room;
          } else {
            _data.add(data);
            received += data.length;
          }
        },
        onError: (Object e) {
          if (!body.isCompleted) body.completeError(e);
        },
        onDone: () {
          if (body.isCompleted) return;
          if (received == length) {
            body.complete();
          } else {
            body.completeError(const _TransferError('short body'));
          }
        },
        cancelOnError: true,
      );
      await body.future;
      _source.success(node, received, elapsedMs);
      return true;
    } catch (e) {
      _subscription?.cancel();
      _request?.abort();
      if (_cancelled) {
        _source.sample(node, received, elapsedMs);
      } else {
        _source.failure(node, received, elapsedMs);
        if (kDebugMode) debugPrint('btr: $node $start-$end: $e');
      }
      return false;
    } finally {
      watchdog?.cancel();
      _watch.stop();
      node.inflight--;
      transfer._attempts.remove(this);
    }
  }

  void _checkHeaders(HttpClientResponse response) {
    Never refuse(String message) => throw _TransferError(message);

    if (response.statusCode != HttpStatus.partialContent) {
      refuse('HTTP ${response.statusCode}');
    }
    final match = _contentRange.firstMatch(
      response.headers.value(HttpHeaders.contentRangeHeader) ?? '',
    );
    if (match == null) refuse('no Content-Range');
    final first = int.parse(match.group(1)!);
    final last = int.parse(match.group(2)!);
    final total = int.tryParse(match.group(3)!);
    if (first != start || last > end) refuse('wrong range $first-$last');
    if (last < end) {
      // Only the end of the file may cut a range short.
      if (total == null || last != total - 1) {
        refuse('short range $first-$last');
      }
      end = last;
    }
    if (total != null) transfer._onTotal(total);
  }

  /// The received bytes, or their first [count].
  Uint8List take([int? count]) {
    final bytes = _data.takeBytes();
    return count == null || count >= bytes.length
        ? bytes
        : Uint8List.sublistView(bytes, 0, count);
  }

  void cancel() {
    if (_cancelled) return;
    _cancelled = true;
    _subscription?.cancel();
    _request?.abort();
    if (_body case final body? when !body.isCompleted) {
      body.completeError(const _Cancelled());
    }
  }
}

/// Delivers the file from one position on, until mpv seeks or closes.
class _Transfer {
  _Transfer(this.session, this.generation, this.start) : _next = start;

  final _Session session;
  final int generation;
  final int start;

  final _chunks = Queue<_Chunk>();
  final _attempts = <_Attempt>{};
  int _next;
  int _running = 0;
  bool _cancelled = false;
  Completer<void>? _drain;

  MediaSource get source => session.source;

  // Queued in the native stream beyond mpv's own cache.
  static const _highWater = 8 * 1024 * 1024;
  static const _lowWater = 4 * 1024 * 1024;
  static const _firstChunk = 256 * 1024;
  static const _maxFailures = 8;

  int? get _last => source.size == null ? null : source.size! - 1;

  void _onTotal(int total) {
    if (source.size == null) {
      source.size = total;
      if (_chunks.isNotEmpty && _chunks.last.end > total - 1) {
        _chunks.last.end = total - 1;
      }
    }
    session._onSize(source.size!);
    _fill();
  }

  void _fill() {
    final threads = MultiThreadDownloader.threads;
    while (!_cancelled && _running < threads && _chunks.length < threads * 2) {
      final last = _last;
      final _Chunk chunk;
      MediaNode? node;
      if (last == null) {
        // The first response tells the size.
        if (_chunks.isNotEmpty) return;
        chunk = _Chunk(_next, _next + _firstChunk - 1);
      } else {
        if (_next > last) return;
        node = source.pick();
        chunk = _Chunk(_next, min(_next + source.chunkSizeFor(node) - 1, last));
      }
      _next = chunk.end + 1;
      _chunks.add(chunk);
      _running++;
      _download(chunk, node).whenComplete(() {
        _running--;
        _fill();
      });
    }
  }

  Future<void> _download(_Chunk c, [MediaNode? first]) async {
    final parts = BytesBuilder(copy: false);
    var offset = c.start;
    var failures = 0;
    var hedged = false;
    final tried = <MediaNode>{};

    void finish() {
      final bytes = parts.takeBytes();
      if (bytes.length == c.length) {
        c.completer.complete(bytes);
      } else {
        c.completer.completeError(const _TransferError('length mismatch'));
      }
    }

    while (!_cancelled) {
      final a = _Attempt(this, c, first ?? source.pick(tried), offset, c.end);
      first = null;
      c.primary = a;
      final aRun = a.run();
      bool aOk;
      if (hedged ||
          !await Future.any([
            aRun.then((_) => false),
            c.hedge.future.then((_) => true),
          ])) {
        aOk = await aRun;
      } else {
        // The copy that reaches the end first wins; the primary's bytes up to the cut are
        // kept either way.
        hedged = true;
        final cut = a.start + a.received;
        final node = source.pick({...tried, a.node});
        if (_cancelled || node == a.node || cut > c.end) {
          aOk = await aRun;
        } else {
          final h = _Attempt(this, c, node, cut, c.end);
          final hRun = h.run();
          final primaryFirst = await Future.any([
            aRun.then((_) => true),
            hRun.then((_) => false),
          ]);
          if (primaryFirst) {
            aOk = await aRun;
            if (aOk) {
              h.cancel();
            } else if (!_cancelled) {
              parts.add(a.take(cut - a.start));
              tried.add(a.node);
              if (await hRun) {
                parts.add(h.take());
                return finish();
              }
              if (_cancelled) return;
              parts.add(h.take());
              offset = cut + h.received;
              tried.add(h.node);
              failures += 2;
              if (failures >= _maxFailures) break;
              continue;
            }
          } else if (await hRun) {
            a.cancel();
            await aRun;
            parts
              ..add(a.take(cut - a.start))
              ..add(h.take());
            return finish();
          } else {
            aOk = await aRun;
          }
        }
      }
      if (aOk) {
        parts.add(a.take());
        return finish();
      }
      if (_cancelled) return;
      parts.add(a.take());
      offset += a.received;
      tried.add(a.node);
      if (++failures >= _maxFailures) break;
      if (tried.length >= source.nodes.length) tried.clear();
      await Future<void>.delayed(Duration(milliseconds: 150 * failures));
    }
    if (!_cancelled && !c.completer.isCompleted) {
      c.completer.completeError(
        _TransferError('range ${c.start}-${c.end} failed'),
      );
    }
  }

  Future<Uint8List> _await(_Chunk c) async {
    c.urgent = true;
    while (true) {
      try {
        return await c.completer.future.timeout(
          const Duration(milliseconds: 300),
        );
      } on TimeoutException {
        if (_cancelled) throw const _Cancelled();
        var index = 0;
        for (final chunk in _chunks.take(4)) {
          chunk.considerHedge(waited: index++ == 0);
        }
      }
    }
  }

  Future<void> run() async {
    final stream = session.stream;
    _fill();
    while (!_cancelled && _chunks.isNotEmpty) {
      final chunk = _chunks.first;
      final Uint8List data;
      try {
        data = await _await(chunk);
      } catch (e) {
        if (!_cancelled) {
          if (kDebugMode) debugPrint('btr: $e');
          session._fail(generation);
          cancel();
        }
        return;
      }
      if (_cancelled) return;
      _chunks.removeFirst();
      final queued = stream.push(data, generation: generation);
      if (queued < 0) return cancel();
      if (_last case final last? when chunk.end >= last) {
        stream.eof();
        return cancel();
      }
      _fill();
      if (queued > _highWater && stream.requestDrain(_lowWater) > _lowWater) {
        final drain = _drain = Completer<void>();
        await drain.future;
        _drain = null;
      }
    }
  }

  void _drained() {
    if (_drain case final drain? when !drain.isCompleted) drain.complete();
  }

  void cancel() {
    if (_cancelled) return;
    _cancelled = true;
    for (final attempt in _attempts.toList()) {
      attempt.cancel();
    }
    _chunks.clear();
    _drained();
  }
}
