import 'dart:async';
import 'dart:collection';
import 'dart:io';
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
        _trace('attached to player ${player.handle}');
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
    _trace('wrap $id: ${urls.map((e) => Uri.parse(e).host).join(', ')}');
    // Keep the recent ones: mpv reopens a URL when it reloads or seeks far.
    while (_sources.length > 16) {
      _sources.remove(_sources.keys.first);
    }
    return '$protocol://$id';
  }

  /// Adds the per-file mpv options [uri] needs when it contains URLs from [wrap].
  ///
  /// mpv treats stream callback protocols as unsafe, and since 0.41 an `edl://` playlist
  /// may only open safe streams, so the `btr://` parts of PiliPlus's video+audio EDL are
  /// refused ("No protocol handler found"). The EDL and its parts are made here, so unsafe
  /// streams are allowed for this file only; the option is reset with the next file.
  static void addFileOptions(String uri, Map<String, String> extras) {
    if (uri.contains('$protocol://')) {
      extras['load-unsafe-playlists'] = 'yes';
    }
    _trace(
      'file options for ${uri.length > 80 ? uri.substring(0, 80) : uri}: $extras',
    );
  }

  /// Serves [urls] as they are, without a player; for tests.
  @visibleForTesting
  static String debugServe(List<String> urls) {
    MpvStreamProtocol.handle(protocol, _onOpen);
    final id = _nextId++;
    _sources[id] = MediaSource(urls.map(MediaNode.new).toList());
    return '$protocol://$id';
  }

  /// Debug builds only: what the downloader does, prefixed `btr:`.
  static void _trace(String message) {
    if (kDebugMode) debugPrint('btr: $message');
  }

  static void _onOpen(MpvStream stream) {
    final id = int.tryParse(stream.uri.substring(protocol.length + 3));
    final source = id == null ? null : _sources[id];
    _trace(
      'open ${stream.uri} (source ${source == null ? 'unknown' : 'known'})',
    );
    if (source == null) {
      stream.fail();
      return;
    }
    _Session(stream, source);
  }
}

/// One stream mpv opened.
///
/// Downloads belong to the stream rather than to one read position: a seek keeps the
/// chunks that still help (lavf hops through a file's fragments while opening it, and
/// reads the index again), and starts small, so that a probe reading a few kilobytes does
/// not set off a full-width download that the next seek throws away.
class _Session {
  _Session(this.stream, this.source) {
    stream
      ..onSeek = _seek
      ..onDrain = (() => _delivery?._drained())
      ..onClose = _close;
    if (source.size case final size?) _onSize(size);
    _seek(0);
  }

  final MpvStream stream;
  final MediaSource source;
  final _chunks = SplayTreeMap<int, _Chunk>();
  _Delivery? _delivery;
  bool _opened = false;
  bool _closed = false;

  // After a seek, the first bytes come in small chunks, all at once; the very first one is
  // tiny, since a probe often needs only a box header there before seeking on.
  static const _probeChunk = 16 * 1024;
  static const _startupChunk = 80 * 1024;
  static const _startupSpan = _probeChunk + 3 * _startupChunk;
  // Finished chunks kept behind the reader, for jumps back.
  static const _keepBehind = 4 * 1024 * 1024;
  // Chunks further ahead of a new position than this are dropped.
  static const _keepAhead = 16 * 1024 * 1024;

  int? get _last => source.size == null ? null : source.size! - 1;

  void _seek(int offset) {
    MultiThreadDownloader._trace(
      '${stream.uri} seek $offset gen ${stream.generation}',
    );
    _delivery?.stop();
    _delivery = null;
    if (_closed) return;
    _prune(offset);
    if (_opened && offset >= source.size!) return;
    _delivery = _Delivery(this, stream.generation, offset)..run();
  }

  void _close() {
    MultiThreadDownloader._trace('${stream.uri} closed');
    _closed = true;
    _delivery?.stop();
    _delivery = null;
    for (final chunk in _chunks.values) {
      chunk.cancel();
    }
    _chunks.clear();
  }

  void _onTotal(int total) {
    if (source.size == null) {
      source.size = total;
      for (final chunk in _chunks.values) {
        if (chunk.end > total - 1) chunk.end = total - 1;
      }
    }
    _onSize(source.size!);
    _delivery?.fill();
  }

  void _onSize(int size) {
    if (_opened) return;
    MultiThreadDownloader._trace('${stream.uri} opened, size $size');
    _opened = true;
    stream.open(size);
  }

  void _fail(int generation) {
    MultiThreadDownloader._trace(
      '${stream.uri} FAILED gen $generation (opened: $_opened)',
    );
    if (!_opened || stream.generation == generation) stream.fail();
  }

  _Chunk? _chunkAt(int pos) {
    final key = _chunks.lastKeyBefore(pos + 1);
    if (key == null) return null;
    final chunk = _chunks[key]!;
    return chunk.end >= pos ? chunk : null;
  }

  /// The chunks from the one holding [pos] on, as long as they follow each other.
  Iterable<_Chunk> _run(int pos) sync* {
    var chunk = _chunkAt(pos);
    while (chunk != null) {
      yield chunk;
      chunk = _chunks[chunk.end + 1];
    }
  }

  /// Drops the chunks that no longer help at [pos]: unfinished ones behind it, finished
  /// ones behind it beyond [_keepBehind], and any beyond [_keepAhead].
  void _prune(int pos) {
    var behind = 0;
    for (final chunk in _chunks.values.toList().reversed) {
      if (chunk.end < pos) {
        if (!chunk.done || (behind += chunk.length) > _keepBehind) {
          _drop(chunk);
        }
      } else if (chunk.start > pos + _keepAhead) {
        _drop(chunk);
      }
    }
  }

  void _drop(_Chunk chunk) {
    if (_chunks[chunk.start] == chunk) _chunks.remove(chunk.start);
    chunk.cancel();
  }

  /// Starts the missing chunks from [pos] on: within [_startupSpan] while [startup],
  /// otherwise up to twice the thread count ahead, with at most that many running.
  void _fill(int pos, {required bool startup}) {
    if (_closed) return;
    final threads = MultiThreadDownloader.threads;
    var running = 0;
    for (final chunk in _chunks.values) {
      if (!chunk.done) running++;
    }
    final last = _last;
    var cursor = pos;
    var ahead = 0;
    while (running < threads) {
      if (last != null && cursor > last) return;
      if (startup ? cursor - pos >= _startupSpan : ahead >= threads * 2) return;
      if (_chunkAt(cursor) case final chunk?) {
        cursor = chunk.end + 1;
        ahead++;
        continue;
      }
      // Until the first response tells the size, one request at a time.
      if (last == null && _chunks.isNotEmpty) return;
      MediaNode? node;
      var size = cursor == pos ? _probeChunk : _startupChunk;
      if (!startup && last != null) {
        node = source.pick();
        size = source.chunkSizeFor(node);
      }
      var end = cursor + size - 1;
      if (_chunks.firstKeyAfter(cursor) case final next? when end >= next) {
        end = next - 1;
      }
      if (last != null && end > last) end = last;
      final chunk = _chunks[cursor] = _Chunk(this, cursor, end);
      chunk.download(node).whenComplete(() => _delivery?.fill());
      running++;
      ahead++;
      cursor = end + 1;
    }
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
  _Chunk(this.session, this.start, this.end) {
    completer.future.ignore();
  }

  final _Session session;
  final int start;
  int end;
  final completer = Completer<Uint8List>();
  final hedge = Completer<void>();
  final _attempts = <_Attempt>{};
  _Attempt? primary;
  bool done = false;
  bool cancelled = false;

  /// mpv waits for this chunk: its transfers get less patience with stalls.
  bool urgent = false;

  static const _maxFailures = 8;

  int get length => end - start + 1;
  MediaSource get source => session.source;

  void cancel() {
    if (cancelled || done) return;
    cancelled = true;
    for (final attempt in _attempts.toList()) {
      attempt.cancel();
    }
  }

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

  /// Downloads the chunk, resuming and hedging as needed; [first] is the node to start on.
  Future<void> download([MediaNode? first]) async {
    final parts = BytesBuilder(copy: false);
    var offset = start;
    var failures = 0;
    var hedged = false;
    final tried = <MediaNode>{};

    void finish() {
      final bytes = parts.takeBytes();
      if (bytes.length == length) {
        done = true;
        completer.complete(bytes);
      } else {
        fail(const _TransferError('length mismatch'));
      }
    }

    while (!cancelled) {
      final a = _Attempt(this, first ?? source.pick(tried), offset, end);
      first = null;
      primary = a;
      final aRun = a.run();
      bool aOk;
      if (hedged ||
          !await Future.any([
            aRun.then((_) => false),
            hedge.future.then((_) => true),
          ])) {
        aOk = await aRun;
      } else {
        // The copy that reaches the end first wins; the primary's bytes up to the cut are
        // kept either way.
        hedged = true;
        final cut = a.start + a.received;
        final node = source.pickProven({...tried, a.node});
        if (cancelled || node == a.node || cut > end) {
          aOk = await aRun;
        } else {
          final h = _Attempt(this, node, cut, end);
          final hRun = h.run();
          final primaryFirst = await Future.any([
            aRun.then((_) => true),
            hRun.then((_) => false),
          ]);
          if (primaryFirst) {
            aOk = await aRun;
            if (aOk) {
              h.cancel();
            } else if (!cancelled) {
              parts.add(a.take(cut - a.start));
              tried.add(a.node);
              if (await hRun) {
                parts.add(h.take());
                return finish();
              }
              if (cancelled) return;
              parts.add(h.take());
              offset = cut + h.received;
              tried.add(h.node);
              failures += 2;
              if (failures >= _maxFailures) break;
              continue;
            }
          } else if (await hRun) {
            // Not awaited: a primary still connecting cannot be interrupted, and would hold
            // the chunk until the connection timeout. Its bytes up to the cut are buffered.
            a.cancel();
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
      if (cancelled) return;
      parts.add(a.take());
      offset += a.received;
      tried.add(a.node);
      if (++failures >= _maxFailures) break;
      if (tried.length >= source.nodes.length) tried.clear();
      await Future<void>.delayed(Duration(milliseconds: 150 * failures));
    }
    if (!cancelled) fail(_TransferError('range $start-$end failed'));
  }

  void fail(Object error) {
    if (session._chunks[start] == this) session._chunks.remove(start);
    if (!completer.isCompleted) completer.completeError(error);
  }
}

/// One HTTP range request.
class _Attempt {
  _Attempt(this.chunk, this.node, this.start, this.end);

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

  MediaSource get _source => chunk.session.source;

  /// Runs the request; true when all of [start]..[end] arrived. Never throws.
  Future<bool> run() async {
    node.inflight++;
    chunk._attempts.add(this);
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
      // A connection that fails is the host's fault even when the attempt was cancelled
      // meanwhile (a faster copy won while this one was still connecting).
      if (_cancelled &&
          e is! SocketException &&
          e is! HandshakeException &&
          e is! TimeoutException) {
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
      chunk._attempts.remove(this);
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
    if (total != null) chunk.session._onTotal(total);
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

/// Hands the file to mpv from one position on, until mpv seeks or closes.
class _Delivery {
  _Delivery(this.session, this.generation, this.pos);

  final _Session session;
  final int generation;
  int pos;

  final _watch = Stopwatch()..start();
  bool _stopped = false;
  // Small chunks only, until mpv shows it reads on rather than probing.
  bool _startup = true;
  Completer<void>? _drain;

  // Queued in the native stream beyond mpv's own cache.
  static const _highWater = 8 * 1024 * 1024;
  static const _lowWater = 4 * 1024 * 1024;

  void fill() {
    if (!_stopped) session._fill(pos, startup: _startup);
  }

  Future<Uint8List> _await(_Chunk c) async {
    c.urgent = true;
    while (true) {
      try {
        return await c.completer.future.timeout(
          const Duration(milliseconds: 300),
        );
      } on TimeoutException {
        if (_stopped || c.cancelled) throw const _Cancelled();
        var index = 0;
        for (final chunk in session._run(pos).take(4)) {
          chunk.considerHedge(waited: index++ == 0);
        }
      }
    }
  }

  Future<void> _waitDrain(int below) async {
    if (session.stream.requestDrain(below) <= below) return;
    final drain = _drain = Completer<void>();
    await drain.future;
    _drain = null;
  }

  Future<void> run() async {
    final stream = session.stream;
    var delivered = 0;
    fill();
    while (!_stopped) {
      var chunk = session._chunkAt(pos);
      if (chunk == null) {
        fill();
        chunk = session._chunkAt(pos);
      }
      final Uint8List data;
      try {
        if (chunk == null) throw const _TransferError('nothing to download');
        data = await _await(chunk);
      } catch (e) {
        if (!_stopped) {
          if (kDebugMode) debugPrint('btr: $e');
          session._fail(generation);
          stop();
        }
        return;
      }
      if (_stopped) return;
      final from = pos - chunk.start;
      final slice = from == 0 ? data : Uint8List.sublistView(data, from);
      final queued = stream.push(slice, generation: generation);
      if (delivered == 0) {
        MultiThreadDownloader._trace(
          '${stream.uri} gen $generation first bytes after '
          '${_watch.elapsedMilliseconds} ms',
        );
      }
      if (queued < 0) return stop();
      pos = chunk.end + 1;
      delivered += slice.length;
      if (session._last case final last? when pos > last) {
        stream.eof();
        return stop();
      }
      session._prune(pos);
      if (_startup && delivered >= _Session._startupSpan) {
        // Full width once mpv has consumed most of it, rather than seeking away.
        await _waitDrain(_Session._startupChunk);
        if (_stopped) return;
        _startup = false;
      }
      fill();
      if (queued > _highWater) {
        await _waitDrain(_lowWater);
      }
    }
  }

  void _drained() {
    if (_drain case final drain? when !drain.isCompleted) drain.complete();
  }

  void stop() {
    _stopped = true;
    _drained();
  }
}
