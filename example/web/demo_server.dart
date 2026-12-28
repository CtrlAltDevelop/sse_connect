import 'dart:async';
import 'dart:convert';
import 'dart:math';

import 'package:http/http.dart' as http;

/// An SSE server living in the page, reached as an [http.Client].
///
/// It produces a price every [_interval] whether or not anyone is connected,
/// and replays what a returning client missed.
class DemoServer extends http.BaseClient {
  /// Creates a server that reports each request and response to [onLog].
  DemoServer({required this.onLog}) {
    Timer.periodic(_interval, (_) => _produce());
  }

  static const Duration _interval = Duration(milliseconds: 900);
  static const int _historyLength = 50;

  /// Told one line about each request and response.
  final void Function(String line) onLog;

  /// Whether to answer every request with a 503.
  bool isDown = false;

  final Random _random = Random();
  final Set<StreamController<List<int>>> _connections =
      <StreamController<List<int>>>{};
  List<(int, String)> _history = const <(int, String)>[];
  int _lastId = 0;
  double _price = 64000;

  /// Cuts every open connection, as a failing network would.
  void dropConnections() {
    for (final StreamController<List<int>> connection
        in _connections.toList()) {
      connection.addError(http.ClientException('connection lost'));
      unawaited(connection.close());
    }
  }

  @override
  Future<http.StreamedResponse> send(http.BaseRequest request) async {
    final String? lastEventId = request.headers['Last-Event-ID'];
    onLog('${request.method} ${request.url.path}'
        '${lastEventId == null ? '' : '  Last-Event-ID: $lastEventId'}');
    if (isDown) {
      onLog('  503');
      return http.StreamedResponse(const Stream<List<int>>.empty(), 503);
    }

    final int seen = int.tryParse(lastEventId ?? '') ?? _lastId;
    final List<(int, String)> missed =
        _history.where(((int, String) entry) => entry.$1 > seen).toList();
    onLog('  200${missed.isEmpty ? '' : ', replaying ${missed.length}'}');

    late final StreamController<List<int>> connection;
    connection = StreamController<List<int>>(
      onCancel: () {
        _connections.remove(connection);
        onLog('  closed');
      },
    );
    _connections.add(connection);
    missed.map(_encode).forEach(connection.add);
    return http.StreamedResponse(
      connection.stream,
      200,
      headers: const <String, String>{'content-type': 'text/event-stream'},
    );
  }

  void _produce() {
    _price += _random.nextDouble() * 40 - 20;
    final (int, String) entry = (++_lastId, 'BTC ${_price.toStringAsFixed(2)}');
    _history = <(int, String)>[
      ..._history.skip(max(0, _history.length - _historyLength + 1)),
      entry,
    ];
    for (final StreamController<List<int>> connection in _connections) {
      connection.add(_encode(entry));
    }
  }

  List<int> _encode((int, String) entry) =>
      utf8.encode('id: ${entry.$1}\nevent: price\ndata: ${entry.$2}\n\n');
}
