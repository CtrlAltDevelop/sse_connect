// The landing page's demo: the real client against a server simulated in the
// page, with buttons to break the connection.
import 'dart:async';
import 'dart:js_interop';

import 'package:sse_connect/sse_connect.dart';
import 'package:web/web.dart' as web;

import 'demo_server.dart';

const int _maxLogLines = 200;

final DemoServer _server =
    DemoServer(onLog: (String line) => _append('requests', line));
StreamSubscription<SseEvent>? _subscription;

web.HTMLElement _byId(String id) =>
    web.document.getElementById(id)! as web.HTMLElement;

void main() {
  _on('toggle', 'click',
      () => _subscription == null ? _connect() : _disconnect());
  _on('drop', 'click', _server.dropConnections);
  _on('down', 'change', () {
    _server.isDown = (_byId('down') as web.HTMLInputElement).checked;
    if (_server.isDown) _server.dropConnections();
  });
  _connect();
}

void _on(String id, String type, void Function() handler) =>
    _byId(id).addEventListener(type, ((web.Event _) => handler()).toJS);

void _connect() {
  _byId('toggle').textContent = 'Disconnect';
  _showState('Connecting…', isOnline: false);
  _subscription = sseConnect(
    Uri.parse('https://demo.invalid/prices'),
    client: _server,
    reconnect: const SseReconnect(initialDelay: Duration(seconds: 2)),
    onOpen: () => _showState('Connected', isOnline: true),
    onReconnect: (int attempt, Duration delay, SseException? error) {
      final String seconds = (delay.inMilliseconds / 1000).toStringAsFixed(1);
      _showState('Attempt $attempt in $seconds s', isOnline: false);
    },
  ).listen(
    (SseEvent event) => _append('events', '#${event.id}  ${event.data}'),
    onError: (Object error) => _append('events', '$error'),
  );
}

void _disconnect() {
  unawaited(_subscription?.cancel());
  _subscription = null;
  _byId('toggle').textContent = 'Connect';
  _showState('Disconnected', isOnline: false);
}

void _showState(String text, {required bool isOnline}) {
  final web.HTMLElement state = _byId('state');
  state.textContent = text;
  state.className = isOnline ? 'ok' : 'bad';
  (_byId('drop') as web.HTMLButtonElement).disabled = !isOnline;
}

void _append(String id, String line) {
  final web.HTMLElement log = _byId(id);
  log.append('$line\n'.toJS);
  while (log.childNodes.length > _maxLogLines) {
    log.removeChild(log.firstChild!);
  }
  log.scrollTop = log.scrollHeight.toDouble();
}
