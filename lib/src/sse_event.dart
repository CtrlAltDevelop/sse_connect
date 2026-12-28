/// One event received from the server.
class SseEvent {
  /// Creates an event.
  const SseEvent({required this.data, this.event = 'message', this.id = ''});

  /// The event's name, `message` when the server gives none.
  final String event;

  /// The payload, with multiple `data:` lines joined by a line break.
  final String data;

  /// The last event id the server had sent when this event arrived, or `''`.
  ///
  /// It carries over from earlier events, as the specification requires. Store
  /// it to resume later through the `lastEventId` argument of `sseConnect`.
  final String id;

  @override
  String toString() => 'SseEvent(event: $event, id: $id, data: $data)';
}
