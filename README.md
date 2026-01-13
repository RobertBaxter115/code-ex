# PubSub

In-memory real-time bidirectional PubSub server using WebSockets.

## Usage

```bash
make run
```

Connect via WebSocket at `ws://localhost:8080/ws`. Messages sent by any client are broadcast to all other connected clients.

## Testing

```bash
make test
```
