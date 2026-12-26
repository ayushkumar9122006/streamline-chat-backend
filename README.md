# StreamLine

**A real-time chat backend that delivers messages over WebSockets and saves them through Kafka.**

A chat server has two jobs with different needs: showing a message immediately, and storing it safely. StreamLine separates them. The WebSocket handler publishes each message to Kafka and broadcasts it to the room, while a consumer writes it to PostgreSQL and retries if the database fails.

## Architecture

```mermaid
flowchart LR
    C[Clients] <-->|WebSocket| G[FastAPI gateway]
    C -->|REST| G
    G -->|"key = room_id"| K[[Kafka<br/>workspace-messages]]
    K --> W[Consumer]
    W -->|save| P[(PostgreSQL)]
    W -->|"after 3 failed tries"| Q[[Dead-letter topic]]
    G <-->|presence, typing| R[(Redis)]
    G -->|accounts, rooms, history| P
```

## Design decisions

- **Order within a room.** The room id is the Kafka message key, so a room's messages go to one partition and are consumed in order.
- **A failed write does not block the queue.** The consumer tries three times with a growing delay, then sends the message and its error to a dead-letter topic and moves on.
- **Typing indicators expire by themselves.** They are Redis keys with a 5-second lifetime, so a dropped connection does not leave someone "typing" forever.
- **Local development without every service.** If Redis or Kafka is unreachable, the app still starts. Presence falls back to memory; without Kafka, messages are broadcast but not saved.

## Run it

```bash
git clone https://github.com/ayushkumar9122006/streamline-chat-backend.git
cd streamline-chat-backend
docker compose up --build
```

This starts the API, Kafka, ZooKeeper, Redis and PostgreSQL. API documentation is at <http://localhost:8080/docs>. The compose file contains development passwords; replace them, and `SECRET_KEY`, before using it anywhere else.

## Use it

1. Register and log in under `/api/v1/auth` to get a token.
2. Create or join a room under `/api/v1/rooms`.
3. Connect to `ws://localhost:8080/ws/chat/{room_id}?token=<token>` and send JSON:

```json
{"action": "message", "content": "Hello"}
```

| Action | Effect |
|---|---|
| `message` | Publishes to Kafka, broadcasts to the room and returns an acknowledgement |
| `typing_start`, `typing_stop` | Tells the others in the room |
| `ping` | Returns `pong` |

Message history is paginated, with `limit`, `offset` and `before_id`. Exact paths and schemas are in `/docs`.

## Structure

```text
app/
  api/v1/endpoints/   auth, rooms, message history
  websockets/         connection manager and chat endpoint
  kafka/              producer, consumer, dead-letter handler
  redis/              presence and typing
  models/, core/      tables, schemas, settings, security
tests/
```

Built with FastAPI, aiokafka, SQLAlchemy 2 (async), Redis and PostgreSQL 15.

## Tests

```bash
pip install -r requirements.txt
pytest
```

There are 8 tests: accounts, rooms, history paging, the Kafka message key, dead-letter routing and a WebSocket session. They use no running Kafka or Redis.

## Limitations

- **One server process only.** Broadcasts reach clients connected to the same process. Running several would need a shared channel, such as Redis pub/sub.
- **Rooms are not private.** Any signed-in user who knows a room id can connect to it, and read its history.
- **Presence expires after 60 seconds**, because nothing renews the key during a long connection.
- A crash between saving a message and committing its Kafka offset can store the message twice.

## Licence

MIT; see [LICENCE.txt](LICENCE.txt), copyright (c) 2025 Xavier Cañadas.
