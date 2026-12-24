# Notification Service

[![CI](https://github.com/stitch80-trading-system/notification-service/actions/workflows/ci.yml/badge.svg?branch=develop)](https://github.com/stitch80-trading-system/notification-service/actions/workflows/ci.yml)

> [!WARNING]
> **Portfolio project. Not for real trading.**
> This repository is part of a trading system built as a systems-engineering example.
> It is not financial advice and must not be used to trade real money. The strategy it
> implements was reviewed and **failed** its own pre-registered test
> ([review](https://github.com/stitch80-trading-system/docs/blob/main/reports/2026-12-22-ema-wave-go-no-go-review.md)).
> The system only generates signals; it contains no order-execution code. It is provided
> as is, with no warranty, and the author accepts no liability for any use of it.

A Kotlin service that consumes trading signals from Kafka, formats them and delivers them to
approved subscribers over Telegram. It also handles subscription requests and admin approval.
Signal messages, `/start` replies and the approval notice end with a disclaimer. Replies to
`/stop` and `/status`, rejection and revocation notices, and admin messages do not carry it.

Part of a multi-repository system; the architecture and reports are in the [docs repository](https://github.com/stitch80-trading-system/docs).

## How it works

```mermaid
flowchart LR
    engine[Signal engine] -->|Avro SignalEvent| topic[(Kafka topic: signals)]
    registry[Schema Registry] -.-> consumer
    topic --> consumer[SignalConsumer]
    consumer --> formatter[MessageFormatter]
    formatter --> bot[TelegramBot]
    bot <--> telegram[Telegram Bot API]
    consumer <--> db[(PostgreSQL / TimescaleDB)]
    bot <--> db
```

- `SignalConsumer` polls the signals topic and sends each signal to every user with status
  `APPROVED`.
- Deliveries are recorded in `notification_log`, unique on `(event_id, user_id)`: `SENT` once
  Telegram accepts the message, otherwise `FAILED`. A user who is already logged as `SENT` for an
  event is skipped, so a redelivered record is not sent twice.
- What happens after a failed send depends on what is known about delivery:

  | Failure | Handling |
  |---|---|
  | 400, 403 and other 4xx | Logged `FAILED`, not retried |
  | Telegram not reached (connection refused, DNS, no route, TLS handshake, connect timeout) or HTTP 5xx | Attempted up to 3 times (1 s, then 2 s), then the whole record is read again. Never `FAILED` |
  | 429 or 420 | Retried after the time Telegram asks for; see below |
  | Delivery unknown (read timeout, connection lost after the request, unreadable error reply) | One attempt per pass, again after 5, 10, 20, 40, then 60 s; `FAILED` after 5 attempts (`DELIVERY_MAX_DEFERRALS`) |
  | HTTP 2xx with an unreadable body | Logged `SENT`, with a warning |

  A failure with unknown delivery can therefore give a user up to `DELIVERY_MAX_DEFERRALS` copies
  before the user is marked `FAILED`, and an outage that shows up as read timeouts does end in
  `FAILED` for the signals in flight.
- No send or retry delay starts more than 60 s after a polled batch began; what is left is read
  again.
- A rate limited chat whose retries are used up or do not fit is set aside and the other users are
  served first. The record stays uncommitted and is read again after the shortest wait (at most
  60 s), when only the users still waiting are tried. After 5 such deferrals the user is logged as
  `FAILED`. Two users in a row being rate limited is taken as a limit on the bot: the pass stops,
  the whole record is read again later and nobody is failed. With a single approved user the two
  cannot be told apart, so the cap applies.
- A rejected or malformed bot token (401, 404) or a conflicting use of the bot (409) marks nothing
  as `FAILED`: the signal is read again every 5 s until the fault is repaired. The stalled signals
  are then delivered late; each message carries the signal's own timestamp.
- Offsets are committed manually. If a record cannot be processed (for example, the database is
  unreachable, or the schema registry is unreachable, refuses the credentials or limits the rate),
  only the records before it are committed, and it is read again after 5 s. A record that can never
  be processed (no value, a missing or invalid field, undecodable bytes, a schema the registry does
  not have, data the database rejects with SQLState class 22) is logged and skipped; any other
  deserialization or database failure is read again. Text fields must be non-blank, at most 64
  characters and free of NUL, `eventId` must be a UUID, and the timestamp must be positive. A failed commit is
  logged and the consumer carries on. A new consumer group starts at the latest offset, so old
  signals are not replayed to subscribers.
- A symbol with a builder-dex prefix such as `XYZ:GOLD` is named by its coin, with the full symbol
  kept in the message.
- `TelegramBot` uses long polling, so no inbound endpoint is needed for Telegram. Messages are
  plain text.
- User state is kept in `notification_users`:
  `PENDING`, `APPROVED`, `REJECTED`, `UNSUBSCRIBED` or `REVOKED`.

## Bot commands

| Command | Who | Effect |
|---|---|---|
| `/start` | anyone | Request access. Re-activates an unsubscribed user without a new approval; a rejected or revoked user needs approval again |
| `/stop` | approved user | Unsubscribe |
| `/status` | anyone | Show own status |
| `/approve <telegram_id>` | admin | Approve a user |
| `/reject <telegram_id>` | admin | Reject a user |
| `/revoke <telegram_id>` | admin | Revoke access |
| `/users` | admin | List users grouped by status |

A user other than an admin is served at most one command a second. A command sent sooner is
ignored: it changes nothing and gets no reply.

Admins also receive each access request with inline Approve and Reject buttons. An admin who wants
to receive signals must subscribe and be approved like any other user.

## Configuration

Defaults are in [`src/main/resources/application.conf`](src/main/resources/application.conf)
(HOCON, under `app`). Each key below can be overridden by an environment variable.

| Key | Environment variable | Default |
|---|---|---|
| `kafka.bootstrap-servers` | `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` |
| `kafka.schema-registry-url` | `SCHEMA_REGISTRY_URL` | `http://localhost:8081` |
| `kafka.signals-topic` | `KAFKA_SIGNALS_TOPIC` | `signals` |
| `kafka.consumer-group` | `KAFKA_CONSUMER_GROUP` | `notification-service` |
| `database.url` | `DB_URL` | `jdbc:postgresql://localhost:5432/trading_data` |
| `database.username` | `DB_USERNAME` | local development value |
| `database.password` | `DB_PASSWORD` | local development value |
| `telegram.bot-token` | `TELEGRAM_BOT_TOKEN` | none, required |
| `telegram.admin-ids` | `TELEGRAM_ADMIN_IDS` (comma-separated) | empty |
| `delivery.max-attempts` | `DELIVERY_MAX_ATTEMPTS` | `3` |
| `delivery.initial-backoff-ms` | `DELIVERY_INITIAL_BACKOFF_MS` (doubles after each retry) | `1000` |
| `delivery.max-deferrals` | `DELIVERY_MAX_DEFERRALS` | `5` |
| `health.port` | `HEALTH_PORT` | `8188` |
| `metrics.port` | `METRICS_PORT` | `8091` |

`delivery.max-attempts` and `delivery.max-deferrals` must be at least 1, the backoff must not be
negative, and the delays together must not exceed 30 s; otherwise the service does not start.

[`.env.example`](.env.example) lists the variables with placeholder values, for example
`TELEGRAM_BOT_TOKEN=your_telegram_bot_token` and `TELEGRAM_ADMIN_IDS=123456789,987654321`.
The service does not read `.env` files itself; export the variables into the environment.

## Infrastructure

The service needs Kafka, Confluent Schema Registry, PostgreSQL (TimescaleDB in this system) and a
Telegram bot token. The [devops repository](https://github.com/stitch80-trading-system/devops)
contains the Docker Compose stack, including Prometheus and Grafana, and the database schema
(`docker/init-scripts/002-notification-schema.sql`). The service itself runs on the host, not in
that stack.

## Build, run and test

JDK 21 is required.

```bash
./gradlew build          # compile and run the unit tests
cp .env.example .env     # then fill in real values; .env is ignored by git
set -a; . ./.env; set +a
./gradlew run
```

`./gradlew test` runs the unit tests only. They cover message formatting, the disclaimer, signal
delivery (retries, deadlines and offset handling, with a mock Kafka consumer), the delivery
settings, the delivery log statement, the command limit and the consumer's readiness flag, and need no
Kafka, database or Telegram access. The bot's command handling is otherwise untested, and no test
runs SQL against a database.

Endpoints while running:

- `GET :8188/health` returns 200 if the database is reachable.
- `GET :8188/ready` returns 200 while the consumer loop is running and had partitions assigned at its
  last poll, and 503 otherwise.
- `GET :8091/metrics` exposes Prometheus metrics.

## Limitations

- In the default configuration no signals reach this service: the signal engine ships with
  `ema-wave.forward-signals = false` (`EMA_WAVE_FORWARD_SIGNALS`).
- Delivery is at-least-once, and a user can get a message twice: after a failure with unknown
  delivery (see above), or when a send not yet written to `notification_log` (the database is
  failing) is lost with a restart. Deferral counts are held in memory, so a restart or a consumer
  group rebalance starts them again.
- Users are served one after another on one thread, so one slow send delays all the others.
- These conditions hold a partition, so that later signals wait:
  - Telegram not reached, or answering 5xx, for everyone or for one chat: as long as it lasts. A
    single such chat blocks later users until it succeeds or the user is revoked.
  - An unreadable error reply or another failure with unknown delivery: until the user's attempts
    reach the cap.
  - A rate limited chat: 5 deferrals, each lasting the `retry_after` Telegram asks for plus the
    waits made inside a batch before it. Chats limited in a row are held with no cap.

  Each failed attempt counts in `notification_telegram_api_errors_total`, and each deferral is
  logged as a warning with its reason.
- Worst case between two Kafka polls is about 225 s, within `max.poll.interval.ms` (300 s): 60 s
  batch deadline, one attempt of 45 s (15 s each to connect, write and read), a 60 s offset commit
  and a 60 s pause; these do not all occur on one path. Database queries that are slow but succeed
  are not bounded. The Telegram library offers no limit on a whole call, so an attempt that tries
  several addresses or gets its response in small pieces can take longer. If the consumer is dropped
  from the group for that, it rejoins and reads from the last commit.

## License

[MIT](LICENSE)
