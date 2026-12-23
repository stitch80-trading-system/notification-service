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
- Deliveries are recorded in `notification_log`, unique on `(event_id, user_id)`. A user who is
  already logged as `SENT` for an event is skipped, so a redelivered record is not sent twice.
- Offsets are committed manually, after a polled batch has been processed. A new consumer group
  starts at the latest offset, so old signals are not replayed to subscribers.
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
| `health.port` | `HEALTH_PORT` | `8188` |
| `metrics.port` | `METRICS_PORT` | `8091` |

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

`./gradlew test` runs the unit tests only. They cover message formatting, the disclaimer and the
consumer's readiness flag, and need no Kafka, database or Telegram access. Signal delivery, the
repository and the bot handlers have no tests.

Endpoints while running:

- `GET :8188/health` returns 200 if the database is reachable.
- `GET :8188/ready` returns 200 while the consumer loop is running and had partitions assigned at its
  last poll, and 503 otherwise.
- `GET :8091/metrics` exposes Prometheus metrics.

## Limitations

- In the default configuration no signals reach this service: the signal engine ships with
  `ema-wave.forward-signals = false` (`EMA_WAVE_FORWARD_SIGNALS`).
- Telegram send failures are only partly detected. The result of the send call is not checked, so
  a message that Telegram rejected is still logged as `SENT` and is not retried.
- If processing a record fails (for example, the database is unreachable), the error is logged and
  the offset is still committed, so that signal is not delivered later.
- Asset display names and the Hyperliquid label are matched on bare coin names such as `GOLD`.
  Symbols with a builder-dex prefix such as `XYZ:GOLD` are shown as is, without an exchange line.
- Price formatting uses the JVM default locale.

## License

[MIT](LICENSE)
