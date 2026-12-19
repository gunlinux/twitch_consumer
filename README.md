# twitch_consumer

Rust multi-user Twitch chat consumer: every Twitch account authorized via OAuth is stored in PostgreSQL;
the service opens one EventSub WebSocket + `channel.chat.message` subscription per user and publishes chat
messages to NATS JetStream `CHAT_MESSAGES` (subject `chat.messages.twitch`). The same process also serves the
OAuth callback HTTP server (`TWITCH_REDIRECT_URI` path, bound to `OAUTH_BIND_HOST:OAUTH_BIND_PORT`).

```
Twitch EventSub WebSocket (one per user) ─► twitch_consumer ─► NATS JetStream CHAT_MESSAGES
                                                                └─► stream_stats_consumer ─► stream_stats

PostgreSQL (users + twitch_tokens) ▲ OAuth callback server writes users/tokens
```

## Configuration

- `TWITCH_CLIENT_ID`, `TWITCH_CLIENT_SECRET` — required Twitch app credentials
- `TWITCH_REDIRECT_URI` — public callback URL (`http://localhost:17563`); a `GET` without `code`/`error`
  redirects to Twitch authorization, the callback stores the user + token
- `OAUTH_BIND_HOST` / `OAUTH_BIND_PORT` — local bind address, default `127.0.0.1:17563`
- `DATABASE_URL` — PostgreSQL DSN, default `postgresql://postgres:example@localhost:5432/twitch_consumer`
- `USERS_RESYNC_INTERVAL` — seconds between DB re-scans for newly authorized users, default `60.0`
- `NATS_URL` — default `nats://app:password@localhost:4222`
- `NATS_STREAM` — default `CHAT_MESSAGES`
- `NATS_SUBJECT` — default `chat.messages.twitch`
- `SENTRY_DSN` — optional, reports to `bugs.gunlinux.ru`

Schema (`users`, `twitch_tokens`) is created idempotently on startup; existing data is preserved.
If the stream does not exist, the producer declares it (subjects `chat.messages.>`, 1 GiB, 7 days, 120s dedup).

## Authorize an account

With the service running, open `TWITCH_REDIRECT_URI` in a browser. After Twitch approval the user and token are
stored and the consumer starts watching that channel within `USERS_RESYNC_INTERVAL` seconds (no restart needed).
Tokens are refreshed automatically near expiry.

## Message format

`MessageCreate` JSON; `source` is always `0` (twitch), `stream_id`/`channel_id` are the broadcaster user id:

```json
{
  "body": "hello",
  "source": 0,
  "message_id": "twitch-msg-id",
  "author_id": "123456789",
  "author": "Viewer",
  "stream_id": "987654321",
  "channel_id": "987654321"
}
```

`author_id` falls back to `author`. Duplicate suppression uses `Nats-Msg-Id: TWITCH:<message_id>`.
System/status messages from providers are logged at INFO, not published.

## Development

```bash
make build
make test
make lint
make format
```

## Deployment

GitHub Actions (`ci` → `Deploy to Server`) builds `gunlinuxloki/twitch_consumer:<sha7>` and runs
`.github/deploy.sh` on `gunlinux.ru` (`twitch_consumer.service`, `--network host`, env file
`/home/loki/projects/twitch_consumer/.env`).
