# Freyr hosted ModFlow engine

Freyr's Next.js application is the user interface and notification inbox. This service runs the existing Python ModFlow engine and is the only source of trading decisions.

## Runtime

- Container: `Dockerfile.freyr`
- API: `orderflow_system.freyr_service:app`
- Instrument: `XAUUSDT`; Binance USDⓈ-M is primary, with Hyperliquid `xyz:GOLD` as fallback
- Trial mode: all weekdays and sessions; session and MTF alignment gates disabled
- Feed selection: checks Binance `XAUUSDT` at startup and switches to Hyperliquid `xyz:GOLD` after 60 seconds of sustained Binance feed staleness
- Trial publication floor: 55%, enforced inside ModFlow; structural stop/target levels remain valid with a minimum 1R target
- State and event outbox: SQLite files under `/data`
- Notifications: ModFlow pushes outbox events to Freyr immediately; GitHub Actions scans every five minutes as a fallback, with Vercel's daily cron as an additional reconciliation fallback
- Persistent Gold milestones: first +20 pips, then every additional +20 pips, with catch-up after reconnect/restart
- One replica only while using the local persistent SQLite volume

## Render deployment

The repository's `render.yaml` defines the public API service, health check, persistent disk, and generated shared secret.

1. Connect the ModFlow repository to Render.
2. Create a Blueprint from `render.yaml` and deploy the `freyr-modflow-sole-engine` branch for integration testing.
3. Wait for `/health` to return HTTP 200 and report `event_store_healthy: true`. Confirm `market_data_fresh: true` and verify the reported live source before proceeding. The `/v1/signals` endpoint returns 503 when live market data is stale.
4. In Render, set `FREYR_CRON_SECRET` to the exact value of Freyr's existing Vercel `CRON_SECRET`. Keep `FREYR_WEBHOOK_ENABLED=0`.
5. Copy the generated `FREYR_MODFLOW_SHARED_SECRET` from Render's environment settings into Freyr's Vercel environment as `MODFLOW_SHARED_SECRET`.
6. Set `MODFLOW_BASE_URL` in Freyr's Vercel environment to the Render service's HTTPS origin, without a trailing slash.
7. Confirm Vercel production also has `VAPID_PUBLIC_KEY` and `VAPID_PRIVATE_KEY` configured; browser push delivery cannot work without them. If no existing VAPID pair is available, generate a new pair and have users resubscribe.
8. Merge/deploy Freyr only after ModFlow health and both `MODFLOW_*` variables are verified. Confirm `/api/modflow` reports `LIVE` and test one new-signal push plus one lifecycle push.
9. Only then set `FREYR_WEBHOOK_ENABLED=1` in Render to activate immediate event delivery.

Never put the shared secret in source control, logs, a client-side variable, or chat.

## Runtime environment

Render provisions these values through the Blueprint:

- `FREYR_MODFLOW_SHARED_SECRET`: generated secret, minimum 32 characters
- `MODFLOW_DB_PATH=/data/modflow.db`
- `MODFLOW_EVENT_DB_PATH=/data/modflow-events.sqlite3`
- `FREYR_MODFLOW_SESSIONS_ONLY=1`
- `FREYR_WEBHOOK_URL=https://freyyy.vercel.app/api/cron/signals`
- `FREYR_WEBHOOK_ENABLED=0` until Freyr's production integration is live; set to `1` afterward
- `FREYR_CRON_SECRET`: manually synced with Vercel's existing `CRON_SECRET`

The container receives its listening port through `PORT`.

## Safety contract

- Freyr signs every `GET /v1/signals` request with HMAC-SHA256 over timestamp, one-time UUID nonce, method, and path. ModFlow atomically stores claimed nonces and rejects replayed requests; signatures expire after 60 seconds. ModFlow signs the response against the same timestamp/nonce and SHA-256 body hash, which Freyr verifies before parsing or publishing any event.
- The API is read-only. Freyr cannot submit candidates, change strategies, or alter trade levels.
- The ModFlow event outbox is durable and deduplicated; the active trade state is restored on service restart.
- ModFlow emits durable +20-pip Gold milestone events, catches up skipped levels after feed recovery, and deduplicates each milestone transactionally.
- Stale market data, unavailable engine state, invalid signatures, or an unhealthy event store return an error. Freyr must not fall back to its retired local analysis.
- ModFlow's durable dispatcher triggers Freyr's authenticated signal route when new events arrive; Freyr fans entries out to user workspaces and syncs lifecycle events into the UI and notification inbox. Failed deliveries retry with backoff.
- Keep the service at one replica while its state is stored on a local disk. Use a shared transactional datastore before considering multiple replicas.

## Before production

Verify the live Binance `XAUUSDT` primary feed and Hyperliquid `xyz:GOLD` fallback, entry generation, lifecycle recovery after restart, HMAC + nonce interoperability, replay rejection, duplicate suppression, tick-level stop/target exits, push delivery, and fail-closed behavior. Run historical and forward tests before merging the integration branch.