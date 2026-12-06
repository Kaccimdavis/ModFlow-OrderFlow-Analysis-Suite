# Freyr integration bridge

## Ownership

ModFlow remains the only market-analysis and trade-state engine. Freyr consumes
ModFlow's signed, read-only snapshot and owns publication, user-facing history,
journal, performance and subscriber notifications. Freyr must not invent a
replacement setup when ModFlow is unavailable.

## Endpoint contract

The desktop ModFlow launcher mounts:

- `GET /v1/signals`

The caller signs the exact canonical request:

```text
<unix_timestamp_seconds>\n<uuid_nonce>\nGET\n/v1/signals\n
```

using HMAC-SHA256 with `FREYR_MODFLOW_SHARED_SECRET`. The bridge rejects
requests outside a 60-second clock window, invalid signatures, reused nonces,
missing secrets, stopped engines, missing XAUUSD ticks and data older than
180 seconds. Responses are signed with the same timestamp and nonce and include
a SHA-256 body digest, matching Freyr's existing `modflow-client.ts` verifier.

The payload uses the Freyr wire identity `XAUUSD`; event instrument identity is
`XAUUSDT` (ModFlow's internal gold provider symbol). Only ModFlow aggregator
entry events are exported. The bridge does not create or modify trades.

## Required configuration

Set the same random secret (at least 32 characters) in both processes:

- ModFlow environment: `FREYR_MODFLOW_SHARED_SECRET`
- Freyr Vercel environment: `FREYR_MODFLOW_SHARED_SECRET`

Set Freyr's `MODFLOW_BASE_URL` to the HTTPS origin that securely reaches the
running ModFlow desktop API. Do not expose the desktop API directly to the
public internet. Use a private authenticated HTTPS tunnel or relay, restrict
access to the bridge route, and retain the HMAC check as a second layer.

## Important runtime constraint

The current ModFlow API is hosted by the desktop launcher on the user's
machine. A Vercel function cannot call `127.0.0.1` on that machine. A secure
network path (private tunnel/relay) and an always-running ModFlow process are
required before Freyr can receive live signals. If the process is offline,
stale, or unreachable, Freyr must report ModFlow unavailable and publish
nothing.

## Existing Freyr publication rules

The bridge is transport only. Freyr remains responsible for its publication
gates: XAUUSD only, London/New York weekday sessions, minimum confidence 60%
(70% for news predictions), minimum 1:1.8 RR, 2-of-4 timeframe alignment,
10-minute publication cooldown, no second running trade, and reject news /
ModFlow directional conflicts. ModFlow's own Telegram alerts remain disabled
for this integration; subscriber notifications are sent by Freyr only.
