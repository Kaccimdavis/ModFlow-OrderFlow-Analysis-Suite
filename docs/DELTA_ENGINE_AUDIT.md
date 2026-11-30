# ModFlow Delta Engine — Technical Audit

## Scope

This audit separates the legacy calculations from the new source-aware confluence detectors in
`analytics/delta_confluences.py`. They are not the same thing.

The legacy `DeltaEngine` in `orderflow_system/analytics/delta.py` exposes four core calculations:
vertical delta, horizontal delta, cumulative delta and delta rate-of-change (ROC). It also emits
`delta_pct` and local cumulative-delta peaks. The Atlas `CvdTracker` is a second, separate
cumulative-delta implementation.

## Findings by calculation

### 1. Vertical delta

Formula: `buy_volume - sell_volume`.

- `DeltaEngine.compute_from_candle()` reads `Candle.buy_volume` and `Candle.sell_volume`.
- `CandleBuilder` fills those fields from `Tick.side`; it does not independently verify how the
  side was classified.
- The MT5 adapter uses venue BUY/SELL flags when present. When absent, it infers side from last
  price versus bid/ask and defaults ambiguous prints to BUY.
- The MT5 adapter also substitutes a size of 1.0 when both real volume and tick volume are absent.
  That is an invented size, not traded volume.
- Consequently, vertical delta from MT5 ticks is a broker-quote classification estimate, not
  exchange-confirmed aggressor delta. The BUY fallback can bias it positive, and defaulted size
  can distort both delta and volume.

**Verdict:** valid only when the upstream tick side and size are genuinely classified. Do not call
MT5-derived vertical delta verified order flow.

### 2. Horizontal delta

Formula at each price: `ask_volume - bid_volume`.

- The footprint is populated by the same `Tick.side` and `Tick.size` used by vertical delta.
- It therefore inherits every upstream classification and size problem. A wrong side does not
  stay local; it changes the price-level footprint too.
- If a candle has no footprint, `compute_from_candle()` returns an empty horizontal map but sets
  both `max_delta_price` and `min_delta_price` to the candle close. Those values can look like
  real footprint levels even though no level was observed.

**Verdict:** useful when built from verified trade prints; not reliable when built from inferred
MT5 sides or missing footprint data. The no-footprint case needs an explicit unavailable state.

### 3. Cumulative delta

Formula: running sum of vertical delta.

- `DeltaEngine` accumulates every call to `compute_from_candle()` or `compute_from_ticks()`.
- `reset()` exists, but the main candle-close path does not automatically reset it at each trading
  session. Its value is therefore cumulative over the lifetime of that pipeline instance unless
  an external caller explicitly resets/recreates it.
- Cumulative delta inherits the source-quality problems of every bar it sums.
- The separate Atlas `CvdTracker` also accumulates tick-side volume. It offers `clear()` and
  `reanchor()`, but the tracker does not infer an exchange session boundary by itself.

**Verdict:** the arithmetic is straightforward; the anchor and input provenance determine whether
the result means anything. Session reset/re-anchor must be explicit and reproducible.

### 4. Delta rate of change

Formula: least-squares slope of the last N raw vertical-delta values.

- `get_delta_roc()` runs `_slope()` over absolute volume units.
- It does not normalize by total volume, time duration, volatility or source-specific contract size.
- A high-volume period or a different instrument can produce a larger ROC without stronger
  directional participation.

**Verdict:** a descriptive raw-volume slope, not a cross-instrument or cross-regime strength
measure. Use normalized delta percentage or source-local robust statistics for comparisons.

## Additional correctness limits

- `delta_pct` is `vertical_delta / (buy_volume + sell_volume)`; it is dimensionless, but zero
  volume returns 0.0, which conflates “no usable data” with “balanced flow”.
- `compute_from_ticks()` accepts generic `Tick` objects without source ID, venue, market,
  classification or origin. It cannot distinguish exchange aggressor prints from quote-inferred,
  synthetic or replay-derived ticks.
- `CvdTracker.on_tick()` has the same missing provenance boundary. It substitutes local wall-clock
  time when a tick timestamp is zero, masking an invalid source timestamp.
- CVD's absorption branch can fire when price highs stay within a configured band and CVD changes.
  It does not require repeated tests, a minimum aggressive-volume ratio, a defended price level or
  evidence of passive liquidity replenishment. Treat it as a candidate, not proof of absorption.
- CVD divergence compares two rolling halves and their price extremes with their ending CVD
  values. Its strength is a heuristic based on price movement in ticks, not a calibrated
  probability.
- `detect_delta_peaks()` finds local extrema in cumulative delta only; it does not pair them with
  price pivots, so it is not by itself a complete price/delta divergence detector.

## Source adapters

| Adapter | Side handling | Volume handling | Timestamp handling | Delta quality |
|---|---|---|---|---|
| Binance trade stream | `m=true` → SELL aggressor; `m=false` → BUY aggressor | Venue trade size | Uses venue trade time `T`; local-clock fallback if missing | Exchange-classified |
| Hyperliquid trade stream | `B` → BUY taker; `A` → SELL taker | Venue trade size | Uses venue `time`; legacy path falls back to local clock if missing | Exchange-classified when venue timestamp is present |
| MT5 broker ticks | Flags when available; otherwise bid/ask heuristic; ambiguous defaults BUY | Real/tick volume; defaults to 1.0 if both absent | Converts broker-server time to UTC | Not consistently verified |

The Hyperliquid source recorder now refuses to persist prints whose venue timestamp is missing.
The legacy tick callback still receives the existing local-clock fallback for compatibility, but that
fallback is never allowed into the source-of-truth replay table. Binance similarly prefers its
venue trade timestamp and has a local-clock fallback only for malformed/missing-time frames.

The source-aware `SourceTick` model and `source_ticks` table are the provenance boundary for the
new study. They require stable trade IDs, source/venue/market/instrument identity, positive price
and size, explicit BUY/SELL aggressor side, an allowed data origin and
`classification="exchange_aggressor"`. Replay-derived rows are rejected from source storage.

## Decision for this PR

- Preserve the legacy DeltaEngine, CVD and existing signal pipeline; do not silently change their
  historical behavior in this foundation PR.
- Do not increase signal weights based on legacy MT5-derived delta or the previous candle proxy
  study.
- Use the new source-aware tick aggregation and detectors for the controlled experiment.
- Historical Binance PAXGUSDT is a cross-venue proxy feature source only. JustMarkets XAUUSD.m M1
  remains the execution-price source. Live Hyperliquid `xyz:GOLD` remains a separate source.
- Keep Flip, Surge, Transition and Absorption Candidate as independent readings until each has
  demonstrated out-of-sample incremental value against the same MTF baseline.
