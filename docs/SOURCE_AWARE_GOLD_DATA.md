# Source-aware Gold order-flow data

## Purpose

Keep price execution history and classified trade flow as separate datasets. A broker candle, a
Binance Spot print and a Hyperliquid HIP-3 print are not interchangeable observations.

## Source identities

| Dataset | Source ID | Venue / market | Instrument | Classification |
|---|---|---|---|---|
| Binance historical Gold proxy | binance:spot:aggTrades | Binance / Spot | PAXGUSDT | exchange_aggressor |
| Hyperliquid live Gold | hyperliquid:xyz:GOLD | Hyperliquid / HIP-3 | XAUUSDT internal alias | exchange_aggressor |
| Broker execution history | existing candles table | JustMarkets / MT5 | XAUUSD.m | OHLCV; tick volume is not aggressor delta |

PAXGUSDT is a cross-venue Gold proxy. It must not be represented as JustMarkets XAUUSD trades or
merged into the Hyperliquid stream. Historical broker candles remain the execution-price source.

## New source_ticks table

The new source_ticks table is additive. The existing ticks table and its consumers are untouched.
Each source_ticks row stores source_id, venue, market, instrument, venue timestamp, price, size,
aggressor side, venue trade ID, classification, origin (historical_archive or live_stream), and
recording time. A source-scoped unique index prevents duplicate trade IDs without colliding across
venues.

## Binance Spot backfill

Use orderflow_system.data.source_backfill.backfill_binance_spot_day(db_path, day). It downloads
the public Binance Spot daily aggTrades archive for PAXGUSDT by default, reuses the established
archive parser and buyer-maker polarity, and replaces only that source/instrument/UTC-day window.
Delete plus inserts run in one SQLite transaction; a failed parse or write rolls back to the
previous complete day. The archive cache is stored outside the database.

The importer is deliberately one UTC day per call, matching the existing archive ingestion's
bounded-window design. Callers should batch dates in small controlled ranges and report missing
archive days rather than silently treating them as zero-volume data.

Delta bars are timestamped at their exclusive close boundary, not their opening bucket time.
Streaming aggregation emits a bucket only after a later bucket proves it has closed; offline
aggregation withholds the final bucket unless the requested `end_ms` proves the full interval is
covered. This prevents a partial live/replay bucket from being treated as a confirmed signal. Persistence detectors also require contiguous completed buckets; a missing interval is
not silently synthesized as a zero-delta bar or counted as consecutive pressure.

## Tick-derived delta confluences

orderflow_system.analytics.delta_confluences aggregates only source_ticks records classified as
exchange_aggressor. Its asynchronous aggregate_source_tick_stream consumes ordered replay output
with memory bounded to one bar. It refuses candle proxies and mixed source/instrument windows.
Delta Flip requires a meaningful normalized sign reversal. Delta Surge compares normalized delta
with a prior rolling median/MAD distribution and a prior-volume floor. Delta Transition requires
several same-side bars with weakening normalized delta followed by a meaningful reversal.
Delta Absorption is deliberately named an absorption candidate: high aggressor volume, a compressed
body and close rejection are consistent with absorption, but trade prints alone cannot prove
passive liquidity replenishment or resting-order intent. These are raw analytical readings, not
weighted or published trading signals.

## Tick-level replay

SourceTickReplay streams a single source ID and instrument in timestamp/trade-ID order. It never
falls back to candles and never mixes venues. Every yielded SourceTick carries replay=True and
retains venue/source/classification metadata for the consuming delta engine.

## Live Hyperliquid HIP-3 capture

The Hyperliquid adapter maps the internal instrument `XAUUSDT` to the wire coin `xyz:GOLD`.
It requests the `xyz` DEX meta separately, keeps the namespace in its listing/delisted keys, and
subscribes to both `trades` and `l2Book` using the fully qualified wire coin. The internal
instrument name remains `XAUUSDT` for the existing pipeline.

Every live trade with a stable venue trade ID and a valid venue timestamp is passed to the source recorder with the venue's
taker-side classification (`B` = BUY aggressor, `A` = SELL aggressor), venue timestamp, price,
size, source ID `hyperliquid:xyz:GOLD`, market `hip3`, and origin `live_stream`. The recorder
writes batches to the same SQLite database in the separate `source_ticks` table. It uses a
bounded 10,000-print retry buffer; transient storage failures do not terminate the market-data
reader, and overflow is counted/logged. Prints without stable IDs or valid venue timestamps are not persisted; the legacy feed may still use its existing local-clock fallback, but that fallback is never written into source_ticks.

The legacy live feed, candle builder, and signal path remain unchanged. A successful unit/CI test
proves mapping and callback provenance, but it does not replace a live runtime capture check
against the venue. Confirm the recorder is receiving current venue prints before using this source
for live delta analysis.

## Current boundary

The data foundation now includes source-isolated storage, historical Binance Spot ingestion,
tick-derived confluence calculations, source-filtered replay, and the Hyperliquid HIP-3 Gold
mapping/recorder path. It does not yet include the controlled strategy comparison or broker
execution replay. Do not treat PAXGUSDT prices as JustMarkets XAUUSD.m execution prices, and do not
increase signal weights until the independent comparison is completed.
