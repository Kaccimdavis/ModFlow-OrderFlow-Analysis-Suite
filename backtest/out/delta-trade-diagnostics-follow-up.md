# 107-Trade Delta Diagnostics — Follow-up Findings

**Status:** Research only. No Freyr live rules changed. No production deployment.
**Dataset:** 107 existing Freyr XAUUSD trades.
**Market-data source:** `binance:spot:aggTrades`, instrument `PAXGUSDT` (gold proxy).
**Bar interval:** 5 minutes, completed bars only.
**Maximum event age:** 5 minutes.
**OOS split:** trade 76 onward, beginning 2026-11-19T11:30:00Z. This is an internal holdout from the same 107-trade sample, not independent external validation.

## Integrity and reproduction

The diagnostic replay processed 1,487,781 ticks and 8,495 completed bars. Detector event counts reproduced the prior study exactly:

| Detector | Events | Same-direction trade matches |
|---|---:|---:|
| Delta Flip | 659 | 13 |
| Delta Surge | 64 | 3 |
| Delta Transition | 82 | 3 |
| Delta Absorption Candidate | 276 | 4 |

Baseline remained 107 trades, 42 wins, 65 losses, 39.25% win rate, +0.18748R expectancy, PF 1.3098, +20.06R net, and 8.77R maximum drawdown.

## Opposite-direction event audit

Here, “opposite” means the detector's inferred direction differs from the existing Freyr trade direction. It does not mean the existing trade necessarily lost. The detector's inferred direction is reconstructed from the detector definition and the recorded bar evidence.

### Delta Absorption Candidate — 8 opposite-direction matches

| Trade | Period | Freyr side | Candidate side | Age | Delta % | Volume multiple | Body ratio | Close location | Trade R |
|---|---|---|---|---:|---:|---:|---:|---:|---:|
| 7 | Development | BUY | SELL | 5m | +0.3806 | 1.76x | 0.167 | 0.167 | -1.01 |
| 27 | Development | SELL | BUY | 0m | -0.8264 | 1.73x | 0.038 | 0.878 | -1.00 |
| 32 | Development | BUY | SELL | 5m | +0.9067 | 12.46x | 0.323 | 0.323 | -1.01 |
| 39 | Development | SELL | BUY | 0m | -0.5135 | 3.35x | 0.237 | 0.753 | +2.20 |
| 42 | Development | SELL | BUY | 5m | -0.2658 | 1.89x | 0.337 | 1.000 | +2.20 |
| 54 | Development | SELL | BUY | 0m | -0.8239 | 17.15x | 0.328 | 0.664 | +2.19 |
| 76 | OOS | SELL | BUY | 5m | -0.6561 | 1.73x | 0.152 | 0.766 | +2.20 |
| 98 | OOS | SELL | BUY | 5m | -0.2146 | 2.00x | 0.277 | 0.740 | +2.20 |

Outcomes: 5 wins, 3 losses, +7.97R total, +0.99625R per matched trade. Both OOS matches won (+4.40R combined), but n=2 is far too small for inference.

**Interpretation:** This is not evidence that the candidate direction should reverse Freyr. It is evidence that a candidate against the trade direction can coexist with profitable Freyr trades. It may be useful as context (e.g. effort-versus-result / rejection context), but the current sample cannot distinguish useful absorption context from coincidence or selection effects. Do not invert trades or block signals on this basis.

### Delta Flip — 5 opposite-direction matches

| Trade | Period | Freyr side | Delta % | Age | Trade R |
|---|---|---|---:|---:|---:|
| 22 | Development | BUY | -0.5362 | 5m | -1.00 |
| 51 | Development | SELL | +1.0000 | 0m | -1.00 |
| 53 | Development | BUY | -0.2972 | 0m | +0.20 |
| 61 | Development | BUY | -0.2109 | 5m | +2.20 |
| 101 | OOS | BUY | -0.3106 | 0m | +0.12 |

Outcomes: 3 wins, 2 losses, +0.52R total, +0.104R expectancy. One OOS observation (+0.12R). No actionable evidence.

### Delta Transition — 2 opposite-direction matches

| Trade | Period | Freyr side | Reversal delta % | Age | Trade R |
|---|---|---|---:|---:|---:|
| 22 | Development | BUY | -0.5362 | 5m | -1.00 |
| 37 | Development | BUY | -0.3155 | 5m | -1.00 |

Both lost (-2R total), but this is only two development observations and zero OOS matches.

### Delta Surge

No opposite-direction matches. The three same-direction matches all lost (-3R).

## Same-direction filter and combination results

| Detector / combination | Full n | Full net R | OOS n | OOS net R |
|---|---:|---:|---:|---:|
| Delta Flip | 13 | +9.39 | 5 | +4.60 |
| Delta Surge | 3 | -3.00 | 0 | 0 |
| Delta Transition | 3 | +3.40 | 2 | +1.20 |
| Absorption Candidate | 4 | +2.39 | 0 | 0 |
| Flip + Transition | 2 | +1.20 | 2 | +1.20 |
| All other 10 intersections | 0 | 0 | 0 | 0 |

The combinations are strict AND intersections, not OR unions or a weighted score. Sparse intersection counts show that using these as mandatory simultaneous confirmations would be overly restrictive in this sample. They do not establish whether a weighted/contextual model works.

## Decisions

1. Do not make any of these detectors a mandatory Freyr entry filter.
2. Do not reverse Freyr trades based on an opposite-direction event.
3. Do not tune detector thresholds on this same 107-trade dataset or its internal OOS segment.
4. Keep Delta Flip and Delta Transition as research candidates only.
5. Treat Delta Surge as unsupported by this sample.
6. Treat absorption as a contextual candidate, never as proof of passive liquidity absorption.

## Actual-gold validation: implementation audit

The research branch already contains a source-isolated `SourceTickStore` and Hyperliquid live-print callback:
- Hyperliquid trade prints are tagged with source, venue, market, instrument, venue timestamp, trade ID, aggressor side, and `live_stream` origin.
- The store rejects replay ticks, unclassified prints, invalid values, missing stable IDs, and duplicate source/instrument/trade IDs.
- `OrderflowSystem` buffers and batch-persists source ticks when `DataSource.HYPERLIQUID` is selected.

**Gap:** The current source store persists trade prints, but does not persist the Hyperliquid L2 book snapshots. The feed exposes book snapshots and health (including stale status), but there is no durable time-series record of book state in this store. Therefore, it can support aggressor-delta research, but not yet robust historical order-book replenishment/depletion or passive-absorption validation.

### Safe next validation sequence

1. Run a dedicated, isolated Hyperliquid `xyz:GOLD` capture with the exact instrument mapping already established in the project; do not switch the user's normal ModFlow data source or overwrite the default database.
2. Persist raw trade prints and L2 snapshots separately, including source identity, venue timestamps, local receipt timestamps, trade IDs where available, book freshness, and connection/reconnect events.
3. Add explicit gap detection, duplicate checks, monotonic timestamp checks, stale-book rejection, and daily integrity summaries.
4. Capture continuously across London and New York sessions for a predeclared period. Keep all thresholds fixed during collection.
5. Only after sufficient coverage, replay completed bars and compare detector behavior against subsequent price movement and the existing Freyr trades. Use a later, genuinely untouched time period for external validation.

**No production integration is authorized by these findings.** A real capture run still needs a dedicated collector configuration and a confirmed writable data location on the machine that will host it.
