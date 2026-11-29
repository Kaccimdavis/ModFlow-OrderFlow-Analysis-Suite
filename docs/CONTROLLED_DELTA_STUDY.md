# Controlled Delta Study — Baseline, Findings and Next Test

## Why this document exists

The four delta readings must be tested as independent evidence, not assigned larger signal weights because they sound useful. A prior exploratory study on JustMarkets XAUUSD.m M1 data provides an important warning: the candle-derived delta proxies did not improve the exploratory baseline. This is not evidence against genuine aggressor-side order flow; the study did not contain genuine aggressor-side prints.

## Prior study: what was actually tested

Dataset: `Freyr_XAUUSD_M1(1).csv`, JustMarkets `XAUUSD.m`, 1,381,157 M1 rows from 2023-01-03 01:00 through 2026-11-26 11:25 (broker-server timestamps). The study aggregated these to 275,886 five-minute bars. The MT5 file had zero real_volume throughout; tick_volume is tick count, not buy/sell aggressor volume. A direct integrity scan found no invalid timestamps, duplicate timestamps, non-monotonic rows or invalid OHLC rows. It did find 1,262 gaps longer than one minute (the largest was 4,444 minutes); these are not to be forward-filled into synthetic execution bars. A weekend-close audit found 199 Friday closes; 193 matched the New York 16:56–16:58 close when the server clock was treated as GMT+2 or GMT+3 (78 winter GMT+2 observations and 115 summer GMT+3 observations). The six exceptions were US holiday early closes. The observed offset switches match the European DST calendar (last Sundays of March and October), supporting an EET/EEST-style server clock.

The study reconstructed delta using candle close-location/body-polarity proxies. Its baseline B0 was 1H EMA20/EMA50 trend plus aligned 5M candle direction. It was an exploratory control, not the user's original 1H trend + 15M swing + 5M reaction strategy.

Execution assumptions:
- Signal only after the 5M candle closes; entry at the next 5M open, adjusted by half observed spread.
- Stop 1.0 × ATR(14), target 2.0R, maximum hold 12 bars (60 minutes).
- If stop and target were both touched in one bar, stop was assumed first.
- At least 12 bars (60 minutes) between accepted events per variant.
- Development period before 2025-06-01; OOS period from 2025-06-01.
- No London/NY session filter: the broker-server timezone and DST mapping were not independently verified.
- Commission and slippage were not added because the account schedule was not verified.

## Results

| Variant | Period | Trades | Win rate | Expectancy | Profit factor | Net R | Max DD R |
|---|---:|---:|---:|---:|---:|---:|---:|
| B0 baseline, no delta filter | Full | 21,291 | 35.17% | -0.097R | 0.855 | -2,059.225R | 2,109.915R |
| B1 + Delta Flip | Full | 16,625 | 35.09% | -0.101R | 0.849 | -1,678.717R | 1,707.498R |
| B2 + Delta Surge (added cumulatively) | Full | 17,292 | 35.05% | -0.103R | 0.846 | -1,780.848R | 1,813.934R |
| B3 + Delta Transition (added cumulatively) | Full | 17,335 | 35.06% | -0.103R | 0.846 | -1,777.391R | 1,810.478R |
| B4 + Delta Absorption (added cumulatively) | Full | 17,531 | 35.08% | -0.103R | 0.847 | -1,797.441R | 1,838.610R |

The OOS expectancy was -0.017R for B0, -0.033R for B1, -0.038R for B2, -0.037R for B3, and -0.038R for B4. Every delta-filtered variant was worse than the no-delta baseline in this exploratory cohort. The results do not justify increasing delta weights or publishing these proxy readings as genuine order flow.

The event study also did not show a robust directional edge: the four individual candle-derived readings generally produced directional hit rates near 49–50%, with mostly negative mean forward movement at 15, 30, 60 and 120 minutes. The 1H EMA trend + aligned 5M candle control was stronger in that study, with 50.2–50.9% directional hit rates and positive mean forward movement. That is a diagnostic result, not a deployable strategy.

A separate previously recorded 1H trend + 15M swing + 5M reaction test was reported as 441 trades, 40.7% win rate, +0.09R expectancy, PF 1.15, +40.23R net and 18.91R max drawdown. It used no delta filter and a different strategy definition, so it must not be compared directly to B0–B4.

## Broker timestamp conversion

The earlier exploratory study did not apply a London/NY filter because the MT5 timestamps had no
timezone metadata. A subsequent weekend-close audit of the actual CSV provides a strong
data-derived estimate: JustMarkets server time is GMT+2 in winter and GMT+3 in summer, switching
on the European DST dates. Use the `Europe/Athens` IANA timezone rules (as an EET/EEST offset
proxy) to convert the naive broker timestamps to UTC for the next study. Do not apply a fixed
`+2` or `+3` offset across the whole history.

This remains an inference from the historical session-close pattern, not a server-side timestamp
certificate. Before treating a session-filtered result as final, cross-check the current offset
against the Market Watch clock on the same JustMarkets MT5 account. JustMarkets' client agreement
defines server time as GMT+2/GMT+3. Applying the explicit converter in `orderflow_system/analytics/broker_time.py` to all
1,381,157 rows produces a monotonic UTC series from 2023-01-02 23:00 through 2026-11-26 09:25,
with zero duplicate UTC timestamps and no observations in the ambiguous/nonexistent DST hour.

## Building the historical aggressor-flow dataset

The restart-safe importer writes daily Binance Spot PAXGUSDT aggTrades into the source-isolated
SQLite table and caches the official archive files in the app data directory:

```powershell
python scripts/backfill_paxg_orderflow.py --start 2023-01-02 --end 2026-11-27
```

It is safe to rerun: each UTC day is atomically replaced, and downloaded archives are cached.
The import can take time because it processes one daily archive at a time. Do not interpret an
unimported day as zero volume; check the imported tick count and date coverage before running a
study.

## Run the paired delta-overlay comparison

After the PAXGUSDT archive import is complete and the exact baseline trade export is available:

```powershell
python scripts/run_delta_overlay_study.py --baseline-csv "C:\\path\\to\\mtf-trades.csv" --time-column time_utc --direction-column direction --r-column R --oos-start 2025-06-01T00:00:00Z
```

The time column must be the baseline signal/entry decision time with an explicit UTC offset
(`Z` is preferred), not the exit time. The runner uses only completed 5-minute delta bars whose
close timestamp is at or before the baseline trade time, with a default five-minute maximum age.
It requires exact source ID/instrument matching and will not mix Binance PAXGUSDT with Hyperliquid
or broker candles.

This is a paired filter study: each overlay keeps the baseline trade's original entry, exit, stop,
target, costs and realized R. It does not invent replacement trades or alter exits. The report
compares the full baseline with each detector independently, including development/OOS splits
when `--oos-start` is supplied, trade retention, expectancy change, PF, net R, max drawdown, a
bootstrap 95% expectancy interval and a paired bootstrap interval for expectancy lift versus baseline. The output is written to
`backtest/out/delta-overlay-study.json`.

## The actual MTF baseline is a separate reference

The available historical `summary.json` records the original MTF configuration:
1H trend + 15M key level + 5M entry with swing targets; London-UK session only; 2R target;
30-minute cooldown; 0.1 price-unit slippage; VWAP stop; 24-hour expiry; no order-flow input.
It contains 441 trades (180 wins, 261 losses, 1 expired), 40.68% win rate, +0.0912R expectancy,
PF 1.147, +40.232R net and 18.905R maximum drawdown. Its 95% expectancy interval is
[-0.0427R, +0.2299R], which includes zero. Treat this as a historical reference, not proof of a
statistically established edge. It is London-only, so it is not directly comparable to a
London+New York configuration without a controlled rerun.

The summary file contains aggregate metrics only; its corresponding 441-row trade export is not
available in the current project files. Do not substitute `trades-all.csv`: that is a separate
1,971-trade run with approximately -0.111R total and a different configuration. A valid delta
overlay test needs the exact per-trade timestamps/directions from the 441-trade run, or a clean
rerun of the MTF baseline on the current M1 dataset with the intended sessions and costs.

## What the prior study proves — and does not prove

It proves only that the tested candle-derived proxy conditions did not improve that particular exploratory baseline under those assumptions.

It does **not** prove:
- that exchange-classified aggressor delta has no value;
- that PAXGUSDT order flow is identical to Hyperliquid xyz:GOLD or broker XAUUSD.m;
- that the user's original MTF strategy is unprofitable;
- that the results represent London/NY-only trading;
- that the proxy delta detectors should be promoted into live signal weights.

## Required source-aware experiment

Use the data roles strictly:

| Role | Source | Permitted use |
|---|---|---|
| Broker execution prices | JustMarkets XAUUSD.m M1 | Entries, exits, spread, stop/target simulation and PnL |
| Historical aggressor-side flow | Binance Spot PAXGUSDT aggTrades | Cross-venue proxy features only; never execution prices |
| Live Gold aggressor-side flow | Hyperliquid xyz:GOLD trades | Forward source-specific validation |
| Live persistence | ModFlow source_ticks SQLite table | Immutable source-provenance record |
| Replay | Source-filtered tick replay | Reproducible feature construction |

Before running the historical comparison, establish the MT5 server-time → UTC mapping, including DST behavior. Align PAXG trades to XAUUSD.m bars by UTC timestamp. Normalize flow features within source and time window; never compare raw PAXG size directly with broker tick volume or Hyperliquid contract size.

Run the user's actual baseline strategy unchanged, then compare:
1. baseline only;
2. baseline + Flip only;
3. baseline + Surge only;
4. baseline + Transition only;
5. baseline + Absorption Candidate only;
6. pre-registered combinations only after individual tests.

Keep identical entry/exit logic, sessions, risk, costs, maximum hold, overlap/cooldown and historical period across variants. Use the same broker candles for all execution. Use no future trades or candle values when calculating a signal. Build features only from trades timestamped at or before the decision close. If the PAXG/Gold basis or timestamp alignment is uncertain, label the sample invalid rather than silently filling it.

Report trade count, win rate, expectancy in R with confidence intervals, profit factor, net R, max drawdown, MAE/MFE, average hold time, time-to-target, cost sensitivity, and performance by session and volatility regime. Use chronological development/validation/test windows and walk-forward checks. Do not tune thresholds on the final test set.

## Current implementation boundary

The source-aware store, Binance historical importer, source-filtered replay, and four tick-derived detector primitives are the foundation for this experiment. They do not yet constitute a validated strategy comparison. No signal weights or publication thresholds are changed by this PR.