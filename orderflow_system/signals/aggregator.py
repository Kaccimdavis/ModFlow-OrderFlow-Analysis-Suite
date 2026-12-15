"""
Signal Aggregator & State Machine
Combines all pattern signals with volume profile context into actionable trade alerts.

Implements Fabio's execution model as a state machine:
  WATCHING → ABSORPTION_DETECTED → POSITION_OPEN → BREAK_EVEN → TRAILING → CLOSED

Signal weighting:
  - Absorption: 30% (primary entry)
  - Delta/Divergence: 25% (confirmation)
  - Volume Profile context: 25% (level qualification)
  - Initiative/Sweep: 20% (BE trigger / trail)
"""

from __future__ import annotations

import logging
import math
import time
from dataclasses import dataclass, field
from typing import Optional

from orderflow_system.data.models import (
    Signal, SignalType, Side, TradeState, TradePhase, Candle,
)
from orderflow_system.signals.profile_framing import DailyBias, QualifiedLevel
from orderflow_system.config.settings import BiasDirection
from orderflow_system.patterns import remember_signal

logger = logging.getLogger(__name__)

#: MEM-A1-04: watched levels are working state, not an archive. The radar keeps its own
#: lifecycle (max_age_ms + spent_keep_ms) and the entry check only reads the nearest level, so
#: 200 per instrument is far more than a session of actionable ones and makes the per-signal
#: scan bounded. The pattern is the file next door: `patterns.remember_signal`.
MAX_WATCHED_LEVELS = 200

def evaluate_level_confirmation(
    level: QualifiedLevel,
    signal: Signal,
    recent_candles: list[Candle],
    tick_size: float = 0.0,
) -> tuple[str, str]:
    """Apply the AK location → flow confirm/wait/veto checklist to a mapped level.

    VETO requires two completed closes accepted beyond the level with non-zero
    traded volume. GREEN requires a same-direction absorption or delta-flip
    confirmation. Everything else remains AMBER/WAIT.
    """
    if not recent_candles:
        return "WAIT", "No completed candles at the mapped level"

    tolerance = max(float(tick_size or 0.0) * 2.0, abs(float(level.price)) * 1e-7)
    last_two = recent_candles[-2:]
    if len(last_two) == 2 and all(float(getattr(c, "volume", 0.0) or 0.0) > 0 for c in last_two):
        if signal.direction == Side.BUY and all(c.close < level.price - tolerance for c in last_two):
            return "VETO", "Acceptance below support: two completed closes beyond the level"
        if signal.direction == Side.SELL and all(c.close > level.price + tolerance for c in last_two):
            return "VETO", "Acceptance above resistance: two completed closes beyond the level"

    details = signal.details or {}
    absorption = signal.signal_type == SignalType.ABSORPTION
    delta_flip = details.get("delta_flip_confluence") is True
    explicit_absorption = details.get("absorption_confluence") is True
    if delta_flip:
        return "GREEN", "Same-direction delta-flip confirmation at the mapped level"

    return "WAIT", "Price reached the level but order-flow confirmation is inconclusive"



@dataclass
class AggregatedSignal:
    """Weighted combination of multiple signals at a qualified level."""
    timestamp_ms: int
    direction: Side
    composite_score: float = 0.0       # 0-100
    qualified_level: Optional[QualifiedLevel] = None
    signals: list[Signal] = field(default_factory=list)
    action: str = ""                    # 'enter', 'break_even', 'trail', 'exit', 'alert_only'
    entry_price: float = 0.0
    suggested_sl: float = 0.0
    suggested_tp: float = 0.0
    risk_reward: float = 0.0
    notes: str = ""
    #: The instrument this aggregate was raised for. `symbol` is the name on the wire (the UI
    #: reads it, the demo rows and the WebSocket envelope use it) and GET /api/signals/<symbol>
    #: filters on it — without the field every instrument was served one merged history.
    symbol: str = ""
    observed_price: float = 0.0


class SignalAggregator:
    """
    Combines pattern signals with profile context and manages the trade state machine.

    Flow:
    1. Profile framing qualifies levels and sets daily bias
    2. When price reaches a qualified level, enter WATCHING state
    3. Absorption at the level → ENTRY signal (composite score must pass threshold)
    4. Initiative auction after entry → BREAK EVEN trigger
    5. Subsequent initiative prints → TRAIL stop
    6. Exhaustion or divergence → EXIT / reduce
    """

    def __init__(
        self,
        min_composite_score: float = 60.0,
        signal_cooldown_seconds: float = 60.0,
        price_proximity_pct: float = 0.002,  # 0.2% proximity to qualified level
        min_rr_ratio: float = 1.0,
    ):
        self.min_composite_score = min_composite_score
        self.signal_cooldown_seconds = signal_cooldown_seconds
        self.price_proximity_pct = price_proximity_pct
        self.min_rr_ratio = max(0.1, float(min_rr_ratio))
        self._decision_counts: dict[str, int] = {}
        self._last_decision: dict[str, object] = {}
        self._active_trades: dict[str, TradeState] = {}  # instrument → trade
        self._watched_levels: dict[str, list[QualifiedLevel]] = {}  # instrument → watched levels
        self._last_signal_time: dict[str, int] = {}      # instrument → timestamp_ms
        self._signal_history: list[AggregatedSignal] = []

    def record_decision(self, reason: str, instrument: str = "XAUUSDT", **details) -> None:
        """Count entry decisions and rejections so a quiet engine is diagnosable."""
        key = str(reason or "unknown")[:80]
        self._decision_counts[key] = self._decision_counts.get(key, 0) + 1
        self._last_decision = {"timestamp_ms": int(time.time() * 1000), "instrument": instrument, "reason": key,
                               **{str(k): v for k, v in details.items() if isinstance(v, (str, int, float, bool)) or v is None}}

    def diagnostics_snapshot(self) -> dict[str, object]:
        return {"decision_counts": dict(self._decision_counts), "last_decision": dict(self._last_decision),
                "thresholds": {"min_composite_score": float(self.min_composite_score),
                               "signal_cooldown_seconds": float(self.signal_cooldown_seconds),
                               "price_proximity_pct": float(self.price_proximity_pct),
                               "min_rr_ratio": float(self.min_rr_ratio)}}

    def process_signal(
        self,
        instrument: str,
        signal: Signal,
        bias: Optional[DailyBias],
        current_price: float,
        recent_candles: list[Candle],
        tick_size: float = 0.0,
    ) -> Optional[AggregatedSignal]:
        """
        Process a new pattern signal against the current bias and trade state.
        Returns an aggregated signal if action is needed.
        """
        now_ms = int(time.time() * 1000)

        active_trade = self._active_trades.get(instrument)

        # Cooldown belongs only to new-entry attempts. It must never suppress
        # break-even, trailing, exit warnings, or sweep alerts for an existing idea.
        entry_candidate = (
            signal.signal_type in (SignalType.ABSORPTION, SignalType.VWAP)
            and (active_trade is None or active_trade.phase in (TradePhase.CLOSED, TradePhase.WATCHING))
        )
        if entry_candidate:
            last_ts = self._last_signal_time.get(instrument, 0)
            elapsed_ms = now_ms - last_ts
            if elapsed_ms < self.signal_cooldown_seconds * 1000:
                self.record_decision(
                    "cooldown", instrument,
                    remaining_ms=int(self.signal_cooldown_seconds * 1000 - elapsed_ms),
                    signal_type=signal.signal_type.value,
                )
                return None

        # ── State machine routing ──

        if active_trade is None or active_trade.phase == TradePhase.CLOSED:
            # No active trade — check for new entry
            return self._check_new_entry(
                instrument, signal, bias, current_price, recent_candles, now_ms, tick_size
            )

        elif active_trade.phase == TradePhase.WATCHING:
            # Watching a qualified level — look for absorption or sweep
            if signal.signal_type == SignalType.ABSORPTION:
                return self._handle_absorption_at_level(
                    instrument, signal, bias, active_trade, current_price, recent_candles, now_ms, tick_size
                )
            elif signal.signal_type == SignalType.VWAP:
                return self._handle_vwap_entry(
                    instrument, signal, current_price, recent_candles, now_ms, tick_size
                )
            elif signal.signal_type == SignalType.SWEEP:
                # Sweep at watched level — generate alert but don't enter
                return self._handle_sweep_at_level(
                    instrument, signal, bias, active_trade, current_price, now_ms
                )

        elif active_trade.phase == TradePhase.POSITION_OPEN:
            # Position open, waiting for BE trigger
            if signal.signal_type == SignalType.INITIATIVE:
                return self._handle_initiative_for_be(
                    instrument, signal, active_trade, now_ms
                )
            elif signal.signal_type in (SignalType.EXHAUSTION, SignalType.DIVERGENCE):
                return self._handle_exit_warning(
                    instrument, signal, active_trade, now_ms
                )

        elif active_trade.phase in (TradePhase.BREAK_EVEN, TradePhase.TRAILING):
            # Trailing — update trail or detect exit
            if signal.signal_type == SignalType.INITIATIVE:
                return self._handle_initiative_for_trail(
                    instrument, signal, active_trade, recent_candles, now_ms
                )
            elif signal.signal_type in (SignalType.EXHAUSTION, SignalType.DIVERGENCE):
                return self._handle_exit_warning(
                    instrument, signal, active_trade, now_ms
                )

        return None

    def set_watching(
        self, instrument: str, level: QualifiedLevel, direction: Side
    ):
        """Begin watching a qualified level for entry signals."""
        # Track multiple watched levels per instrument (don't overwrite).
        if instrument not in self._watched_levels:
            self._watched_levels[instrument] = []

        # A level can change role after price accepts through it. Refresh the
        # direction/type for an existing price instead of retaining stale BUY/SELL
        # metadata from the first radar event.
        for index, existing in enumerate(self._watched_levels[instrument]):
            if abs(existing.price - level.price) / max(level.price, 1) < 0.0001:
                self._watched_levels[instrument][index] = level
                active = self._active_trades.get(instrument)
                if (
                    active is not None
                    and active.phase == TradePhase.WATCHING
                    and abs(active.qualified_level - level.price) / max(level.price, 1) < 0.0001
                ):
                    active.direction = direction
                    active.qualified_level = level.price
                return

        watched = self._watched_levels[instrument]
        watched.append(level)
        # MEM-A1-04: watched levels are working state, not history — the radar expires its own
        # levels and the state machine only ever reads the nearest one, so the list is capped
        # (oldest dropped). Unbounded, it grew for the whole session (audit A1-04) and made the
        # per-absorption scan linear.
        if len(watched) > MAX_WATCHED_LEVELS:
            del watched[:-MAX_WATCHED_LEVELS]

        # Only create WATCHING trade if no active trade yet
        active = self._active_trades.get(instrument)
        if active is None or active.phase == TradePhase.CLOSED:
            trade = TradeState(
                instrument=instrument,
                direction=direction,
                phase=TradePhase.WATCHING,
                qualified_level=level.price,
            )
            self._active_trades[instrument] = trade
            logger.info(
                f"[{instrument}] WATCHING {level.level_type.value} "
                f"@ {level.price:.2f} for {'LONG' if direction == Side.BUY else 'SHORT'}"
            )

    def _check_new_entry(
        self,
        instrument: str,
        signal: Signal,
        bias: Optional[DailyBias],
        current_price: float,
        recent_candles: list[Candle],
        now_ms: int,
        tick_size: float = 0.0,
    ) -> Optional[AggregatedSignal]:
        """Check if a new signal qualifies for entry at a profile level."""
        if signal.signal_type == SignalType.VWAP:
            # Absorption is context, not a second independent confirmation.
            # Publication requires a same-direction delta flip.
            flow_confirmed = signal.details.get("delta_flip_confluence") is True
            if not flow_confirmed:
                self.record_decision("vwap_flow_unconfirmed", instrument, setup=signal.details.get("setup", "unknown"))
                return None
            # Location is the first gate: a VWAP rejection is not an entry by itself.
            # It must occur at a pre-qualified auction level and agree with that
            # level's expected direction before risk construction is allowed.
            if bias is None or not bias.qualified_levels:
                self.record_decision("vwap_missing_profile_levels", instrument)
                return None
            matching_levels = [level for level in bias.qualified_levels if level.direction == signal.direction]
            if not matching_levels:
                self.record_decision("vwap_no_matching_direction_level", instrument, direction=signal.direction.value)
                return None
            nearest = min(
                matching_levels,
                key=lambda level: abs(current_price - level.price) / max(current_price, 1.0),
            )
            distance = abs(current_price - nearest.price) / max(current_price, 1.0)
            if distance >= self.price_proximity_pct:
                self.record_decision(
                    "vwap_no_nearby_level", instrument,
                    distance_pct=round(distance * 100, 4),
                    max_distance_pct=round(self.price_proximity_pct * 100, 4),
                )
                return None
            if nearest.direction != signal.direction:
                self.record_decision(
                    "vwap_level_direction_mismatch", instrument,
                    level_type=nearest.level_type.value,
                    level_price=float(nearest.price),
                )
                return None
            verdict, verdict_reason = evaluate_level_confirmation(
                nearest, signal, recent_candles, tick_size
            )
            signal.details = dict(signal.details or {})
            signal.details = dict(signal.details or {})
        signal.details["location_level_type"] = nearest.level_type.value
            signal.details["location_level_price"] = float(nearest.price)
            signal.details["location_status"] = verdict
            signal.details["confirmation_reason"] = verdict_reason
            if verdict != "GREEN":
                self.record_decision(
                    "level_confirmation_" + verdict.lower(), instrument,
                    level_type=nearest.level_type.value,
                    level_price=float(nearest.price),
                    confirmation_reason=verdict_reason,
                )
                return None
            return self._handle_vwap_entry(
                instrument, signal, current_price, recent_candles, now_ms, tick_size
            )
        if signal.signal_type != SignalType.ABSORPTION:
            self.record_decision("not_entry_trigger", instrument, signal_type=signal.signal_type.value)
            return None

        # An absorption print alone is not a trade confirmation. Require a
        # distinct same-direction delta flip on completed candles.
        if not self._has_same_direction_delta_flip(signal, recent_candles):
            self.record_decision("absorption_delta_flip_missing", instrument, direction=signal.direction.value)
            return None
        signal.details = dict(signal.details or {})
        signal.details["delta_flip_confluence"] = True

        if bias is None or not bias.qualified_levels:
            self.record_decision("missing_profile_levels", instrument, signal_type=signal.signal_type.value)
            return None

        # Select the nearest level that explicitly supports this signal's side.
        # Do not let a closer opposite-side level mask a valid matching level.
        matching_levels = [
            level for level in bias.qualified_levels
            if level.direction == signal.direction
        ]
        nearest = min(
            matching_levels,
            key=lambda level: abs(current_price - level.price) / max(current_price, 1.0),
            default=None,
        )
        if nearest is not None:
            min_dist = abs(current_price - nearest.price) / max(current_price, 1.0)
            if min_dist >= self.price_proximity_pct:
                nearest = None

        if nearest is None:
            self.record_decision("no_nearby_level", instrument, price=float(current_price))
            return None  # Not near any qualified level

        # Check direction alignment
        if nearest.direction != signal.direction:
            self.record_decision("level_direction_mismatch", instrument, level_type=nearest.level_type.value)
            return None

        verdict, verdict_reason = evaluate_level_confirmation(
            nearest, signal, recent_candles, tick_size
        )
        signal.details["location_level_type"] = nearest.level_type.value
        signal.details["location_level_price"] = float(nearest.price)
        signal.details["location_status"] = verdict
        signal.details["confirmation_reason"] = verdict_reason
        if verdict != "GREEN":
            self.record_decision(
                "level_confirmation_" + verdict.lower(), instrument,
                level_type=nearest.level_type.value,
                level_price=float(nearest.price),
                confirmation_reason=verdict_reason,
            )
            return None

        # Compute composite score
        score = self._compute_composite_score(signal, nearest, bias)

        if score < self.min_composite_score:
            self.record_decision("score_below_threshold", instrument, score=round(score, 2), required=float(self.min_composite_score))
            return None

        # Build levels from local structure and volatility. If no valid structural
        # target exists at >=1R, do not manufacture a trade.
        levels = self._compute_sl_tp(
            signal.direction, nearest, bias, current_price, recent_candles, tick_size
        )
        if levels is None:
            self.record_decision("no_valid_structural_target", instrument, required_rr=float(self.min_rr_ratio))
            logger.info("[%s] Entry skipped: no valid structural SL/TP at minimum %.2fR", instrument, self.min_rr_ratio)
            return None
        sl, tp = levels

        # Create trade state only after the levels pass validation.
        trade = TradeState(
            instrument=instrument,
            direction=signal.direction,
            qualified_level=nearest.price,
        )
        trade.advance_to_absorption(signal)
        trade.advance_to_position(current_price, sl, tp)
        self._active_trades[instrument] = trade

        agg = AggregatedSignal(
            timestamp_ms=now_ms,
            symbol=instrument,
            direction=signal.direction,
            composite_score=score,
            qualified_level=nearest,
            signals=[signal],
            action="enter",
            entry_price=current_price,
            suggested_sl=sl,
            suggested_tp=tp,
            risk_reward=trade.rr_ratio,
            notes=(
                f"ENTRY SIGNAL: Absorption at {nearest.level_type.value} "
                f"({nearest.price:.2f}). Score: {score:.0f}. "
                f"SL: {sl:.2f}, TP: {tp:.2f}"
            ),
        )
        self._last_signal_time[instrument] = now_ms
        self.record_decision("entry_accepted", instrument, signal_type="absorption", score=round(score, 2), rr=round(trade.rr_ratio, 2))
        remember_signal(self._signal_history, agg)
        return agg

    def _handle_vwap_entry(
        self,
        instrument: str,
        signal: Signal,
        current_price: float,
        recent_candles: list[Candle],
        now_ms: int,
        tick_size: float = 0.0,
    ) -> Optional[AggregatedSignal]:
        """Publish a confirmed VWAP rejection with a structural stop and fixed 1.8R target."""
        if len(recent_candles) < 14 or not math.isfinite(current_price) or current_price <= 0:
            self.record_decision("vwap_insufficient_history_or_price", instrument, candle_count=len(recent_candles))
            return None
        rejection_low = float(signal.details.get("rejection_low") or 0.0)
        rejection_high = float(signal.details.get("rejection_high") or 0.0)
        if rejection_low <= 0 or rejection_high < rejection_low:
            self.record_decision("vwap_invalid_rejection_geometry", instrument)
            return None
        candles = recent_candles[-14:]
        true_ranges = []
        for index, candle in enumerate(candles):
            previous_close = candles[index - 1].close if index else candle.close
            true_ranges.append(max(candle.high - candle.low, abs(candle.high - previous_close), abs(candle.low - previous_close)))
        atr = sum(true_ranges) / len(true_ranges)
        if not math.isfinite(atr) or atr <= 0:
            self.record_decision("vwap_invalid_atr", instrument)
            return None
        buffer = max(atr * 0.15, max(0.0, tick_size) * 2, current_price * 1e-6)
        if signal.direction == Side.BUY:
            stop = min(rejection_low - buffer, current_price - atr * 0.20)
            risk = current_price - stop
            target = current_price + risk * 1.8
            if not (0 < stop < current_price < target):
                self.record_decision("vwap_invalid_price_levels", instrument, direction="buy")
                return None
        elif signal.direction == Side.SELL:
            stop = max(rejection_high + buffer, current_price + atr * 0.20)
            risk = stop - current_price
            target = current_price - risk * 1.8
            if not (0 < target < current_price < stop):
                self.record_decision("vwap_invalid_price_levels", instrument, direction="sell")
                return None
        else:
            return None
        score = min(100.0, max(0.0, float(signal.strength)))
        if score < self.min_composite_score:
            self.record_decision("score_below_threshold", instrument, signal_type="vwap", score=round(score, 2), required=float(self.min_composite_score))
            return None
        trade = TradeState(instrument=instrument, direction=signal.direction, qualified_level=signal.price_level)
        trade.advance_to_position(current_price, stop, target)
        self._active_trades[instrument] = trade
        agg = AggregatedSignal(
            timestamp_ms=now_ms, symbol=instrument, direction=signal.direction,
            composite_score=score, signals=[signal], action="enter",
            entry_price=current_price, suggested_sl=stop, suggested_tp=target,
            risk_reward=trade.rr_ratio,
            notes=(
                f"VWAP ENTRY: {signal.details.get('setup', 'VWAP rejection')} confirmed on a completed 15M candle. "
                f"Delta flip confluence: {'yes' if signal.details.get('delta_flip_confluence') else 'no'}. "
                f"Absorption confluence: {'yes' if signal.details.get('absorption_confluence') else 'no'}. "
                f"Score: {score:.0f}. SL: {stop:.2f}, TP: {target:.2f} (1.8R)."
            ),
        )
        self._last_signal_time[instrument] = now_ms
        self.record_decision("entry_accepted", instrument, signal_type="vwap", score=round(score, 2), rr=round(trade.rr_ratio, 2))
        remember_signal(self._signal_history, agg)
        return agg

    def _handle_absorption_at_level(
        self,
        instrument: str,
        signal: Signal,
        bias: Optional[DailyBias],
        trade: TradeState,
        current_price: float,
        recent_candles: list[Candle],
        now_ms: int,
        tick_size: float = 0.0,
    ) -> Optional[AggregatedSignal]:
        """Handle absorption signal while watching a level."""
        # The WATCHING record may have been created by an earlier radar level.
        # Resolve the actual nearby level by the candidate side, then reconcile the
        # watcher's direction only when that level independently agrees.
        if not self._has_same_direction_delta_flip(signal, recent_candles):
            self.record_decision("absorption_delta_flip_missing", instrument, direction=signal.direction.value, watched=True)
            return None
        signal.details = dict(signal.details or {})
        signal.details["delta_flip_confluence"] = True

        watched = self._watched_levels.get(instrument, [])
        matching = [
            level for level in watched
            if level.direction == signal.direction
            and abs(current_price - level.price) / max(current_price, 1.0) < self.price_proximity_pct
        ]
        nearest_level = min(
            matching,
            key=lambda level: abs(current_price - level.price),
            default=None,
        )
        if nearest_level is None:
            candidates = [
                level for level in (bias.qualified_levels if bias else [])
                if level.direction == signal.direction
                and abs(current_price - level.price) / max(current_price, 1.0) < self.price_proximity_pct
            ]
            nearest_level = min(candidates, key=lambda level: abs(current_price - level.price), default=None)

        if nearest_level is None:
            self.record_decision("watched_direction_mismatch", instrument,
                                 watcher=trade.direction.value, candidate=signal.direction.value)
            return None

        score = self._compute_composite_score(signal, nearest_level, bias)

        if score < self.min_composite_score:
            self.record_decision("score_below_threshold", instrument, score=round(score, 2), required=float(self.min_composite_score))
            return None

        levels = self._compute_sl_tp(
            signal.direction, nearest_level, bias, current_price, recent_candles, tick_size
        )
        if levels is None:
            self.record_decision("no_valid_structural_target", instrument, required_rr=float(self.min_rr_ratio), watched=True)
            logger.info("[%s] Watched entry skipped: no valid structural SL/TP at minimum %.2fR", instrument, self.min_rr_ratio)
            return None
        sl, tp = levels

        # Reconcile the placeholder WATCHING side to the independently confirmed
        # signal + qualified level before transitioning into a position. From this
        # point onward aggregate and TradeState direction must be identical.
        trade.direction = signal.direction
        trade.qualified_level = nearest_level.price
        trade.advance_to_absorption(signal)
        trade.advance_to_position(current_price, sl, tp)

        agg = AggregatedSignal(
            timestamp_ms=now_ms,
            symbol=instrument,
            direction=signal.direction,
            composite_score=score,
            qualified_level=nearest_level,
            signals=[signal],
            action="enter",
            entry_price=current_price,
            suggested_sl=sl,
            suggested_tp=tp,
            risk_reward=trade.rr_ratio,
            notes=(
                f"ENTRY: Absorption confirmed at watched level "
                f"{nearest_level.price:.2f}. Attempts: {len(trade.absorption_signals)}"
            ),
        )
        self._last_signal_time[instrument] = now_ms
        self.record_decision("entry_accepted", instrument, signal_type="absorption", score=round(score, 2), rr=round(trade.rr_ratio, 2), watched=True)
        remember_signal(self._signal_history, agg)
        return agg

    def _handle_initiative_for_be(
        self,
        instrument: str,
        signal: Signal,
        trade: TradeState,
        now_ms: int,
    ) -> Optional[AggregatedSignal]:
        """Initiative after entry → move to break even."""
        if signal.direction != trade.direction:
            return None

        trade.advance_to_break_even(signal)

        agg = AggregatedSignal(
            timestamp_ms=now_ms,
            symbol=instrument,
            direction=trade.direction,
            composite_score=signal.strength,
            signals=[signal],
            action="break_even",
            notes=(
                f"BREAK EVEN: Initiative auction confirmed. "
                f"Move SL to entry {trade.break_even_price:.2f}"
            ),
        )
        remember_signal(self._signal_history, agg)
        return agg

    def _handle_initiative_for_trail(
        self,
        instrument: str,
        signal: Signal,
        trade: TradeState,
        recent_candles: list[Candle],
        now_ms: int,
    ) -> Optional[AggregatedSignal]:
        """Subsequent initiative prints → trail stop."""
        if signal.direction != trade.direction:
            return None

        # Trail to the low of the initiative candle (for longs) or high (for shorts)
        if recent_candles:
            last_candle = recent_candles[-1]
            if trade.direction == Side.BUY:
                new_trail = last_candle.low
            else:
                new_trail = last_candle.high
        else:
            new_trail = signal.price_level

        trade.update_trail(new_trail, signal)

        agg = AggregatedSignal(
            timestamp_ms=now_ms,
            symbol=instrument,
            direction=trade.direction,
            composite_score=signal.strength,
            signals=[signal],
            action="trail",
            notes=(
                f"TRAIL: New initiative print. "
                f"Move SL to {trade.trail_stop:.2f}"
            ),
        )
        remember_signal(self._signal_history, agg)
        return agg

    def _handle_exit_warning(
        self,
        instrument: str,
        signal: Signal,
        trade: TradeState,
        now_ms: int,
    ) -> Optional[AggregatedSignal]:
        """Exhaustion or divergence → warning to exit/tighten."""
        # Only warn if signal is AGAINST current trade direction
        if signal.direction == trade.direction:
            return None  # Same direction exhaustion/divergence = less relevant

        # Opposing exhaustion/divergence is advisory, even when very strong.
        # A published trade remains live until the price-based TP/SL check closes it.
        action = "exit_warning"

        agg = AggregatedSignal(
            timestamp_ms=now_ms,
            symbol=instrument,
            direction=signal.direction,
            composite_score=signal.strength,
            signals=[signal],
            action=action,
            notes=(
                f"{'EXIT' if action == 'exit' else 'WARNING'}: "
                f"{signal.signal_type.value} detected against position. "
                f"Strength: {signal.strength:.0f}"
            ),
        )
        remember_signal(self._signal_history, agg)
        return agg

    def _handle_sweep_at_level(
        self,
        instrument: str,
        signal: Signal,
        bias: Optional[DailyBias],
        trade: TradeState,
        current_price: float,
        now_ms: int,
    ) -> Optional[AggregatedSignal]:
        """Handle sweep signal while watching a level — alert only, adds context."""
        agg = AggregatedSignal(
            timestamp_ms=now_ms,
            symbol=instrument,
            direction=signal.direction,
            composite_score=signal.strength,
            signals=[signal],
            action="alert_only",
            notes=(
                f"SWEEP detected near watched level @ {trade.qualified_level:.2f}. "
                f"Strength: {signal.strength:.0f} — watch for absorption follow-up"
            ),
        )
        remember_signal(self._signal_history, agg)
        return agg

    @staticmethod
    def _has_same_direction_delta_flip(signal: Signal, recent_candles: list[Candle]) -> bool:
        """True only for a delta sign change that ends in the candidate's direction."""
        if (signal.details or {}).get("delta_flip_confluence") is True:
            return True
        if len(recent_candles) < 2:
            return False
        previous = float(getattr(recent_candles[-2], "delta", 0.0) or 0.0)
        current = float(getattr(recent_candles[-1], "delta", 0.0) or 0.0)
        if not (math.isfinite(previous) and math.isfinite(current)) or previous * current >= 0:
            return False
        return (
            (signal.direction == Side.BUY and current > 0)
            or (signal.direction == Side.SELL and current < 0)
        )

    def _compute_composite_score(
        self,
        signal: Signal,
        level: Optional[QualifiedLevel],
        bias: Optional[DailyBias],
    ) -> float:
        """
        Weighted composite score:
          Absorption: 30%
          Delta/Divergence: 25%
          VP context (level strength): 25%
          Initiative/Sweep: 20%
        """
        score = 0.0

        # Signal strength component (30-40% depending on type)
        if signal.signal_type == SignalType.ABSORPTION:
            score += signal.strength * 0.30
        elif signal.signal_type in (SignalType.DIVERGENCE,):
            score += signal.strength * 0.25
        elif signal.signal_type == SignalType.INITIATIVE:
            score += signal.strength * 0.20
        elif signal.signal_type == SignalType.SWEEP:
            score += signal.strength * 0.20
        else:
            score += signal.strength * 0.15

        # Volume profile context (25%)
        if level:
            score += level.strength * 0.25

        # Bias alignment (remaining %)
        if bias:
            bias_aligned = (
                (bias.direction == BiasDirection.LONG and signal.direction == Side.BUY)
                or (bias.direction == BiasDirection.SHORT and signal.direction == Side.SELL)
            )
            if bias_aligned:
                score += bias.confidence * 0.20
            elif bias.direction == BiasDirection.WARNING:
                score -= 10  # Penalty for trading against warning

        return min(100.0, max(0.0, score))

    def _compute_sl_tp(
        self,
        direction: Side,
        level: Optional[QualifiedLevel],
        bias: Optional[DailyBias],
        current_price: float,
        recent_candles: list[Candle],
        tick_size: float = 0.0,
    ) -> Optional[tuple[float, float]]:
        """Build structure/ATR-based levels and require a real target at the configured R multiple.

        The old calculation always used VAH/VAL as the target, even when price had
        already crossed that level. It also used the full value-area width for SL
        without checking local volatility. That produced tiny or inverted trades.
        """
        if (
            direction not in (Side.BUY, Side.SELL)
            or not math.isfinite(current_price)
            or current_price <= 0
            or bias is None
            or len(recent_candles) < 14
        ):
            return None

        candles = recent_candles[-20:]
        if any(
            not all(math.isfinite(v) for v in (c.high, c.low, c.close))
            or c.low <= 0 or c.high < c.low
            for c in candles
        ):
            return None

        # Fourteen-bar average true range from completed candles.
        true_ranges: list[float] = []
        for index, candle in enumerate(candles):
            previous_close = candles[index - 1].close if index else candle.close
            true_ranges.append(max(
                candle.high - candle.low,
                abs(candle.high - previous_close),
                abs(candle.low - previous_close),
            ))
        atr = sum(true_ranges[-14:]) / 14
        if not math.isfinite(atr) or atr <= 0:
            return None

        # Recent swing structure is the invalidation reference; ATR adds room for noise.
        structure = candles[-14:]
        buffer = max(atr * 0.20, max(0.0, tick_size) * 2, current_price * 1e-6)
        minimum_risk = max(atr * 1.20, max(0.0, tick_size) * 4)
        maximum_risk = atr * 3.0

        if direction == Side.BUY:
            swing_low = min(c.low for c in structure)
            structural_anchor = min(swing_low, level.price if level else swing_low)
            sl = min(structural_anchor - buffer, current_price - minimum_risk)
            risk = current_price - sl
            target_prices = [
                bias.vah, bias.poc, bias.merged_vah,
                *bias.lvn_levels,
                *(item.price for item in bias.qualified_levels),
            ]
            favourable = sorted({
                float(price) for price in target_prices
                if price is not None and math.isfinite(float(price)) and float(price) > current_price
            })
            candidates = [price for price in favourable if (price - current_price) / risk >= self.min_rr_ratio]
            tp = candidates[0] if candidates else None
            valid_order = sl < current_price < (tp or 0)
        else:
            swing_high = max(c.high for c in structure)
            structural_anchor = max(swing_high, level.price if level else swing_high)
            sl = max(structural_anchor + buffer, current_price + minimum_risk)
            risk = sl - current_price
            target_prices = [
                bias.val, bias.poc, bias.merged_val,
                *bias.lvn_levels,
                *(item.price for item in bias.qualified_levels),
            ]
            favourable = sorted({
                float(price) for price in target_prices
                if price is not None and math.isfinite(float(price)) and float(price) < current_price
            }, reverse=True)
            candidates = [price for price in favourable if (current_price - price) / risk >= self.min_rr_ratio]
            tp = candidates[0] if candidates else None
            valid_order = (tp or 0) < current_price < sl

        if risk <= 0 or risk > maximum_risk or tp is None or not valid_order:
            return None

        reward = abs(tp - current_price)
        rr = reward / risk
        if not math.isfinite(rr) or rr < self.min_rr_ratio:
            return None

        # Gold is quoted to cents in the hosted XAUUSDT feed; preserve finer precision
        # for instruments whose configured tick size is smaller.
        precision = (
            max(0, min(8, len(f"{tick_size:.8f}".rstrip("0").split(".")[-1])))
            if tick_size > 0 else 2
        )
        if tick_size > 0:
            sl = round(round(sl / tick_size) * tick_size, precision)
            tp = round(round(tp / tick_size) * tick_size, precision)

        # Tick rounding can increase risk and reduce reward. Validate the levels
        # that will actually be published, not only the unrounded candidates.
        rounded_risk = current_price - sl if direction == Side.BUY else sl - current_price
        rounded_reward = tp - current_price if direction == Side.BUY else current_price - tp
        if (
            not math.isfinite(rounded_risk)
            or not math.isfinite(rounded_reward)
            or rounded_risk <= 0
            or rounded_reward <= 0
            or rounded_reward / rounded_risk < self.min_rr_ratio
        ):
            return None
        return round(sl, precision), round(tp, precision)

    def _find_qualified_level(
        self, bias: Optional[DailyBias], price: float
    ) -> Optional[QualifiedLevel]:
        """Find the qualified level closest to a price."""
        if bias is None or not bias.qualified_levels:
            return None
        return min(
            bias.qualified_levels,
            key=lambda lv: abs(lv.price - price),
        )

    def check_price_exit(
        self, instrument: str, current_price: float, now_ms: Optional[int] = None
    ) -> Optional[AggregatedSignal]:
        """Close an open trade on its ModFlow-managed target or current stop, tick by tick.

        The engine owns this check so Freyr never has to infer stop/target outcomes from quotes.
        Initial-stop exits are distinguished from break-even/trailing-stop exits.
        """
        try:
            price = float(current_price)
        except (TypeError, ValueError):
            return None
        if not math.isfinite(price) or price <= 0:
            return None

        trade = self._active_trades.get(instrument)
        if trade is None or trade.phase not in (
            TradePhase.POSITION_OPEN, TradePhase.BREAK_EVEN, TradePhase.TRAILING
        ):
            return None
        if trade.direction not in (Side.BUY, Side.SELL):
            return None
        try:
            entry = float(trade.entry_price)
            stop = float(trade.stop_loss)
            target = float(trade.take_profit)
            risk_reward = float(trade.rr_ratio)
        except (TypeError, ValueError):
            return None
        if (
            not math.isfinite(entry) or entry <= 0
            or not math.isfinite(stop) or not math.isfinite(target)
            or stop <= 0 or target <= 0
            or not math.isfinite(risk_reward) or risk_reward < 0
        ):
            return None
        if (trade.direction == Side.BUY and stop >= target) or (
            trade.direction == Side.SELL and stop <= target
        ):
            return None

        if trade.direction == Side.BUY:
            stop_hit = price <= trade.stop_loss
            target_hit = price >= trade.take_profit
        else:
            stop_hit = price >= trade.stop_loss
            target_hit = price <= trade.take_profit

        if not stop_hit and not target_hit:
            return None

        previous_phase = trade.phase
        if stop_hit:
            action = "exit"
            reason = (
                "STOP_LOSS_HIT: Initial stop-loss reached."
                if previous_phase == TradePhase.POSITION_OPEN
                else ("MANAGED_STOP_HIT: Break-even stop reached." if previous_phase == TradePhase.BREAK_EVEN
                      else "MANAGED_STOP_HIT: Trailing stop reached.")
            )
        else:
            action = "exit"
            reason = "TAKE_PROFIT_HIT: Take-profit target reached."

        trade.close_trade(price, reason)
        timestamp = int(now_ms if now_ms is not None else time.time() * 1000)
        event = AggregatedSignal(
            timestamp_ms=timestamp,
            symbol=instrument,
            direction=trade.direction,
            composite_score=0.0,
            action=action,
            entry_price=entry,
            suggested_sl=stop,
            suggested_tp=target,
            risk_reward=risk_reward,
            observed_price=price,
            notes=f"{reason} Exit price: {price:.2f}. ModFlow closed the trade.",
        )
        self._last_signal_time[instrument] = timestamp
        remember_signal(self._signal_history, event)
        logger.info("[%s] %s at %.2f", instrument, action.upper(), price)
        return event

    def get_active_trade(self, instrument: str) -> Optional[TradeState]:
        return self._active_trades.get(instrument)

    def close_trade(self, instrument: str, exit_price: float, reason: str = ""):
        trade = self._active_trades.get(instrument)
        if trade:
            trade.close_trade(exit_price, reason)

    @property
    def signal_history(self) -> list[AggregatedSignal]:
        return self._signal_history
