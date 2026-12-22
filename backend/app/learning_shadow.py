"""Persisted virtual Paper shadow runs for validated score-threshold candidates."""
from __future__ import annotations

from datetime import datetime, timezone
import math
import statistics

from . import storage
from .config import settings
from .paper import build_position_plan

SHADOW_KEY = "learning_shadow_run"


def get_state() -> dict:
    value = storage.get_setting(SHADOW_KEY, None)
    return value if isinstance(value, dict) else {"status": "IDLE", "candidate_threshold": None, "baseline": None, "candidate": None}


def start(threshold: int, historical_results: list[dict], baseline_threshold: int | None = None) -> dict:
    if not historical_results or not all(x.get("historical_improvement_observed") for x in historical_results):
        raise ValueError("Every historical candidate evaluation must pass the sample, expectancy, profit-factor, and drawdown checks before Paper shadowing.")
    if not 50 <= int(threshold) <= 95:
        raise ValueError("Candidate threshold is out of range.")
    now = datetime.now(timezone.utc).isoformat()
    state = {"status": "SHADOWING", "candidate_threshold": int(threshold), "created_at": now,
             "baseline_threshold": int(baseline_threshold if baseline_threshold is not None else settings.min_signal_score), "historical_results": historical_results,
             "baseline": _new_portfolio(), "candidate": _new_portfolio(), "validation": None,
             "activation_history": []}
    storage.set_setting(SHADOW_KEY, state)
    return state


def _new_portfolio() -> dict:
    return {"balance": float(settings.starting_balance), "positions": {}, "trades": [],
            "day": datetime.now(timezone.utc).date().isoformat(), "trades_today": 0, "realized_today": 0.0}


def _step_portfolio(portfolio: dict, signal: dict, symbol: str, high: float, low: float, close: float) -> None:
    today = datetime.now(timezone.utc).date().isoformat()
    if portfolio.get("day") != today:
        portfolio["day"] = today
        portfolio["trades_today"] = 0
        portfolio["realized_today"] = 0.0
    position = portfolio["positions"].get(symbol)
    if position:
        side = position["side"]
        exit_price = None
        reason = None
        if side == "LONG":
            if low <= position["stop_loss"]: exit_price, reason = position["stop_loss"], "STOP_LOSS"
            elif high >= position["take_profit"]: exit_price, reason = position["take_profit"], "TAKE_PROFIT"
        else:
            if high >= position["stop_loss"]: exit_price, reason = position["stop_loss"], "STOP_LOSS"
            elif low <= position["take_profit"]: exit_price, reason = position["take_profit"], "TAKE_PROFIT"
        if exit_price is not None:
            direction = 1 if side == "LONG" else -1
            gross = (exit_price - position["entry"]) * position["quantity"] * direction
            exit_fee = exit_price * position["quantity"] * settings.taker_fee_rate
            net = gross - exit_fee - position["entry_fee"]
            portfolio["balance"] += gross - exit_fee
            portfolio["realized_today"] += net
            portfolio["trades"].append({"symbol": symbol, "side": side, "net_pnl": net, "reason": reason,
                                         "closed_at": datetime.now(timezone.utc).isoformat()})
            del portfolio["positions"][symbol]
    side = signal.get("signal")
    if symbol in portfolio["positions"] or len(portfolio["positions"]) >= settings.max_open_positions or side not in ("LONG", "SHORT"):
        return
    if portfolio["trades_today"] >= settings.max_trades_per_day:
        return
    if portfolio["realized_today"] <= -(settings.starting_balance * settings.daily_loss_limit):
        return
    atr = float(signal.get("atr") or 0)
    entry = float(signal.get("price") or close or 0)
    if atr <= 0 or entry <= 0:
        return
    equity = portfolio["balance"]
    plan = build_position_plan(side, entry, atr, equity, signal.get("stop_loss"))
    if not plan:
        return
    portfolio["balance"] -= plan["entry_fee"]
    portfolio["positions"][symbol] = {"side": side, "entry": entry, "quantity": plan["quantity"],
        "stop_loss": plan["stop_loss"], "take_profit": plan["take_profit"], "entry_fee": plan["entry_fee"],
        "opened_at": datetime.now(timezone.utc).isoformat()}
    portfolio["trades_today"] += 1


def on_closed_candle(symbol: str, candle_key: int | str, baseline_signal: dict, candidate_signal: dict, high: float, low: float, close: float) -> dict:
    state = get_state()
    if state.get("status") != "SHADOWING":
        return state
    seen = state.setdefault("last_candle_by_symbol", {})
    if str(seen.get(symbol)) == str(candle_key):
        return state
    _step_portfolio(state["baseline"], baseline_signal, symbol, high, low, close)
    _step_portfolio(state["candidate"], candidate_signal, symbol, high, low, close)
    seen[symbol] = str(candle_key)
    base = state["baseline"]["trades"]
    challenger = state["candidate"]["trades"]
    validation = {"baseline_trades": len(base), "candidate_trades": len(challenger), "ready": False,
                  "expectancy_difference": None, "difference_95_ci": None, "drawdown_ok": False,
                  "validated": False}
    if len(base) >= 30 and len(challenger) >= 30:
        base_pnl = [float(t["net_pnl"]) for t in base]
        candidate_pnl = [float(t["net_pnl"]) for t in challenger]
        diff = statistics.mean(candidate_pnl) - statistics.mean(base_pnl)
        base_se = statistics.stdev(base_pnl) / math.sqrt(len(base_pnl))
        candidate_se = statistics.stdev(candidate_pnl) / math.sqrt(len(candidate_pnl))
        margin = 1.96 * math.sqrt(base_se**2 + candidate_se**2)
        drawdown_ok = _max_drawdown(state["candidate"]) <= _max_drawdown(state["baseline"])
        validated = diff > 0 and diff - margin > 0 and drawdown_ok
        validation = {"baseline_trades": len(base), "candidate_trades": len(challenger), "ready": True,
                      "expectancy_difference": diff, "difference_95_ci": [diff-margin, diff+margin],
                      "drawdown_ok": drawdown_ok, "validated": validated,
                      "baseline_expectancy": statistics.mean(base_pnl), "candidate_expectancy": statistics.mean(candidate_pnl),
                      "baseline_max_drawdown_pct": _max_drawdown(state["baseline"]),
                      "candidate_max_drawdown_pct": _max_drawdown(state["candidate"])}
        state["status"] = "VALIDATED_PENDING_EXPLICIT_PAPER_ACTIVATION" if validated else "SHADOWING"
    state["validation"] = validation
    state["updated_at"] = datetime.now(timezone.utc).isoformat()
    storage.set_setting(SHADOW_KEY, state)
    return state


def _max_drawdown(portfolio: dict) -> float:
    balance = float(settings.starting_balance)
    peak = balance
    max_dd = 0.0
    for trade in portfolio.get("trades", []):
        balance += float(trade.get("net_pnl") or 0)
        peak = max(peak, balance)
        if peak > 0: max_dd = max(max_dd, (peak-balance)/peak*100)
    return max_dd


def activate() -> dict:
    if not state_is_validated():
        raise ValueError("Paper shadow validation has not passed its minimum sample, positive confidence interval, and drawdown requirements.")
    state = get_state()
    previous = int(storage.get_setting("paper_signal_threshold", settings.min_signal_score))
    version = {"created_at": datetime.now(timezone.utc).isoformat(), "previous_threshold": previous,
              "threshold": int(state["candidate_threshold"]), "status": "ACTIVE_PAPER"}
    versions = storage.get_setting("paper_strategy_versions", [])
    if not isinstance(versions, list): versions = []
    versions.insert(0, version)
    storage.set_setting("paper_strategy_versions", versions[:100])
    storage.set_setting("paper_signal_threshold", version["threshold"])
    state["activation_history"] = [version] + list(state.get("activation_history", []))
    state["status"] = "ACTIVE_PAPER"
    storage.set_setting(SHADOW_KEY, state)
    return version


def state_is_validated() -> bool:
    state = get_state()
    return bool(state.get("status") == "VALIDATED_PENDING_EXPLICIT_PAPER_ACTIVATION" and
                isinstance(state.get("validation"), dict) and state["validation"].get("validated"))


def rollback() -> int:
    versions = storage.get_setting("paper_strategy_versions", [])
    if not isinstance(versions, list) or not versions:
        raise ValueError("No Paper strategy version is available to roll back.")
    current = versions.pop(0)
    restored = int(current.get("previous_threshold", settings.min_signal_score))
    storage.set_setting("paper_strategy_versions", versions)
    storage.set_setting("paper_signal_threshold", restored)
    state = get_state()
    state["status"] = "ROLLED_BACK"
    state["activation_history"] = [{"created_at": datetime.now(timezone.utc).isoformat(),
        "threshold": restored, "rolled_back_from": current.get("threshold"), "status": "ROLLED_BACK"}] + list(state.get("activation_history", []))
    storage.set_setting(SHADOW_KEY, state)
    return restored
