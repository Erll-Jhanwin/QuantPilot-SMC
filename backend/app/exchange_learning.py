"""Conservative reconciliation of verified QuantPilot-managed BingX fills."""
from __future__ import annotations

from datetime import datetime, timezone
import hashlib
import math

from . import learning, storage


def _number(item: dict, *keys: str) -> float | None:
    for key in keys:
        if item.get(key) is not None:
            try:
                value = float(item[key])
                return value if math.isfinite(value) else None
            except (TypeError, ValueError):
                return None
    return None


def _millis(value) -> int | None:
    try:
        number = float(value)
        if not math.isfinite(number) or number <= 0: return None
        return int(number if number > 100_000_000_000 else number * 1000)
    except (TypeError, ValueError):
        try: return int(datetime.fromisoformat(str(value).replace("Z", "+00:00")).timestamp() * 1000)
        except (TypeError, ValueError): return None


def _fill_id(environment: str, fill: dict) -> str | None:
    identity = fill.get("tradeId") or fill.get("tradeID")
    if identity is not None: return f"{environment}:{identity}"
    order = fill.get("orderId") or fill.get("orderID")
    at = _millis(fill.get("time"))
    symbol = fill.get("symbol")
    side = fill.get("side")
    qty = _number(fill, "qty", "quantity", "executedQty")
    price = _number(fill, "price")
    if order is None or at is None or not symbol or not side or qty is None or price is None:
        return None
    return f"{environment}:composite:{order}:{at}:{symbol}:{side}:{qty:g}:{price:g}"


def _signed_change(side: str, order_side: str, quantity: float) -> float | None:
    if order_side not in {"BUY", "SELL"}: return None
    opening_side = "BUY" if side == "LONG" else "SELL"
    return quantity if order_side == opening_side else -quantity


def _new_round_trip(side: str, context: dict) -> dict:
    return {"side": side, "context": context, "net_quantity": 0.0, "entry_quantity": 0.0,
            "entry_notional": 0.0, "exit_quantity": 0.0, "exit_notional": 0.0,
            "realized_pnl": 0.0, "fees": 0.0, "fill_ids": [], "started_at": None,
            "features_verified": True, "pnl_verified": True, "fees_verified": True}


def ingest_fills(environment: str, fills: list[dict], managed_positions: dict) -> dict:
    """Write one label per verified, flat QuantPilot-managed exchange round trip.

    Account fills without a recoverable managed entry context are counted as incomplete and
    excluded from strategy learning. Exchange order placement is never performed here.
    """
    if environment not in {"DEMO", "LIVE"} or not isinstance(fills, list):
        return {"analyzed": 0, "incomplete": 0}
    key = f"exchange_learning_state_{environment.lower()}"
    state = storage.get_setting(key, {"seen": [], "pending": {}, "completed": {}, "incomplete_total": 0})
    if not isinstance(state, dict): state = {"seen": [], "pending": {}, "completed": {}, "incomplete_total": 0}
    seen = set(state.get("seen", [])); pending = state.get("pending", {}); completed = state.get("completed", {})
    managed_positions = managed_positions if isinstance(managed_positions, dict) else {}
    parsed = []
    for fill in fills:
        if not isinstance(fill, dict): continue
        ident = _fill_id(environment, fill)
        timestamp = _millis(fill.get("time"))
        if ident and timestamp: parsed.append((timestamp, ident, fill))
    parsed.sort(key=lambda row: (row[0], row[1]))
    analyzed = 0; incomplete = 0
    for timestamp, ident, fill in parsed:
        if ident in seen: continue
        symbol = str(fill.get("symbol") or "")
        raw_side = str(fill.get("positionSide") or "").upper()
        order_side = str(fill.get("side") or "").upper()
        managed = managed_positions.get(symbol) if symbol else None
        # A fill with no managed context remains visible as an incomplete exchange observation.
        context = managed.get("entry_context") if isinstance(managed, dict) else None
        if (not isinstance(context, dict) or context.get("regime") in (None, "UNKNOWN") or
                not isinstance(context.get("features"), dict) or not context.get("features")):
            seen.add(ident); incomplete += 1; state["incomplete_total"] = int(state.get("incomplete_total", 0)) + 1
            continue
        side = str(managed.get("side") or "").upper()
        opened_ms = _millis(managed.get("opened_at"))
        if side not in {"LONG", "SHORT"} or opened_ms is None or timestamp < opened_ms - 60_000:
            seen.add(ident); incomplete += 1; state["incomplete_total"] = int(state.get("incomplete_total", 0)) + 1
            continue
        context_key = f"{symbol}:{side}"
        if completed.get(context_key) == str(managed.get("opened_at")):
            seen.add(ident); continue
        if raw_side in {"LONG", "SHORT"} and raw_side != side:
            seen.add(ident); incomplete += 1; state["incomplete_total"] = int(state.get("incomplete_total", 0)) + 1
            continue
        quantity = _number(fill, "qty", "quantity", "executedQty")
        price = _number(fill, "price")
        pnl = _number(fill, "realizedPnl", "realisedPnl")
        fee = _number(fill, "commission", "fee")
        change = _signed_change(side, order_side, quantity) if quantity is not None and quantity > 0 else None
        if change is None or price is None or price <= 0 or pnl is None or fee is None or fee < 0:
            seen.add(ident); incomplete += 1; state["incomplete_total"] = int(state.get("incomplete_total", 0)) + 1
            continue
        trip = pending.get(context_key) or _new_round_trip(side, context)
        before = float(trip.get("net_quantity", 0.0)); after = before + change
        if before == 0 and change > 0:
            trip["started_at"] = timestamp
            trip["entry_quantity"] += quantity
            trip["entry_notional"] += quantity * price
        elif change > 0:
            trip["entry_quantity"] += quantity
            trip["entry_notional"] += quantity * price
        else:
            reduction = min(abs(change), max(0.0, before))
            trip["exit_quantity"] += reduction
            trip["exit_notional"] += reduction * price
            if after < -1e-8:
                # A fill crossed through flat; do not guess how much belongs to a second trade.
                trip["features_verified"] = False
        trip["net_quantity"] = after
        trip["realized_pnl"] += pnl
        trip["fees"] += fee
        trip["fill_ids"].append(ident)
        pending[context_key] = trip
        seen.add(ident)
        if abs(after) <= 1e-8:
            valid = (trip["features_verified"] and trip["entry_quantity"] > 0 and trip["exit_quantity"] > 0 and
                     abs(trip["entry_quantity"] - trip["exit_quantity"]) <= max(1e-8, trip["entry_quantity"] * 1e-6))
            if valid:
                entry = trip["entry_notional"] / trip["entry_quantity"]
                exit_price = trip["exit_notional"] / trip["exit_quantity"]
                net_pnl = trip["realized_pnl"] - trip["fees"]
                trade = {"environment": environment, "symbol": symbol, "side": side, "entry": entry,
                    "exit": exit_price, "quantity": trip["entry_quantity"], "net_pnl": net_pnl,
                    "gross_pnl": trip["realized_pnl"], "entry_fee": 0.0, "exit_fee": trip["fees"],
                    "risk_amount": None, "reason": "BINGX_VERIFIED_ROUND_TRIP",
                    "closed_at": datetime.fromtimestamp(timestamp/1000, timezone.utc).isoformat()}
                history=storage.get_learning_records(5000)
                exit_context=learning.build_context(None,{"signal":"CLOSED"})
                analysis=learning.analyze_closed_trade(trade,trip["context"],exit_context,history)
                analysis["source"]="verified_bingx_fills"
                digest=hashlib.sha256((environment+"|"+"|".join(sorted(trip["fill_ids"]))).encode()).digest()
                trade_id=int.from_bytes(digest[:8],"big") & ((1<<63)-1)
                if storage.record_exchange_learning_trade(trade_id,trade,trip["context"],exit_context,analysis): analyzed += 1
                completed[context_key] = str(managed.get("opened_at"))
            else:
                incomplete += 1; state["incomplete_total"] = int(state.get("incomplete_total", 0)) + 1
            pending.pop(context_key, None)
    state.update({"seen": list(seen)[-50000:], "pending": pending, "completed": completed,
                  "updated_at": datetime.now(timezone.utc).isoformat()})
    storage.set_setting(key, state)
    return {"analyzed": analyzed, "incomplete": incomplete, "incomplete_total": int(state.get("incomplete_total", 0))}
