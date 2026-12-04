"""Pure trade identity, closure proof accounting, and daily counter reset helpers."""

from __future__ import annotations

import math
from typing import Dict, List

from verified_exit import TERMINAL, integer as broker_integer

ESTIMATED_ROUNDTRIP_CHARGES = 55.0  # ₹40 brokerage + ~₹15 STT/SEBI/GST


def _reset_daily_state(state: Dict, today_str: str, start_equity: float, *, trades_count: int = 0) -> None:
    """Reset per-day trading counters and cooldown state on a new trading date."""
    state.update(
        daily_date=today_str,
        daily_start_equity=start_equity,
        daily_trades_count=trades_count,
        daily_consecutive_losses=0,
        daily_halted=False,
        daily_halt_reason="",
        last_sl_direction=None,
        last_sl_time=None,
    )


def _today_entries_for_day(journal: List[Dict], today_str: str, setup: str = None,
                           direction: str = None, security_id=None) -> List[Dict]:
    """P9: closed journal entries for `today_str`, optionally filtered by setup/direction/security.
    direction matches EITHER instrument direction OR underlying_direction (options carry both)."""
    out = []
    for t in journal:
        if not str(t.get("entry_time", "")).startswith(today_str):
            continue
        if setup and t.get("setup") != setup:
            continue
        if security_id is not None and str(t.get("security_id")) != str(security_id):
            continue
        if direction and t.get("direction") != direction and t.get("underlying_direction") != direction:
            continue
        out.append(t)
    return out


def _day_peak_net_for_day(journal: List[Dict], today_str: str) -> float:
    """P9: peak running day-net after each completed trade (best banked point of the day)."""
    cum = 0.0
    peak = 0.0
    for t in _today_entries_for_day(journal, today_str):
        cum = round(cum + float(t.get("net_pnl", 0.0)), 2)
        peak = max(peak, cum)
    return peak


def _trade_identity(trade: Dict):
    fields = ("order_id", "security_id", "exchange_segment", "entry_time", "weapon", "direction")
    if all(trade.get(field) not in (None, "") for field in fields):
        return [str(trade[field]) for field in fields]
    return None


def _actual_charges(proof: Dict):
    charges = [item.get("broker_charge") for item in (proof["entry"], *proof["exits"])]
    if any(charge is None for charge in charges):
        return None
    if any(type(charge) not in (int, float) or not math.isfinite(charge) or charge < 0
           for charge in charges):
        raise ValueError("Invalid broker charge evidence")
    return round(sum(charges), 2)


def _closure_amounts(proof: Dict, *, estimated_roundtrip_charges: float = ESTIMATED_ROUNDTRIP_CHARGES):
    """Recover the amounts from the broker executions persisted with the journal row."""
    order_id, _, _, _, weapon, direction = proof["trade"]
    entry = proof["entry"]
    exits = proof["exits"]
    executions = [entry, *exits]
    ids = [item["id"] for item in executions]
    side = "BUY" if weapon == "OPTIONS" or direction == "LONG" else "SELL"
    opposite = "SELL" if side == "BUY" else "BUY"
    if (entry["side"] != side or any(item["side"] != opposite for item in exits)
            or any(item["instrument"] != proof["instrument"] for item in executions)
            or entry["id"] != order_id or len(ids) != len(set(ids)) or not all(ids)
            or any(item["status"] not in TERMINAL or item["status"] == "REJECTED"
                   or broker_integer(item["quantity"]) <= 0 or not math.isfinite(item["price"])
                   or item["price"] <= 0 for item in executions)):
        raise ValueError("Invalid closure executions")
    qty = entry["quantity"]
    if sum(item["quantity"] for item in exits) != qty:
        raise ValueError("Unbalanced closure executions")
    exit_px = sum(item["quantity"] * item["price"] for item in exits) / qty
    entry_px = entry["price"]
    gross = (exit_px - entry_px) * qty
    if weapon != "OPTIONS" and direction == "SHORT":
        gross = -gross
    charges = _actual_charges(proof)
    if charges is None:
        charges = estimated_roundtrip_charges
    return qty, entry_px, round(exit_px, 2), round(gross, 2), round(gross - charges, 2)


def _closure_fields(proof: Dict, *, estimated_roundtrip_charges: float = ESTIMATED_ROUNDTRIP_CHARGES) -> Dict:
    qty, entry, exit_price, gross, net = _closure_amounts(
        proof, estimated_roundtrip_charges=estimated_roundtrip_charges
    )
    actual = _actual_charges(proof)
    return dict(
        quantity=qty, entry_price=entry, exit_price=exit_price, gross_pnl=gross,
        net_pnl=net, pnl_provenance="broker_actual" if actual is not None else "estimated_roundtrip",
        actual_broker_charges=actual, estimated_roundtrip_charges=estimated_roundtrip_charges,
        fills_verified=True, reconciled_with_broker=actual is not None, exit_proof=proof,
    )


def _journal_proof(row: Dict, *, estimated_roundtrip_charges: float = ESTIMATED_ROUNDTRIP_CHARGES):
    proof = row.get("exit_proof")
    try:
        identity = _trade_identity(row)
        if (identity is not None and proof["trade"] == identity
                and proof["instrument"] == [identity[1], identity[2], "INTRADAY"]
                and isinstance(proof["epoch"], str) and proof["epoch"]
                and _closure_amounts(proof, estimated_roundtrip_charges=estimated_roundtrip_charges)
                == tuple(row[field] for field in ("quantity", "entry_price", "exit_price", "gross_pnl", "net_pnl"))
                and row.get("actual_broker_charges") == _actual_charges(proof)):
            return proof
    except (KeyError, TypeError, ValueError, OverflowError):
        pass
    return None


def _proof_executions(proof: Dict) -> Dict:
    return {item["id"]: item for item in (proof["entry"], *proof["exits"])}


def _execution_counts(proofs) -> Dict:
    counts = {}
    for proof in proofs:
        if proof:
            for oid in _proof_executions(proof):
                counts[oid] = counts.get(oid, 0) + 1
    return counts


def _actual_rows(journal: List[Dict], *, estimated_roundtrip_charges: float = ESTIMATED_ROUNDTRIP_CHARGES) -> List[Dict]:
    """Accept each fee-backed order execution at most once."""
    proofs = [_journal_proof(row, estimated_roundtrip_charges=estimated_roundtrip_charges) for row in journal]
    counts = _execution_counts(proofs)
    return [row for row, proof in zip(journal, proofs) if proof and _actual_charges(proof) is not None
            and all(counts[oid] == 1 for oid in _proof_executions(proof))]


def _extends_proof(proof: Dict, fresh: Dict) -> bool:
    previous = _proof_executions(proof)
    current = _proof_executions(fresh)
    return previous.keys() == current.keys() and all(
        all(current[oid].get(key) == value for key, value in item.items())
        for oid, item in previous.items()
    )


def _save_actual_totals(state: Dict, actual: List[Dict]) -> None:
    state["actual_realized_pnl_total"] = round(sum(row["net_pnl"] for row in actual), 2)
    state["actual_broker_charges_total"] = round(sum(row["actual_broker_charges"] for row in actual), 2)
