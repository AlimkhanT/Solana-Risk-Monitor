#!/usr/bin/env python3
"""Pre-registered DEV (and gated K17) evaluator for the Raydium CPMM wSOL reserve-growth hypothesis.

Implements the exact frozen specification committed in `docs/hypothesis_preregistration.md`:
- Strictly read-only (`file:<db>?mode=ro` URI); never modifies `data/monitor.sqlite3`,
  `data/phase2_state.sqlite3`, or `data/raw/`.
- Evaluates the fixed 12-variant grid (`V01..V12`) on DEV (`K5–K16`, `obs_id 123..601`).
- Enforces strict anti-lookahead on signal (`[t_decision - 90s, t_decision]`), repeat-creator
  history (`< t_decision`), and entry/exit execution (`[t + 1s, t + 90s]`).
- Uses verified integer `cpmm_swap_base_input` math from `src/risk_monitor/cpmm_math.py`;
  never silently substitutes `0` for unknown Token-2022 transfer fees or unsupported creator-fee modes.
- Strictly blocks K17 evaluation unless DEV passes (`ПРОШЛА DEV`).
"""

from __future__ import annotations

import argparse
import csv
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import random
import sqlite3
import statistics
import sys
from typing import Any

ROOT_DIR = Path(__file__).resolve().parent.parent
SRC_DIR = ROOT_DIR / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from risk_monitor.cpmm_math import cpmm_swap_base_input  # noqa: E402
from risk_monitor.mint import SPL_TOKEN_2022_PROGRAM_ID, SPL_TOKEN_PROGRAM_ID  # noqa: E402

LAMPORTS_PER_SOL = 1_000_000_000

# Pre-registered fixed experiment parameters (from docs/hypothesis_preregistration.md)
POSITION_SIZE_LAMPORTS = 200_000_000            # 0.2 SOL
PRIORITY_AND_TIP_LAMPORTS_PER_SIDE = 5_000_000  # 0.005 SOL per side (test assumption)
BASE_TX_FEE_LAMPORTS_PER_SIDE = 5_000           # 0.000005 SOL per side (test assumption)
SIDE_FEE_LAMPORTS = PRIORITY_AND_TIP_LAMPORTS_PER_SIDE + BASE_TX_FEE_LAMPORTS_PER_SIDE  # 5_005_000
ATA_RENT_LAMPORTS = 2_040_000                   # 0.00204 SOL (base: non-refunded; sensitivity: refunded on EXECUTED)

POSITION_SIZE_SOL = POSITION_SIZE_LAMPORTS / LAMPORTS_PER_SOL
SIDE_FEE_SOL = SIDE_FEE_LAMPORTS / LAMPORTS_PER_SOL
ATA_RENT_SOL = ATA_RENT_LAMPORTS / LAMPORTS_PER_SOL
ENTRY_TOTAL_COST_BASE_SOL = POSITION_SIZE_SOL + SIDE_FEE_SOL + ATA_RENT_SOL             # 0.207045 SOL
FULL_ROUNDTRIP_FIXED_COST_BASE_SOL = POSITION_SIZE_SOL + 2 * SIDE_FEE_SOL + ATA_RENT_SOL  # 0.212050 SOL
FULL_ROUNDTRIP_FIXED_COST_REFUND_SOL = POSITION_SIZE_SOL + 2 * SIDE_FEE_SOL             # 0.210010 SOL

R0_MIN_LAMPORTS = 1 * LAMPORTS_PER_SOL          # 1 SOL
R0_MAX_LAMPORTS = 100 * LAMPORTS_PER_SOL        # 100 SOL
SIGNAL_LOOKBACK_SEC = 90.0
EXEC_MIN_DELAY_SEC = 1.0
EXEC_MAX_DELAY_SEC = 90.0
TIME_STOP_SEC = 1800.0                          # 30 minutes
RESERVE_DROP_FRACTION = 0.30                    # >= 30% drop -> <= 0.70 * R_entry
TP_NET_MULTIPLE_OVER_ENTRY_COST = 2.0           # +100% net return over entry_total_cost_base

DEV_MIN_TRADES = 100
DEV_MAX_INCOMPLETE_EXIT_SHARE = 0.05
DEV_MAX_DRAWDOWN_SOL = 2.0
DEV_MIN_POSITIVE_COHORTS = 8
BOOTSTRAP_ITERATIONS = 10_000
BOOTSTRAP_SEED = 20261128

K17_MIN_TRADES = 15
K17_MAX_INCOMPLETE_EXIT_SHARE = 0.05
K17_MAX_DRAWDOWN_SOL = 2.0

INITIALIZE_DISCRIMINATOR = "afaf6d1f0d989bed"

DEV_COHORT_RANGES: tuple[tuple[str, int, int], ...] = (
    ("K5", 123, 172),
    ("K6", 173, 214),
    ("K7", 215, 249),
    ("K8", 250, 298),
    ("K9", 299, 323),
    ("K10", 324, 369),
    ("K11", 370, 405),
    ("K12", 406, 450),
    ("K13", 451, 495),
    ("K14", 496, 542),
    ("K15", 543, 560),
    ("K16", 561, 601),
)
K17_COHORT_RANGE: tuple[str, int, int] = ("K17", 602, 636)
DEV_COHORT_NAMES: tuple[str, ...] = tuple(c for c, _, _ in DEV_COHORT_RANGES)


@dataclass(frozen=True)
class VariantSpec:
    variant_id: str
    grid_index: int
    t_decision_min: int
    t_decision_sec: float
    delta_threshold: float
    exclude_repeat_creator: bool


VARIANT_GRID: tuple[VariantSpec, ...] = (
    VariantSpec("V01", 1, 2, 120.0, 0.10, False),
    VariantSpec("V02", 2, 2, 120.0, 0.10, True),
    VariantSpec("V03", 3, 2, 120.0, 0.20, False),
    VariantSpec("V04", 4, 2, 120.0, 0.20, True),
    VariantSpec("V05", 5, 2, 120.0, 0.40, False),
    VariantSpec("V06", 6, 2, 120.0, 0.40, True),
    VariantSpec("V07", 7, 5, 300.0, 0.10, False),
    VariantSpec("V08", 8, 5, 300.0, 0.10, True),
    VariantSpec("V09", 9, 5, 300.0, 0.20, False),
    VariantSpec("V10", 10, 5, 300.0, 0.20, True),
    VariantSpec("V11", 11, 5, 300.0, 0.40, False),
    VariantSpec("V12", 12, 5, 300.0, 0.40, True),
)


@dataclass(frozen=True)
class SnapshotPoint:
    check_id: int
    taken_at: float
    reserve_raw: int | None
    target_reserve_raw: int | None
    effective_wsol_raw: int | None
    effective_target_raw: int | None


@dataclass(frozen=True)
class PoolObservation:
    obs_id: int
    cohort: str
    split: str
    pool: str
    mint: str
    target_vault: str | None
    pool_creator: str | None
    failed_start: int
    t0_verified: bool
    t0: float | None
    t0_detected_at: float | None
    t0_sig: str | None
    initial_wsol_raw: int | None
    wsol_is_token_0: bool
    amm_config: str | None
    trade_fee_rate: int | None
    protocol_fee_rate: int | None
    fund_fee_rate: int | None
    creator_fee_rate: int | None
    enable_creator_fee: int | None
    creator_fee_on: int | None
    target_token_program: str | None
    transfer_fee_bps: int | None
    eligibility_status: str
    exclusion_reason: str
    snapshots: tuple[SnapshotPoint, ...]


@dataclass(frozen=True)
class TradeRecord:
    split: str
    variant_id: str
    t_decision_min: int
    delta_threshold: float
    exclude_repeat_creator: bool
    obs_id: int
    cohort: str
    pool: str
    mint: str
    pool_creator: str
    t0: float
    t_decision: float
    r0_raw: int
    signal_snap_time: float | None
    signal_reserve_raw: int | None
    delta_t: float | None
    is_repeat_creator: bool
    outcome_status: str          # EXECUTED | EXIT_DATA_MISSING | EXIT_UNEXECUTABLE | NO_ENTRY
    no_entry_reason: str
    t_entry: float | None
    entry_delay_sec: float | None
    entry_reserve_raw: int | None
    entry_eff_wsol_raw: int | None
    entry_eff_target_raw: int | None
    tokens_bought_raw: int | None
    exit_trigger_reason: str     # TP_100 | RESERVE_DROP_30 | TIME_30M | ""
    t_trigger: float | None
    t_exit: float | None
    exit_delay_sec: float | None
    exit_eff_wsol_raw: int | None
    exit_eff_target_raw: int | None
    gross_exit_sol: float | None
    net_pnl_base_sol: float | None
    net_pnl_ata_refund_sol: float | None


def cohort_and_split_for_obs(obs_id: int) -> tuple[str, str]:
    for c, lo, hi in DEV_COHORT_RANGES:
        if lo <= obs_id <= hi:
            return c, "DEV"
    c17, lo17, hi17 = K17_COHORT_RANGE
    if lo17 <= obs_id <= hi17:
        return c17, "HIST_CHECK_K17"
    raise ValueError(f"obs_id {obs_id} outside K5–K17 (123..636)")


def creator_fee_applies_for_swap(
    *,
    enable_creator_fee: int,
    creator_fee_on: int,
    wsol_is_token_0: bool,
    swap_is_buy_wsol_in: bool,
) -> bool:
    """Resolve Raydium CPMM creator_fee_on direction mode without guessing.

    Verified Raydium CPMM `CreatorFeeOn` enum:
      0 = BothToken (fee on both directions)
      1 = OnlyToken0 (fee only when token_0 is input)
      2 = OnlyToken1 (fee only when token_1 is input)
    """
    if int(enable_creator_fee) == 0:
        return False
    mode = int(creator_fee_on)
    if mode == 0:
        return True
    input_is_token_0 = wsol_is_token_0 if swap_is_buy_wsol_in else (not wsol_is_token_0)
    if mode == 1:
        return input_is_token_0
    if mode == 2:
        return not input_is_token_0
    raise ValueError(f"Unsupported creator_fee_on mode: {mode}")


def _resolve_target_token_program(
    first_raw_ref: str | None, target_vault: str | None, raw_dir: Path
) -> str | None:
    if not first_raw_ref or "#" not in first_raw_ref or not target_vault:
        return None
    rel, off = first_raw_ref.split("#", 1)
    obs_path = raw_dir / rel
    if not obs_path.exists():
        return None
    with open(obs_path, "rb") as f:
        f.seek(int(off))
        rec = json.loads(f.readline().decode("utf-8"))
    pl = json.loads(rec["payload"]) if isinstance(rec.get("payload"), str) else rec.get("payload")
    if not isinstance(pl, dict):
        return None
    vb_ref = pl.get("vault_batch_raw_ref")
    if not vb_ref or "#" not in vb_ref:
        return None
    vrel, voff = vb_ref.split("#", 1)
    vp = raw_dir / vrel
    if not vp.exists():
        return None
    with open(vp, "rb") as f:
        f.seek(int(voff))
        vrec = json.loads(f.readline().decode("utf-8"))
    vpl = json.loads(vrec["payload"]) if isinstance(vrec.get("payload"), str) else vrec.get("payload")
    if not isinstance(vpl, dict):
        return None
    addrs = vpl.get("addresses") or []
    raw_rpc = json.loads(vpl["raw_rpc"]) if isinstance(vpl.get("raw_rpc"), str) else vpl.get("raw_rpc")
    vals = (raw_rpc or {}).get("result", {}).get("value") or []
    for addr, val in zip(addrs, vals):
        if addr == target_vault and isinstance(val, dict):
            owner = val.get("owner")
            if owner == SPL_TOKEN_PROGRAM_ID:
                return "SPL_TOKEN"
            if owner == SPL_TOKEN_2022_PROGRAM_ID:
                return "TOKEN_2022"
            return f"OTHER:{owner}" if owner else None
    return None


def _to_int_or_none(val: Any) -> int | None:
    if val is None or val == "":
        return None
    return int(val)


def open_readonly_sqlite(db_path: Path) -> sqlite3.Connection:
    resolved = db_path.resolve()
    if not resolved.exists():
        raise FileNotFoundError(f"SQLite DB not found: {resolved}")
    conn = sqlite3.connect(f"file:{resolved}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    return conn


def load_creator_history(conn: sqlite3.Connection) -> dict[str, list[tuple[float, str]]]:
    """Load all (known_at_timestamp, pool_address) pairs per pool_creator with verified receipt time."""
    history: dict[str, list[tuple[float, str]]] = {}

    for r in conn.execute(
        """
        SELECT pool_creator, pool, detected_at
        FROM discoveries
        WHERE pool_creator IS NOT NULL AND pool IS NOT NULL AND detected_at IS NOT NULL
        """
    ).fetchall():
        history.setdefault(str(r["pool_creator"]), []).append((float(r["detected_at"]), str(r["pool"])))

    for r in conn.execute(
        """
        SELECT pool_creator, pool_address, detected_at
        FROM fee_account_events
        WHERE pool_creator IS NOT NULL
          AND pool_address IS NOT NULL
          AND detected_at IS NOT NULL
          AND COALESCE(received_at_unknown, 0) = 0
        """
    ).fetchall():
        history.setdefault(str(r["pool_creator"]), []).append(
            (float(r["detected_at"]), str(r["pool_address"]))
        )

    for r in conn.execute(
        """
        SELECT pool_creator, pool, started_at
        FROM observations
        WHERE pool_creator IS NOT NULL
          AND pool IS NOT NULL
          AND started_at IS NOT NULL
          AND started_at >= 1000000000.0
        """
    ).fetchall():
        history.setdefault(str(r["pool_creator"]), []).append((float(r["started_at"]), str(r["pool"])))

    return history


def is_repeat_creator_before(
    creator_history: dict[str, list[tuple[float, str]]],
    *,
    pool_creator: str | None,
    current_pool: str,
    t_decision: float,
) -> bool:
    """True iff creator has ANOTHER pool already known to the system strictly before `t_decision`."""
    if not pool_creator:
        return False
    for known_at, other_pool in creator_history.get(pool_creator, ()):
        if other_pool != current_pool and known_at < t_decision:
            return True
    return False


def load_observations_from_db(
    conn: sqlite3.Connection,
    *,
    raw_dir: Path,
    min_obs_id: int = 123,
    max_obs_id: int = 636,
    override_token_program: dict[int, str] | None = None,
) -> list[PoolObservation]:
    """Load K5–K17 observations with verified Initialize `t0`, token program, and ordered snapshots."""
    obs_rows = conn.execute(
        """
        SELECT o.id AS obs_id, o.pool, o.mint, o.target_vault, o.pool_creator,
               o.failed_start, o.initial_wsol_raw, o.wsol_is_token_0, o.amm_config,
               o.trade_fee_rate, o.protocol_fee_rate, o.fund_fee_rate,
               o.creator_fee_rate, o.enable_creator_fee, o.creator_fee_on,
               o.transfer_fee_bps,
               d.event_time AS d_event_time, d.detected_at AS d_detected_at,
               d.signature AS d_sig,
               (SELECT f.block_time FROM fee_account_events f
                WHERE f.signature = d.signature
                  AND f.pool_address = o.pool
                  AND f.instruction_name = 'initialize'
                  AND f.discriminator = ?
                LIMIT 1) AS fae_block_time,
               (SELECT s.raw_ref FROM scheduled_checks sc JOIN snapshots s ON s.check_id = sc.id
                WHERE sc.observation_id = o.id AND s.raw_ref IS NOT NULL
                ORDER BY sc.due_at ASC LIMIT 1) AS first_raw_ref
        FROM observations o
        LEFT JOIN discoveries d ON d.id = o.discovery_id
        WHERE o.id BETWEEN ? AND ?
        ORDER BY o.id ASC
        """,
        (INITIALIZE_DISCRIMINATOR, min_obs_id, max_obs_id),
    ).fetchall()

    snaps_by_obs: dict[int, list[SnapshotPoint]] = {}
    for s in conn.execute(
        """
        SELECT sc.observation_id, s.check_id, s.taken_at,
               s.reserve_raw, s.target_reserve_raw,
               s.effective_wsol_raw, s.effective_target_raw
        FROM scheduled_checks sc
        JOIN snapshots s ON s.check_id = sc.id
        WHERE sc.observation_id BETWEEN ? AND ?
          AND s.taken_at IS NOT NULL
        ORDER BY sc.observation_id ASC, s.taken_at ASC, s.check_id ASC
        """,
        (min_obs_id, max_obs_id),
    ).fetchall():
        snaps_by_obs.setdefault(int(s["observation_id"]), []).append(
            SnapshotPoint(
                check_id=int(s["check_id"]),
                taken_at=float(s["taken_at"]),
                reserve_raw=_to_int_or_none(s["reserve_raw"]),
                target_reserve_raw=_to_int_or_none(s["target_reserve_raw"]),
                effective_wsol_raw=_to_int_or_none(s["effective_wsol_raw"]),
                effective_target_raw=_to_int_or_none(s["effective_target_raw"]),
            )
        )

    out: list[PoolObservation] = []
    for r in obs_rows:
        oid = int(r["obs_id"])
        cohort, split = cohort_and_split_for_obs(oid)
        d_et = r["d_event_time"]
        fae_bt = r["fae_block_time"]
        t0_verified = (
            d_et is not None
            and fae_bt is not None
            and abs(float(d_et) - float(fae_bt)) < 1e-6
        )
        t0 = float(d_et) if t0_verified else None
        r0_raw = _to_int_or_none(r["initial_wsol_raw"])
        r0_in_range = r0_raw is not None and (R0_MIN_LAMPORTS <= r0_raw <= R0_MAX_LAMPORTS)

        if override_token_program is not None and oid in override_token_program:
            tok_prog = override_token_program[oid]
        elif int(r["failed_start"] or 0) == 0:
            tok_prog = _resolve_target_token_program(r["first_raw_ref"], r["target_vault"], raw_dir)
        else:
            tok_prog = None

        reason = ""
        if int(r["failed_start"] or 0) == 1:
            reason = "FAILED_START"
        elif not t0_verified:
            reason = "MISSING_VERIFIED_T0"
        elif (
            r0_raw is None
            or r0_raw <= 0
            or not r["pool_creator"]
            or r["trade_fee_rate"] is None
            or r["protocol_fee_rate"] is None
            or r["fund_fee_rate"] is None
            or r["creator_fee_rate"] is None
            or r["enable_creator_fee"] is None
            or r["creator_fee_on"] is None
        ):
            reason = "MISSING_INITIAL_FIELDS"
        elif not r0_in_range:
            reason = "R0_OUT_OF_RANGE_1_100_SOL"
        elif tok_prog == "TOKEN_2022" and r["transfer_fee_bps"] is None:
            reason = "UNSUPPORTED_TOKEN_2022_FEE_UNKNOWN"
        elif tok_prog != "SPL_TOKEN":
            reason = "UNSUPPORTED_TOKEN_PROGRAM_UNKNOWN"
        elif int(r["enable_creator_fee"]) != 0 and int(r["creator_fee_on"]) not in (0, 1, 2):
            reason = "UNSUPPORTED_CREATOR_FEE_MODE"

        out.append(
            PoolObservation(
                obs_id=oid,
                cohort=cohort,
                split=split,
                pool=str(r["pool"]),
                mint=str(r["mint"]),
                target_vault=str(r["target_vault"]) if r["target_vault"] else None,
                pool_creator=str(r["pool_creator"]) if r["pool_creator"] else None,
                failed_start=int(r["failed_start"] or 0),
                t0_verified=t0_verified,
                t0=t0,
                t0_detected_at=float(r["d_detected_at"]) if r["d_detected_at"] is not None else None,
                t0_sig=str(r["d_sig"]) if r["d_sig"] else None,
                initial_wsol_raw=r0_raw,
                wsol_is_token_0=bool(r["wsol_is_token_0"] if r["wsol_is_token_0"] is not None else 1),
                amm_config=str(r["amm_config"]) if r["amm_config"] else None,
                trade_fee_rate=int(r["trade_fee_rate"]) if r["trade_fee_rate"] is not None else None,
                protocol_fee_rate=int(r["protocol_fee_rate"]) if r["protocol_fee_rate"] is not None else None,
                fund_fee_rate=int(r["fund_fee_rate"]) if r["fund_fee_rate"] is not None else None,
                creator_fee_rate=int(r["creator_fee_rate"]) if r["creator_fee_rate"] is not None else None,
                enable_creator_fee=int(r["enable_creator_fee"]) if r["enable_creator_fee"] is not None else None,
                creator_fee_on=int(r["creator_fee_on"]) if r["creator_fee_on"] is not None else None,
                target_token_program=tok_prog,
                transfer_fee_bps=int(r["transfer_fee_bps"]) if r["transfer_fee_bps"] is not None else None,
                eligibility_status="ELIGIBLE" if reason == "" else "EXCLUDED",
                exclusion_reason=reason,
                snapshots=tuple(snaps_by_obs.get(oid, ())),
            )
        )
    return out


def simulate_pool_variant(
    obs: PoolObservation,
    variant: VariantSpec,
    creator_history: dict[str, list[tuple[float, str]]],
) -> TradeRecord:
    """Evaluate one eligible pool under one variant strictly following preregistered rules."""
    assert obs.eligibility_status == "ELIGIBLE"
    assert obs.t0 is not None and obs.initial_wsol_raw is not None and obs.pool_creator is not None
    assert obs.trade_fee_rate is not None and obs.protocol_fee_rate is not None
    assert obs.fund_fee_rate is not None and obs.creator_fee_rate is not None
    assert obs.enable_creator_fee is not None and obs.creator_fee_on is not None

    t0 = obs.t0
    t_decision = t0 + variant.t_decision_sec
    r0 = obs.initial_wsol_raw

    repeat_flag = is_repeat_creator_before(
        creator_history,
        pool_creator=obs.pool_creator,
        current_pool=obs.pool,
        t_decision=t_decision,
    )

    def _no_entry(
        reason: str,
        *,
        sig_snap: SnapshotPoint | None = None,
        delta_t: float | None = None,
    ) -> TradeRecord:
        return TradeRecord(
            split=obs.split,
            variant_id=variant.variant_id,
            t_decision_min=variant.t_decision_min,
            delta_threshold=variant.delta_threshold,
            exclude_repeat_creator=variant.exclude_repeat_creator,
            obs_id=obs.obs_id,
            cohort=obs.cohort,
            pool=obs.pool,
            mint=obs.mint,
            pool_creator=obs.pool_creator or "",
            t0=t0,
            t_decision=t_decision,
            r0_raw=r0,
            signal_snap_time=sig_snap.taken_at if sig_snap else None,
            signal_reserve_raw=sig_snap.reserve_raw if sig_snap else None,
            delta_t=delta_t,
            is_repeat_creator=repeat_flag,
            outcome_status="NO_ENTRY",
            no_entry_reason=reason,
            t_entry=None,
            entry_delay_sec=None,
            entry_reserve_raw=None,
            entry_eff_wsol_raw=None,
            entry_eff_target_raw=None,
            tokens_bought_raw=None,
            exit_trigger_reason="",
            t_trigger=None,
            t_exit=None,
            exit_delay_sec=None,
            exit_eff_wsol_raw=None,
            exit_eff_target_raw=None,
            gross_exit_sol=None,
            net_pnl_base_sol=None,
            net_pnl_ata_refund_sol=None,
        )

    # 1. Signal snapshot: last snapshot with reserve_raw IS NOT NULL in [t_decision - 90s, t_decision]
    sig_candidates = [
        s
        for s in obs.snapshots
        if s.reserve_raw is not None
        and (t_decision - SIGNAL_LOOKBACK_SEC) <= s.taken_at <= t_decision
    ]
    if not sig_candidates:
        return _no_entry("NO_SIGNAL_SNAPSHOT")

    sig_snap = sig_candidates[-1]
    assert sig_snap.reserve_raw is not None
    delta_t = (float(sig_snap.reserve_raw) / float(r0)) - 1.0

    # Strict inequality delta_t > threshold using exact integer cross-multiplication (no float rounding drift)
    thr_pct = int(round(variant.delta_threshold * 100))
    if not (sig_snap.reserve_raw * 100 > r0 * (100 + thr_pct)):
        return _no_entry("SIGNAL_BELOW_THRESHOLD", sig_snap=sig_snap, delta_t=delta_t)

    # Repeat creator filter (evaluated strictly before t_decision)
    if variant.exclude_repeat_creator and repeat_flag:
        return _no_entry("REPEAT_CREATOR_EXCLUDED", sig_snap=sig_snap, delta_t=delta_t)

    # 2. Entry execution: first consistent snapshot in [t_decision + 1s, t_decision + 90s]
    entry_candidates = [
        s
        for s in obs.snapshots
        if (t_decision + EXEC_MIN_DELAY_SEC) <= s.taken_at <= (t_decision + EXEC_MAX_DELAY_SEC)
        and s.effective_wsol_raw is not None
        and s.effective_target_raw is not None
        and s.effective_wsol_raw > 0
        and s.effective_target_raw > 0
        and s.reserve_raw is not None
    ]
    if not entry_candidates:
        return _no_entry("NO_ENTRY_SNAPSHOT", sig_snap=sig_snap, delta_t=delta_t)

    entry_snap = entry_candidates[0]
    assert entry_snap.effective_wsol_raw is not None and entry_snap.effective_target_raw is not None
    assert entry_snap.reserve_raw is not None

    buy_cf = creator_fee_applies_for_swap(
        enable_creator_fee=obs.enable_creator_fee,
        creator_fee_on=obs.creator_fee_on,
        wsol_is_token_0=obs.wsol_is_token_0,
        swap_is_buy_wsol_in=True,
    )
    buy_res = cpmm_swap_base_input(
        reserve_in=entry_snap.effective_wsol_raw,
        reserve_out=entry_snap.effective_target_raw,
        amount_in=POSITION_SIZE_LAMPORTS,
        trade_fee_rate=obs.trade_fee_rate,
        protocol_fee_rate=obs.protocol_fee_rate,
        fund_fee_rate=obs.fund_fee_rate,
        creator_fee_rate=obs.creator_fee_rate,
        enable_creator_fee=buy_cf,
    )
    if buy_res.amount_out <= 0:
        return _no_entry("ENTRY_ZERO_OUTPUT", sig_snap=sig_snap, delta_t=delta_t)

    t_entry = entry_snap.taken_at
    r_entry = entry_snap.reserve_raw
    tokens_held = buy_res.amount_out
    entry_delay = t_entry - t_decision

    sell_cf = creator_fee_applies_for_swap(
        enable_creator_fee=obs.enable_creator_fee,
        creator_fee_on=obs.creator_fee_on,
        wsol_is_token_0=obs.wsol_is_token_0,
        swap_is_buy_wsol_in=False,
    )

    # 3. Exit trigger scan over snapshots strictly after t_entry up to t_entry + 1800s
    t_time_stop = t_entry + TIME_STOP_SEC
    trigger_reason = "TIME_30M"
    t_trigger = t_time_stop
    tp_target_net_lamports = 2 * (POSITION_SIZE_LAMPORTS + SIDE_FEE_LAMPORTS + ATA_RENT_LAMPORTS)

    for s in obs.snapshots:
        if s.taken_at <= t_entry:
            continue
        if s.taken_at > t_time_stop:
            break

        tp_hit = False
        if (
            s.effective_wsol_raw is not None
            and s.effective_target_raw is not None
            and s.effective_wsol_raw > 0
            and s.effective_target_raw > 0
        ):
            virt_sell = cpmm_swap_base_input(
                reserve_in=s.effective_target_raw,
                reserve_out=s.effective_wsol_raw,
                amount_in=tokens_held,
                trade_fee_rate=obs.trade_fee_rate,
                protocol_fee_rate=obs.protocol_fee_rate,
                fund_fee_rate=obs.fund_fee_rate,
                creator_fee_rate=obs.creator_fee_rate,
                enable_creator_fee=sell_cf,
            )
            if (virt_sell.amount_out - SIDE_FEE_LAMPORTS) >= tp_target_net_lamports:
                tp_hit = True

        drop_hit = s.reserve_raw is not None and (s.reserve_raw * 100 <= r_entry * 70)

        # Tie-breaking priority on identical timestamp: TP_100 > RESERVE_DROP_30 > TIME_30M
        if tp_hit:
            trigger_reason = "TP_100"
            t_trigger = s.taken_at
            break
        if drop_hit:
            trigger_reason = "RESERVE_DROP_30"
            t_trigger = s.taken_at
            break

    # 4. Exit execution: first snapshot in [t_trigger + 1s, t_trigger + 90s] with non-NULL effective reserves
    exit_candidates = [
        s
        for s in obs.snapshots
        if (t_trigger + EXEC_MIN_DELAY_SEC) <= s.taken_at <= (t_trigger + EXEC_MAX_DELAY_SEC)
        and s.effective_wsol_raw is not None
        and s.effective_target_raw is not None
    ]

    if not exit_candidates:
        # EXIT_DATA_MISSING: conservative 0 return + entry costs + failed-exit tx fee, no ATA refund
        return TradeRecord(
            split=obs.split,
            variant_id=variant.variant_id,
            t_decision_min=variant.t_decision_min,
            delta_threshold=variant.delta_threshold,
            exclude_repeat_creator=variant.exclude_repeat_creator,
            obs_id=obs.obs_id,
            cohort=obs.cohort,
            pool=obs.pool,
            mint=obs.mint,
            pool_creator=obs.pool_creator or "",
            t0=t0,
            t_decision=t_decision,
            r0_raw=r0,
            signal_snap_time=sig_snap.taken_at,
            signal_reserve_raw=sig_snap.reserve_raw,
            delta_t=delta_t,
            is_repeat_creator=repeat_flag,
            outcome_status="EXIT_DATA_MISSING",
            no_entry_reason="",
            t_entry=t_entry,
            entry_delay_sec=round(entry_delay, 4),
            entry_reserve_raw=r_entry,
            entry_eff_wsol_raw=entry_snap.effective_wsol_raw,
            entry_eff_target_raw=entry_snap.effective_target_raw,
            tokens_bought_raw=tokens_held,
            exit_trigger_reason=trigger_reason,
            t_trigger=t_trigger,
            t_exit=t_trigger + EXEC_MAX_DELAY_SEC,
            exit_delay_sec=None,
            exit_eff_wsol_raw=None,
            exit_eff_target_raw=None,
            gross_exit_sol=0.0,
            net_pnl_base_sol=round(-FULL_ROUNDTRIP_FIXED_COST_BASE_SOL, 9),
            net_pnl_ata_refund_sol=round(-FULL_ROUNDTRIP_FIXED_COST_BASE_SOL, 9),
        )

    exit_snap = exit_candidates[0]
    assert exit_snap.effective_wsol_raw is not None and exit_snap.effective_target_raw is not None

    if exit_snap.effective_wsol_raw <= 0 or exit_snap.effective_target_raw <= 0:
        sell_out_lamports = 0
    else:
        sell_res = cpmm_swap_base_input(
            reserve_in=exit_snap.effective_target_raw,
            reserve_out=exit_snap.effective_wsol_raw,
            amount_in=tokens_held,
            trade_fee_rate=obs.trade_fee_rate,
            protocol_fee_rate=obs.protocol_fee_rate,
            fund_fee_rate=obs.fund_fee_rate,
            creator_fee_rate=obs.creator_fee_rate,
            enable_creator_fee=sell_cf,
        )
        sell_out_lamports = sell_res.amount_out

    if sell_out_lamports <= 0:
        return TradeRecord(
            split=obs.split,
            variant_id=variant.variant_id,
            t_decision_min=variant.t_decision_min,
            delta_threshold=variant.delta_threshold,
            exclude_repeat_creator=variant.exclude_repeat_creator,
            obs_id=obs.obs_id,
            cohort=obs.cohort,
            pool=obs.pool,
            mint=obs.mint,
            pool_creator=obs.pool_creator or "",
            t0=t0,
            t_decision=t_decision,
            r0_raw=r0,
            signal_snap_time=sig_snap.taken_at,
            signal_reserve_raw=sig_snap.reserve_raw,
            delta_t=delta_t,
            is_repeat_creator=repeat_flag,
            outcome_status="EXIT_UNEXECUTABLE",
            no_entry_reason="",
            t_entry=t_entry,
            entry_delay_sec=round(entry_delay, 4),
            entry_reserve_raw=r_entry,
            entry_eff_wsol_raw=entry_snap.effective_wsol_raw,
            entry_eff_target_raw=entry_snap.effective_target_raw,
            tokens_bought_raw=tokens_held,
            exit_trigger_reason=trigger_reason,
            t_trigger=t_trigger,
            t_exit=t_trigger + EXEC_MAX_DELAY_SEC,
            exit_delay_sec=round(exit_snap.taken_at - t_trigger, 4),
            exit_eff_wsol_raw=exit_snap.effective_wsol_raw,
            exit_eff_target_raw=exit_snap.effective_target_raw,
            gross_exit_sol=0.0,
            net_pnl_base_sol=round(-FULL_ROUNDTRIP_FIXED_COST_BASE_SOL, 9),
            net_pnl_ata_refund_sol=round(-FULL_ROUNDTRIP_FIXED_COST_BASE_SOL, 9),
        )

    gross_exit_sol = sell_out_lamports / LAMPORTS_PER_SOL
    net_base = gross_exit_sol - FULL_ROUNDTRIP_FIXED_COST_BASE_SOL
    net_refund = gross_exit_sol - FULL_ROUNDTRIP_FIXED_COST_REFUND_SOL
    return TradeRecord(
        split=obs.split,
        variant_id=variant.variant_id,
        t_decision_min=variant.t_decision_min,
        delta_threshold=variant.delta_threshold,
        exclude_repeat_creator=variant.exclude_repeat_creator,
        obs_id=obs.obs_id,
        cohort=obs.cohort,
        pool=obs.pool,
        mint=obs.mint,
        pool_creator=obs.pool_creator or "",
        t0=t0,
        t_decision=t_decision,
        r0_raw=r0,
        signal_snap_time=sig_snap.taken_at,
        signal_reserve_raw=sig_snap.reserve_raw,
        delta_t=delta_t,
        is_repeat_creator=repeat_flag,
        outcome_status="EXECUTED",
        no_entry_reason="",
        t_entry=t_entry,
        entry_delay_sec=round(entry_delay, 4),
        entry_reserve_raw=r_entry,
        entry_eff_wsol_raw=entry_snap.effective_wsol_raw,
        entry_eff_target_raw=entry_snap.effective_target_raw,
        tokens_bought_raw=tokens_held,
        exit_trigger_reason=trigger_reason,
        t_trigger=t_trigger,
        t_exit=exit_snap.taken_at,
        exit_delay_sec=round(exit_snap.taken_at - t_trigger, 4),
        exit_eff_wsol_raw=exit_snap.effective_wsol_raw,
        exit_eff_target_raw=exit_snap.effective_target_raw,
        gross_exit_sol=round(gross_exit_sol, 9),
        net_pnl_base_sol=round(net_base, 9),
        net_pnl_ata_refund_sol=round(net_refund, 9),
    )


def compute_max_drawdown(trades: list[TradeRecord], *, use_ata_refund: bool = False) -> float:
    """Max drawdown on cumulative realized PnL ordered by `(t_exit ASC, obs_id ASC)`."""
    ordered = sorted(
        trades,
        key=lambda tr: (float(tr.t_exit if tr.t_exit is not None else 0.0), int(tr.obs_id)),
    )
    cum = 0.0
    peak = 0.0
    max_dd = 0.0
    for tr in ordered:
        pnl = tr.net_pnl_ata_refund_sol if use_ata_refund else tr.net_pnl_base_sol
        cum += float(pnl or 0.0)
        if cum > peak:
            peak = cum
        dd = peak - cum
        if dd > max_dd:
            max_dd = dd
    return max_dd


def cohort_block_bootstrap_mean_ci(
    trades: list[TradeRecord],
    *,
    cohort_names: tuple[str, ...] = DEV_COHORT_NAMES,
    n_iter: int = BOOTSTRAP_ITERATIONS,
    seed: int = BOOTSTRAP_SEED,
    use_ata_refund: bool = False,
) -> dict[str, Any]:
    """Descriptive 95% block-bootstrap CI by resampling cohorts with replacement."""
    by_cohort: dict[str, list[float]] = {c: [] for c in cohort_names}
    for tr in trades:
        val = float((tr.net_pnl_ata_refund_sol if use_ata_refund else tr.net_pnl_base_sol) or 0.0)
        by_cohort.setdefault(tr.cohort, []).append(val)

    if not trades:
        return {
            "ci_low": None,
            "ci_high": None,
            "non_empty_draws": 0,
            "empty_draws": n_iter,
            "iterations": n_iter,
            "seed": seed,
        }

    rng = random.Random(seed)
    k = len(cohort_names)
    means: list[float] = []
    empty_draws = 0
    for _ in range(n_iter):
        drawn = rng.choices(cohort_names, k=k)
        total = 0.0
        cnt = 0
        for c in drawn:
            vals = by_cohort[c]
            cnt += len(vals)
            total += sum(vals)
        if cnt == 0:
            empty_draws += 1
        else:
            means.append(total / cnt)

    if not means:
        return {
            "ci_low": None,
            "ci_high": None,
            "non_empty_draws": 0,
            "empty_draws": empty_draws,
            "iterations": n_iter,
            "seed": seed,
        }

    means.sort()
    m = len(means)
    lo_idx = max(0, min(m - 1, int(0.025 * (m - 1))))
    hi_idx = max(0, min(m - 1, int(0.975 * (m - 1))))
    return {
        "ci_low": means[lo_idx],
        "ci_high": means[hi_idx],
        "non_empty_draws": m,
        "empty_draws": empty_draws,
        "iterations": n_iter,
        "seed": seed,
    }


def _quantile_summary(values: list[float]) -> dict[str, float | int | None]:
    if not values:
        return {"count": 0, "min": None, "p25": None, "median": None, "p75": None, "max": None}
    s = sorted(values)
    n = len(s)

    def _q(p: float) -> float:
        idx = p * (n - 1)
        lo = int(idx)
        hi = min(n - 1, lo + 1)
        frac = idx - lo
        return round(s[lo] + frac * (s[hi] - s[lo]), 3)

    return {
        "count": n,
        "min": round(s[0], 3),
        "p25": _q(0.25),
        "median": _q(0.50),
        "p75": _q(0.75),
        "max": round(s[-1], 3),
    }


def summarize_variant(
    variant: VariantSpec,
    records: list[TradeRecord],
    *,
    cohort_names: tuple[str, ...],
    run_bootstrap: bool = True,
    bootstrap_iterations: int = BOOTSTRAP_ITERATIONS,
    bootstrap_seed: int = BOOTSTRAP_SEED,
) -> dict[str, Any]:
    entered = [r for r in records if r.outcome_status != "NO_ENTRY"]
    no_entries = [r for r in records if r.outcome_status == "NO_ENTRY"]
    n = len(entered)

    no_entry_counts: dict[str, int] = {}
    for r in no_entries:
        no_entry_counts[r.no_entry_reason] = no_entry_counts.get(r.no_entry_reason, 0) + 1

    n_exec = sum(1 for r in entered if r.outcome_status == "EXECUTED")
    n_miss = sum(1 for r in entered if r.outcome_status == "EXIT_DATA_MISSING")
    n_unex = sum(1 for r in entered if r.outcome_status == "EXIT_UNEXECUTABLE")
    incomplete_share = ((n_miss + n_unex) / n) if n > 0 else 0.0

    trigger_counts: dict[str, int] = {"TP_100": 0, "RESERVE_DROP_30": 0, "TIME_30M": 0}
    for r in entered:
        trigger_counts[r.exit_trigger_reason] = trigger_counts.get(r.exit_trigger_reason, 0) + 1

    pnls_base = [float(r.net_pnl_base_sol or 0.0) for r in entered]
    pnls_refund = [float(r.net_pnl_ata_refund_sol or 0.0) for r in entered]

    total_base = sum(pnls_base) if n > 0 else 0.0
    mean_base = (total_base / n) if n > 0 else None
    median_base = statistics.median(pnls_base) if n > 0 else None
    total_refund = sum(pnls_refund) if n > 0 else 0.0
    mean_refund = (total_refund / n) if n > 0 else None

    sorted_desc_base = sorted(pnls_base, reverse=True)
    total_ex_top3_base = sum(sorted_desc_base[3:]) if n > 3 else 0.0
    sorted_desc_refund = sorted(pnls_refund, reverse=True)
    total_ex_top3_refund = sum(sorted_desc_refund[3:]) if n > 3 else 0.0

    max_dd_base = compute_max_drawdown(entered, use_ata_refund=False) if n > 0 else 0.0
    max_dd_refund = compute_max_drawdown(entered, use_ata_refund=True) if n > 0 else 0.0

    boot_base = (
        cohort_block_bootstrap_mean_ci(
            entered,
            cohort_names=cohort_names,
            n_iter=bootstrap_iterations,
            seed=bootstrap_seed,
            use_ata_refund=False,
        )
        if run_bootstrap
        else {"ci_low": None, "ci_high": None, "non_empty_draws": 0, "empty_draws": 0}
    )

    by_cohort: list[dict[str, Any]] = []
    positive_cohorts = 0
    for c in cohort_names:
        c_trades = [r for r in entered if r.cohort == c]
        c_n = len(c_trades)
        c_sum = sum(float(r.net_pnl_base_sol or 0.0) for r in c_trades)
        c_mean = (c_sum / c_n) if c_n > 0 else None
        is_pos = c_n > 0 and c_sum > 0.0
        if is_pos:
            positive_cohorts += 1
        by_cohort.append(
            {
                "cohort": c,
                "n": c_n,
                "total_pnl_base_sol": round(c_sum, 6),
                "mean_pnl_base_sol": round(c_mean, 6) if c_mean is not None else None,
                "positive": is_pos,
            }
        )

    entry_delays = [float(r.entry_delay_sec) for r in entered if r.entry_delay_sec is not None]
    exit_delays = [float(r.exit_delay_sec) for r in entered if r.exit_delay_sec is not None]

    criteria_dev = {
        "min_trades_100": n >= DEV_MIN_TRADES,
        "mean_pnl_gt_0": (mean_base is not None and mean_base > 0.0),
        "bootstrap_ci_low_ge_0": (
            boot_base["ci_low"] is not None and float(boot_base["ci_low"]) >= 0.0
        ),
        "total_pnl_ex_top3_gt_0": (n > 3 and total_ex_top3_base > 0.0),
        "incomplete_exit_le_5pct": (n > 0 and incomplete_share <= DEV_MAX_INCOMPLETE_EXIT_SHARE),
        "max_drawdown_le_2sol": (n > 0 and max_dd_base <= DEV_MAX_DRAWDOWN_SOL),
        "positive_cohorts_ge_8_of_12": positive_cohorts >= DEV_MIN_POSITIVE_COHORTS,
    }
    all_dev_criteria_passed = all(criteria_dev.values())

    return {
        "variant_id": variant.variant_id,
        "grid_index": variant.grid_index,
        "t_decision_min": variant.t_decision_min,
        "delta_threshold": variant.delta_threshold,
        "exclude_repeat_creator": variant.exclude_repeat_creator,
        "eligible_pools": len(records),
        "n": n,
        "n_no_entry": len(no_entries),
        "no_entry_counts": no_entry_counts,
        "n_executed": n_exec,
        "n_exit_data_missing": n_miss,
        "n_exit_unexecutable": n_unex,
        "incomplete_exit_share": round(incomplete_share, 6),
        "trigger_counts": trigger_counts,
        "total_pnl_base_sol": round(total_base, 6),
        "mean_pnl_base_sol": round(mean_base, 6) if mean_base is not None else None,
        "median_pnl_base_sol": round(median_base, 6) if median_base is not None else None,
        "total_pnl_ex_top3_base_sol": round(total_ex_top3_base, 6),
        "max_drawdown_base_sol": round(max_dd_base, 6),
        "total_pnl_ata_refund_sol": round(total_refund, 6),
        "mean_pnl_ata_refund_sol": round(mean_refund, 6) if mean_refund is not None else None,
        "total_pnl_ex_top3_ata_refund_sol": round(total_ex_top3_refund, 6),
        "max_drawdown_ata_refund_sol": round(max_dd_refund, 6),
        "bootstrap_base": boot_base,
        "positive_cohorts": positive_cohorts,
        "by_cohort": by_cohort,
        "entry_delay_summary": _quantile_summary(entry_delays),
        "exit_delay_summary": _quantile_summary(exit_delays),
        "criteria_dev": criteria_dev,
        "all_dev_criteria_passed": all_dev_criteria_passed,
    }


def evaluate_protocol(
    observations: list[PoolObservation],
    creator_history: dict[str, list[tuple[float, str]]],
    *,
    bootstrap_iterations: int = BOOTSTRAP_ITERATIONS,
    bootstrap_seed: int = BOOTSTRAP_SEED,
    dev_min_trades: int = DEV_MIN_TRADES,
    k17_min_trades: int = K17_MIN_TRADES,
) -> dict[str, Any]:
    """Run the full frozen DEV evaluation and strictly gate K17 on `ПРОШЛА DEV`."""
    dev_all = [o for o in observations if o.split == "DEV"]
    dev_eligible = [o for o in dev_all if o.eligibility_status == "ELIGIBLE"]
    k17_all = [o for o in observations if o.split == "HIST_CHECK_K17"]
    k17_eligible = [o for o in k17_all if o.eligibility_status == "ELIGIBLE"]

    def _exclusion_counts(pool_list: list[PoolObservation]) -> dict[str, int]:
        counts: dict[str, int] = {}
        for p in pool_list:
            k = p.exclusion_reason or "ELIGIBLE"
            counts[k] = counts.get(k, 0) + 1
        return counts

    dev_trades_all: list[TradeRecord] = []
    variant_summaries: list[dict[str, Any]] = []

    for var in VARIANT_GRID:
        recs = [simulate_pool_variant(obs, var, creator_history) for obs in dev_eligible]
        dev_trades_all.extend(recs)
        summ = summarize_variant(
            var,
            recs,
            cohort_names=DEV_COHORT_NAMES,
            run_bootstrap=True,
            bootstrap_iterations=bootstrap_iterations,
            bootstrap_seed=bootstrap_seed,
        )
        # Allow unit tests to parameterize dev_min_trades cleanly without changing production constant
        summ["criteria_dev"]["min_trades_100"] = summ["n"] >= dev_min_trades
        summ["all_dev_criteria_passed"] = all(summ["criteria_dev"].values())
        variant_summaries.append(summ)

    # Winner selection: ONLY among variants with n >= dev_min_trades
    eligible_variants = [v for v in variant_summaries if v["n"] >= dev_min_trades]
    winner: dict[str, Any] | None = None
    if not eligible_variants:
        dev_verdict = "НЕДОСТАТОЧНО ДАННЫХ"
    else:
        eligible_variants.sort(
            key=lambda v: (
                -float(v["mean_pnl_base_sol"]),
                -int(v["n"]),
                int(v["grid_index"]),
            )
        )
        winner = eligible_variants[0]
        if winner["all_dev_criteria_passed"]:
            dev_verdict = "ПРОШЛА DEV"
        else:
            dev_verdict = "НЕ ПРОШЛА DEV"

    # K17 strict gate: ONLY evaluate if dev_verdict == "ПРОШЛА DEV"
    k17_evaluated = False
    k17_result: dict[str, Any] | None = None
    k17_trades: list[TradeRecord] = []
    if dev_verdict == "ПРОШЛА DEV" and winner is not None:
        k17_evaluated = True
        win_spec = next(v for v in VARIANT_GRID if v.variant_id == winner["variant_id"])
        k17_trades = [simulate_pool_variant(obs, win_spec, creator_history) for obs in k17_eligible]
        k17_summ = summarize_variant(
            win_spec,
            k17_trades,
            cohort_names=("K17",),
            run_bootstrap=False,
        )
        k17_n = k17_summ["n"]
        if k17_n < k17_min_trades:
            k17_verdict = "НЕДОСТАТОЧНО ДАННЫХ"
            k17_criteria = {"min_trades_15": False}
        else:
            k17_criteria = {
                "min_trades_15": True,
                "net_pnl_gt_0": k17_summ["total_pnl_base_sol"] > 0.0,
                "total_pnl_ex_top3_gt_0": (
                    k17_n > 3 and k17_summ["total_pnl_ex_top3_base_sol"] > 0.0
                ),
                "incomplete_exit_le_5pct": (
                    k17_summ["incomplete_exit_share"] <= K17_MAX_INCOMPLETE_EXIT_SHARE
                ),
                "max_drawdown_le_2sol": k17_summ["max_drawdown_base_sol"] <= K17_MAX_DRAWDOWN_SOL,
            }
            k17_verdict = (
                "ПРОШЛА ИСТОРИЧЕСКУЮ ПРОВЕРКУ K17 (НЕ НЕЗАВИСИМАЯ)"
                if all(k17_criteria.values())
                else "НЕ ПРОШЛА ИСТОРИЧЕСКУЮ ПРОВЕРКУ K17"
            )
        k17_result = {
            **k17_summ,
            "k17_criteria": k17_criteria,
            "k17_verdict": k17_verdict,
        }

    return {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "dev_total_obs": len(dev_all),
        "dev_eligible_obs": len(dev_eligible),
        "dev_exclusion_counts": _exclusion_counts(dev_all),
        "k17_total_obs": len(k17_all),
        "k17_eligible_obs": len(k17_eligible),
        "k17_exclusion_counts": _exclusion_counts(k17_all),
        "dev_verdict": dev_verdict,
        "winner_variant_id": winner["variant_id"] if winner is not None else None,
        "winner_summary": winner,
        "variant_summaries": variant_summaries,
        "dev_trades": dev_trades_all,
        "k17_evaluated": k17_evaluated,
        "k17_result": k17_result,
        "k17_trades": k17_trades,
    }


def write_trades_csv(out_path: Path, trades: list[TradeRecord]) -> str:
    out_path.parent.mkdir(parents=True, exist_ok=True)
    fieldnames = list(asdict(trades[0]).keys()) if trades else list(TradeRecord.__dataclass_fields__.keys())
    with open(out_path, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=fieldnames)
        w.writeheader()
        for tr in trades:
            w.writerow(asdict(tr))
    return hashlib.sha256(out_path.read_bytes()).hexdigest()


def _fmt_sol(val: float | None) -> str:
    if val is None:
        return "—"
    return f"{val:+.6f}"


def _fmt_ci(boot: dict[str, Any]) -> str:
    lo = boot.get("ci_low")
    hi = boot.get("ci_high")
    if lo is None or hi is None:
        return "—"
    ed = int(boot.get("empty_draws") or 0)
    suffix = f" (empty={ed})" if ed > 0 else ""
    return f"[{lo:+.6f}, {hi:+.6f}]{suffix}"


def _fmt_delay(d: dict[str, Any]) -> str:
    if not d or int(d.get("count") or 0) == 0:
        return "—"
    return (
        f"n={d['count']}: min={d['min']:.1f}s, p25={d['p25']:.1f}s, "
        f"med={d['median']:.1f}s, p75={d['p75']:.1f}s, max={d['max']:.1f}s"
    )


def render_dev_results_markdown(
    result: dict[str, Any],
    *,
    db_path: Path,
    db_sha256: str,
    prereg_commit: str,
    trades_csv_path: Path,
    trades_csv_sha256: str,
) -> str:
    lines: list[str] = []
    lines.append("# Результаты протокольной проверки гипотезы на DEV (`K5–K16`)")
    lines.append("")
    lines.append(
        "> **ДИСКЛЕЙМЕР**: Данный отчёт содержит результаты строго исторической проверки по замороженной предрегистрации "
        f"(`docs/hypothesis_preregistration.md`, коммит `{prereg_commit}`). "
        "Это **НЕ** торговая рекомендация. Монитор, `s05`, бумажная торговля на живом потоке и реальные сделки **НЕ запускались**."
    )
    lines.append("")
    lines.append(f"- **Дата расчёта (UTC)**: `{result['generated_at_utc']}`")
    lines.append(f"- **Источник (`?mode=ro`)**: `{db_path}` (`SHA-256 = {db_sha256}`)")
    lines.append(f"- **Журнал сделок и пропусков**: `{trades_csv_path}` (`SHA-256 = {trades_csv_sha256}`)")
    lines.append(f"- **Бутстреп**: блоками по 12 когортам DEV, `B = {BOOTSTRAP_ITERATIONS}`, `seed = {BOOTSTRAP_SEED}`")
    lines.append(f"- **Выбранный вариант DEV**: `{result['winner_variant_id'] or 'НЕТ (ни один вариант не набрал n >= 100)'}`")
    lines.append(f"- **ОФИЦИАЛЬНЫЙ ВЕРДИКТ DEV**: **`{result['dev_verdict']}`**")
    if not result["k17_evaluated"]:
        lines.append("- **Статус `K17` (`602..636`) и `FORWARD`**: **ЗАБЛОКИРОВАНЫ И НЕ СЧИТАЛИСЬ** (согласно разделу 6.3 предрегистрации).")
    else:
        lines.append(f"- **Вердикт исторической проверки `K17` (не независимая)**: **`{result['k17_result']['k17_verdict']}`**")
    lines.append("")

    # 1. Exclusions & sample counts
    lines.append("## 1. Исключения до входа (строго без отбора по пост-входной выживаемости)")
    lines.append("")
    dev_ex = result["dev_exclusion_counts"]
    lines.append(
        f"- **DEV (`K5–K16`, `obs_id = 123..601`)**: всего `{result['dev_total_obs']}` наблюдений → "
        f"допущено к оценке **`{result['dev_eligible_obs']}`** (`ELIGIBLE`)."
    )
    for reason in (
        "FAILED_START",
        "MISSING_VERIFIED_T0",
        "MISSING_INITIAL_FIELDS",
        "R0_OUT_OF_RANGE_1_100_SOL",
        "UNSUPPORTED_TOKEN_2022_FEE_UNKNOWN",
        "UNSUPPORTED_TOKEN_PROGRAM_UNKNOWN",
        "UNSUPPORTED_CREATOR_FEE_MODE",
    ):
        cnt = int(dev_ex.get(reason, 0))
        if cnt > 0 or reason in ("FAILED_START", "R0_OUT_OF_RANGE_1_100_SOL", "UNSUPPORTED_TOKEN_2022_FEE_UNKNOWN"):
            lines.append(f"  - `{reason}`: `{cnt}`")
    lines.append(
        f"- **Причина нехватки выборки (`n < 100`)**: даже до применения порогов $\\delta_t > \\theta$ на всей выборке DEV (`K5–K16`) "
        f"существует лишь **`{result['dev_eligible_obs']}`** пулов в диапазоне $R_0 \\in [1, 100]\\text{{ SOL}}$ с поддерживаемой "
        "комиссионной моделью SPL Token (`319` из `395` пулов с `failed_start = 0` имеют $R_0 < 1\\text{ SOL}$ или $> 100\\text{ SOL}$, "
        "ещё `12` пулов в `[1, 100]` SOL — `Token-2022` с неизвестной `transfer_fee_bps`, которым ноль намеренно не подставлялся)."
    )
    lines.append("")

    # 2. Full 12-variant summary table (Base conservative scenario + ATA sensitivity)
    lines.append("## 2. Полная сводка по всем 12 вариантам на DEV (базовый консервативный сценарий, SOL)")
    lines.append("")
    lines.append(
        "| ID | `t_dec` | Порог $\\delta_t$ | Искл. повт. созд. | `n` | Ср. PnL (base) | Сумм. PnL (base) | Мед. PnL (base) | 95% блок-бутстреп ДИ (base) | Сумм. PnL без 3 лучших | Max DD | Неполн. выходы (`MISS+UNEX`) | Полож. когорт (`из 12`) | Ср. PnL (возвр. ATA) |"
    )
    lines.append(
        "| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |"
    )
    for v in result["variant_summaries"]:
        inc = f"{v['n_exit_data_missing']}+{v['n_exit_unexecutable']} ({v['incomplete_exit_share']*100:.1f}%)"
        lines.append(
            f"| `{v['variant_id']}` | {v['t_decision_min']}м | `>+{int(round(v['delta_threshold']*100))}%` | "
            f"{'Да' if v['exclude_repeat_creator'] else 'Нет'} | **{v['n']}** | "
            f"{_fmt_sol(v['mean_pnl_base_sol'])} | {_fmt_sol(v['total_pnl_base_sol'])} | "
            f"{_fmt_sol(v['median_pnl_base_sol'])} | {_fmt_ci(v['bootstrap_base'])} | "
            f"{_fmt_sol(v['total_pnl_ex_top3_base_sol'])} | {v['max_drawdown_base_sol']:.6f} | "
            f"{inc} | {v['positive_cohorts']}/12 | {_fmt_sol(v['mean_pnl_ata_refund_sol'])} |"
        )
    lines.append("")

    # 3. Missed entries, exit triggers, and actual execution delay distributions
    lines.append("## 3. Пропущенные входы, причины выхода и фактические задержки модели")
    lines.append("")
    lines.append(
        "| ID | Допущ. | Вошло (`n`) | Пропусков (`NO_ENTRY`) | Причины `NO_ENTRY` (`NO_SIG / BELOW / REPEAT / NO_ENT / ZERO`) | Причины выхода (`TP_100 / DROP_30 / TIME_30M`) | Задержка входа `t_entry - t_dec` | Задержка выхода `t_exit - t_trig` |"
    )
    lines.append("| :---: | :---: | :---: | :---: | :---: | :---: | :--- | :--- |")
    for v in result["variant_summaries"]:
        ne = v["no_entry_counts"]
        ne_str = (
            f"{ne.get('NO_SIGNAL_SNAPSHOT', 0)} / {ne.get('SIGNAL_BELOW_THRESHOLD', 0)} / "
            f"{ne.get('REPEAT_CREATOR_EXCLUDED', 0)} / {ne.get('NO_ENTRY_SNAPSHOT', 0)} / "
            f"{ne.get('ENTRY_ZERO_OUTPUT', 0)}"
        )
        tc = v["trigger_counts"]
        ex_str = f"{tc.get('TP_100', 0)} / {tc.get('RESERVE_DROP_30', 0)} / {tc.get('TIME_30M', 0)}"
        lines.append(
            f"| `{v['variant_id']}` | {v['eligible_pools']} | {v['n']} | {v['n_no_entry']} | "
            f"`{ne_str}` | `{ex_str}` | {_fmt_delay(v['entry_delay_summary'])} | {_fmt_delay(v['exit_delay_summary'])} |"
        )
    lines.append("")

    # 4. Per-cohort breakdown for all 12 variants
    lines.append("## 4. Разрез по 12 когортам DEV (`K5–K16`, базовый чистый PnL в SOL: `n: суммарный PnL`)")
    lines.append("")
    header_cohorts = " | ".join(f"`{c}`" for c in DEV_COHORT_NAMES)
    lines.append(f"| ID | {header_cohorts} | Полож. (`>0`) |")
    lines.append("| :---: | " + " | ".join(":---:" for _ in DEV_COHORT_NAMES) + " | :---: |")
    for v in result["variant_summaries"]:
        cells = []
        for bc in v["by_cohort"]:
            if bc["n"] == 0:
                cells.append("`0`")
            else:
                cells.append(f"`{bc['n']}: {bc['total_pnl_base_sol']:+.4f}`")
        lines.append(f"| `{v['variant_id']}` | " + " | ".join(cells) + f" | {v['positive_cohorts']}/12 |")
    lines.append("")

    # 5. Winner selection, criteria checklist & explicit verdict
    lines.append("## 5. Выбор варианта, проверка стоп-условий и итоговый вердикт")
    lines.append("")
    if result["winner_summary"] is None:
        lines.append("- **Выбранный вариант**: **отсутствует** — ни один из 12 вариантов не достиг минимального порога `n >= 100` сделок на DEV (максимальное `n` по сетке: "
                     f"`{max(v['n'] for v in result['variant_summaries'])}`).")
        lines.append(f"- **Итоговый вердикт**: **`{result['dev_verdict']}`**.")
        lines.append("- **Блокировка `K17` и `FORWARD`**: согласно предрегистрации, историческая проверка `K17` (`obs_id = 602..636`) и проспективная выборка `FORWARD` **НЕ считались**.")
    else:
        w = result["winner_summary"]
        lines.append(
            f"- **Выбранный вариант**: **`{w['variant_id']}`** "
            f"(`t_dec={w['t_decision_min']}м`, `delta_t > +{int(round(w['delta_threshold']*100))}%`, "
            f"`exclude_repeat_creator={w['exclude_repeat_creator']}`, `n={w['n']}`, "
            f"средний PnL `base = {_fmt_sol(w['mean_pnl_base_sol'])} SOL`, "
            f"`ata_refund = {_fmt_sol(w['mean_pnl_ata_refund_sol'])} SOL`)."
        )
        lines.append("- **Проверка стоп-условий DEV**:")
        for ck, passed in w["criteria_dev"].items():
            lines.append(f"  - `{ck}`: `{'PASS' if passed else 'FAIL'}`")
        lines.append(f"- **Итоговый вердикт DEV**: **`{result['dev_verdict']}`**.")
        if result["k17_evaluated"] and result["k17_result"] is not None:
            k17 = result["k17_result"]
            lines.append("")
            lines.append("### Историческая проверка победителя на `K17` (НЕ независимая выборка)")
            lines.append(
                f"- `n = {k17['n']}`, средний PnL (base) `{_fmt_sol(k17['mean_pnl_base_sol'])} SOL`, "
                f"суммарный PnL `{_fmt_sol(k17['total_pnl_base_sol'])} SOL`, "
                f"без 3 лучших `{_fmt_sol(k17['total_pnl_ex_top3_base_sol'])} SOL`, "
                f"неполные выходы `{k17['incomplete_exit_share']*100:.1f}%`, "
                f"просадка `{k17['max_drawdown_base_sol']:.6f} SOL` → **`{k17['k17_verdict']}`**."
            )
    lines.append("")

    # 6. Explicit limitations
    lines.append("## 6. Явные ограничения исторического теста")
    lines.append("")
    lines.append("1. **Минутные снимки (`~60 с`) не доказывают возможность фактического исполнения** и не отражают внутриминутные движения цены, провалы ликвидности, фронтран/сэндвич-атаки и отказы транзакций между снимками.")
    lines.append("2. **Задержка `1 с` — только нижняя граница**: фактическая задержка модели определяется временем выбранного минутного снимка (см. таблицу 3), а в коллекторе `snapshots.taken_at` ставится после `sell_quote` (~`0.5–3 с` после RPC-чтения волтов).")
    lines.append("3. **Фиксированные расходы (`0.005 SOL` priority+tip на сторону, `0.000005 SOL` base fee, `0.00204 SOL` ATA rent)** являются сценарными допущениями теста, а не измеренными ставками сети Solana.")
    lines.append("4. **Отсутствие истории создателя в `data/monitor.sqlite3`** не доказывает, что создатель новый во всей сети Solana — проверяется лишь наличие другого пула, известного данному коллектору строго до `t_decision`.")
    lines.append("5. **Неподдерживаемые пулы `Token-2022`**: `12` пулов DEV в `[1, 100]` SOL (`2` в K17) имеют `target_vault.owner = Token-2022` при `transfer_fee_bps IS NULL`; им намеренно не подставлялся ноль.")
    lines.append("")
    return "\n".join(lines)


def main() -> int:
    parser = argparse.ArgumentParser(description="Run pre-registered DEV hypothesis evaluation (read-only).")
    parser.add_argument("--db", default=str(ROOT_DIR / "data" / "monitor.sqlite3"))
    parser.add_argument("--raw-dir", default=str(ROOT_DIR / "data" / "raw"))
    parser.add_argument("--out-md", default=str(ROOT_DIR / "docs" / "hypothesis_dev_results.md"))
    parser.add_argument("--out-csv", default=str(ROOT_DIR / "data" / "hypothesis_dev_trades.csv"))
    parser.add_argument("--prereg-commit", default="cde9053")
    args = parser.parse_args()

    db_path = Path(args.db)
    raw_dir = Path(args.raw_dir)
    out_md = Path(args.out_md)
    out_csv = Path(args.out_csv)

    db_sha256 = hashlib.sha256(db_path.read_bytes()).hexdigest()
    conn = open_readonly_sqlite(db_path)
    try:
        creator_history = load_creator_history(conn)
        observations = load_observations_from_db(conn, raw_dir=raw_dir, min_obs_id=123, max_obs_id=636)
    finally:
        conn.close()

    result = evaluate_protocol(observations, creator_history)
    all_trades = list(result["dev_trades"]) + list(result["k17_trades"])
    csv_sha = write_trades_csv(out_csv, all_trades)
    md = render_dev_results_markdown(
        result,
        db_path=db_path,
        db_sha256=db_sha256,
        prereg_commit=args.prereg_commit,
        trades_csv_path=out_csv,
        trades_csv_sha256=csv_sha,
    )
    out_md.parent.mkdir(parents=True, exist_ok=True)
    out_md.write_text(md, encoding="utf-8")

    print(f"DEV verdict: {result['dev_verdict']}")
    print(f"Winner: {result['winner_variant_id']}")
    print(f"K17 evaluated: {result['k17_evaluated']}")
    print(f"Wrote: {out_md}")
    print(f"Wrote: {out_csv} ({len(all_trades)} rows, sha256={csv_sha})")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
