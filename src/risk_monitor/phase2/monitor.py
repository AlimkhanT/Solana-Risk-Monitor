"""Phase 2 Real-Time Monitor orchestrator (strictly read-only / alert-only).

Handles live WebSocket intake, immediate lp_mint/creator_lp_ata/wsol_vault subscriptions,
1-shot getMultipleAccounts enrichment, slot-0 bundle filtering, deferred/confirmed holder
concentration checks, sub-minute wSOL momentum tracking, Amendment 23 CollectCpFees exclusion
& staged drain alerts, observational LATE_LP_PROTECTED capture, landmark snapshots
(t = 3, 15, 30, 60 min), and TRANSIENT_GAP vs PERMANENT_DEGRADED reconnect recovery.
"""

from __future__ import annotations

import asyncio
import base64
from dataclasses import dataclass, field
import json
import ssl
import time
from typing import Any, Callable

import certifi

from ..mint import SPL_TOKEN_2022_PROGRAM_ID, SPL_TOKEN_PROGRAM_ID
from ..pool import parse_vault_account
from ..security import sanitize_text, sanitize_url
from ..tx_parser import classify_staged_creator_withdraw
from .alerts import AlertDispatcher
from .config import Phase2Config
from .filters import (
    BundleCheckResult,
    HolderConcentrationResult,
    ReserveMomentumTracker,
    evaluate_holder_concentration,
    evaluate_slot0_bundle,
)
from .parsers import (
    InitializedPool,
    parse_initial_accounts_snapshot,
    parse_initialize_tx_full,
    parse_lp_protection_tx,
)
from .rpc_adapter import Phase2RpcClient
from .state_db import Phase2StateDB

MIN_POOL_WATCH_SECONDS = 7200.0  # Minimum 120 minutes tracking from Initialize
LANDMARK_MINUTES: tuple[int, ...] = (3, 15, 30, 60)
PROTECTED_LP_STATUSES: frozenset[str] = frozenset({"LP_FULLY_BURNED", "LP_LOCKED"})


def resolve_monotonic_lp_status(
    current_status: str,
    *,
    event_type: str,
    incoming_status: str,
    is_drain: bool = False,
) -> str:
    """Enforce monotonicity of full LP protection statuses (LP_FULLY_BURNED, LP_LOCKED).

    - Real creator Withdraw (`is_drain=True`) transitions status to `CREATOR_DRAIN_DETECTED`
      while preserving historical `lp_protection_type` and `t_protect_sec` on the pool record.
    - Full protection statuses (`LP_FULLY_BURNED`, `LP_LOCKED`) cannot be downgraded by
      `OTHER`, `Deposit`, `Initialize`, unverified `TRANSFER`, or partial lock/burn events.
    """
    if is_drain:
        return "CREATOR_DRAIN_DETECTED"
    if current_status in PROTECTED_LP_STATUSES:
        if incoming_status == "LP_FULLY_BURNED":
            return "LP_FULLY_BURNED"
        if incoming_status == "LP_LOCKED" and current_status == "LP_LOCKED":
            return "LP_LOCKED"
        return current_status
    if event_type == "OTHER" and incoming_status == "UNKNOWN" and current_status not in ("", "UNKNOWN"):
        return current_status
    return incoming_status


@dataclass
class TrackedPool:
    init: InitializedPool
    momentum: ReserveMomentumTracker
    mint_authority: str | None = None
    freeze_authority: str | None = None
    permanent_delegate: str | None = None
    transfer_fee_bps: int | None = None
    mint_supply_raw: int | None = None
    lp_supply_initial: int | None = None
    last_creator_lp_balance: int | None = None
    cumulative_lp_burned: int = 0
    lp_status: str = "LP_HELD_BY_CREATOR"
    lp_protection_type: str | None = None  # Early protection only: "BURN" | "LOCK" | None
    t_protect_sec: float | None = None
    protected_lp_fraction: float | None = None
    late_protection_flag: bool = False
    late_protection_type: str | None = None  # Observational post-window protection: "BURN" | "LOCK" | None
    t_protect_sec_late: float | None = None
    lp_protected_alert_emitted: bool = False
    late_lp_protected_alert_emitted: bool = False
    momentum_5m_alert_emitted: bool = False
    candidate_emitted: bool = False
    bundle_status: str = "PENDING"  # "CLEAN" | "WARN_BUNDLE_BUY" | "DEGRADED"
    bundle_result: BundleCheckResult | None = None
    holder_status: str = "PENDING"  # "OK" | "WARN_HOLDER_CONCENTRATION" | "DEGRADED"
    holder_confirmed: bool = False
    holder_provisional: dict[str, Any] | None = None
    holder_check_count: int = 0
    holder_consecutive_warn_count: int = 0
    holder_warn_emitted: bool = False
    holder_result: HolderConcentrationResult | None = None
    holder_rechecks_done: set[int] = field(default_factory=set)
    drain_detected: bool = False
    first_drain_t_sec: float | None = None
    staged_drain: bool = False
    drain_txs: list[dict[str, Any]] = field(default_factory=list)
    degraded: bool = False
    degraded_reason: str | None = None
    gap_affected: bool = False
    landmarks_captured: set[int] = field(default_factory=set)
    transfer_counts_by_sender: dict[str, int] = field(default_factory=dict)
    seen_lp_sigs: set[str] = field(default_factory=set)
    last_lp_sig: str | None = None
    last_lp_slot: int | None = None
    last_pool_sig: str | None = None
    last_pool_slot: int | None = None
    session_label: str | None = None
    created_at: float = field(default_factory=time.time)

    @property
    def is_lp_protected(self) -> bool:
        """Early-window verified full LP protection only (partial/late protection never activates this)."""
        return self.lp_protection_type in ("BURN", "LOCK") and not self.drain_detected


class Phase2Monitor:
    """Strictly read-only Phase 2 real-time pool monitor."""

    def __init__(
        self,
        *,
        cfg: Phase2Config,
        rpc_client: Phase2RpcClient,
        state_db: Phase2StateDB,
        alerts: AlertDispatcher,
        now_fn: Callable[[], float] = time.time,
        session_label: str | None = None,
        keep_state: bool = False,
    ):
        cfg.validate()
        self.cfg = cfg
        self.rpc = rpc_client
        self.state_db = state_db
        self.alerts = alerts
        self._now = now_fn
        self.session_label = session_label
        self.keep_state = bool(keep_state)

        self.pools: dict[str, TrackedPool] = {}
        self.seen_init_sigs: set[str] = set()
        self.existing_db_pools: set[str] = set()
        if self.keep_state:
            existing_pools, existing_sigs = self.state_db.list_existing_pool_keys()
            self.existing_db_pools.update(existing_pools)
            self.seen_init_sigs.update(existing_sigs)

        self.lp_mint_to_pool: dict[str, str] = {}
        self.creator_lp_ata_to_pool: dict[str, str] = {}
        self.wsol_vault_to_pool: dict[str, str] = {}
        self.pending_ws_subscriptions: list[tuple[str, str, str]] = []  # (sub_type, address, pool)

        # Telemetry & reconnect tracking
        self.reconnect_count = 0
        self.transient_gap_count = 0
        self.permanent_degraded_count = 0
        self.total_downtime_seconds = 0.0
        self.unobserved_gaps_count = 0
        self.estimated_missed_events = 0
        self.recovered_events_count = 0
        self.last_gap_start: float | None = None
        self.last_gap_end: float | None = None
        self.last_gap_seconds: float | None = None
        self.last_replay_ok: bool = True
        self.last_gap_state: str | None = None
        self.degraded = False
        self.locker_collect_fees_excluded_count = 0
        self._stop_requested = False

    @property
    def effective_pool_watch_seconds(self) -> float:
        """Guarantee minimum 120 minutes (7200s) pool watch duration from Initialize."""
        return max(float(self.cfg.websocket.max_pool_watch_seconds), MIN_POOL_WATCH_SECONDS)

    def _persist_pool(self, tp: TrackedPool) -> None:
        self.state_db.upsert_pool(
            {
                "pool": tp.init.pool,
                "target_mint": tp.init.target_mint,
                "lp_mint": tp.init.lp_mint,
                "wsol_vault": tp.init.wsol_vault,
                "target_vault": tp.init.target_vault,
                "pool_creator": tp.init.pool_creator,
                "creator_lp_ata": tp.init.creator_lp_ata,
                "init_sig": tp.init.init_sig,
                "slot_0": tp.init.slot_0,
                "block_time": tp.init.block_time,
                "initial_wsol_raw": str(tp.init.initial_wsol_raw),
                "initial_target_raw": str(tp.init.initial_target_raw),
                "initial_lp_supply": (
                    str(tp.lp_supply_initial) if tp.lp_supply_initial is not None else None
                ),
                "mint_authority": tp.mint_authority,
                "freeze_authority": tp.freeze_authority,
                "permanent_delegate": tp.permanent_delegate,
                "transfer_fee_bps": tp.transfer_fee_bps,
                "mint_supply_raw": (
                    str(tp.mint_supply_raw) if tp.mint_supply_raw is not None else None
                ),
                "lp_status": tp.lp_status,
                "lp_protection_type": tp.lp_protection_type,
                "t_protect_sec": tp.t_protect_sec,
                "protected_lp_fraction": tp.protected_lp_fraction,
                "late_protection_flag": 1 if tp.late_protection_flag else 0,
                "t_protect_sec_late": tp.t_protect_sec_late,
                "bundle_status": tp.bundle_status,
                "holder_status": tp.holder_status,
                "holder_confirmed": 1 if tp.holder_confirmed else 0,
                "holder_provisional": tp.holder_provisional,
                "drain_detected": 1 if tp.drain_detected else 0,
                "t_drain_sec": tp.first_drain_t_sec,
                "staged_drain": 1 if tp.staged_drain else 0,
                "degraded": 1 if tp.degraded else 0,
                "degraded_reason": tp.degraded_reason,
                "gap_affected": 1 if tp.gap_affected else 0,
                "candidate_emitted": 1 if tp.candidate_emitted else 0,
                "last_lp_sig": tp.last_lp_sig,
                "last_lp_slot": tp.last_lp_slot,
                "last_pool_sig": tp.last_pool_sig,
                "last_pool_slot": tp.last_pool_slot,
                "session_label": tp.session_label or self.session_label,
            }
        )

    def _mark_pool_degraded(self, tp: TrackedPool, reason: str) -> None:
        tp.degraded = True
        tp.degraded_reason = reason
        self._persist_pool(tp)

    def _queue_pool_subscriptions(self, tp: TrackedPool) -> None:
        self.pending_ws_subscriptions.append(("logsSubscribe", tp.init.lp_mint, tp.init.pool))
        self.pending_ws_subscriptions.append(
            ("accountSubscribe", tp.init.creator_lp_ata, tp.init.pool)
        )
        self.pending_ws_subscriptions.append(
            ("accountSubscribe", tp.init.wsol_vault, tp.init.pool)
        )

    def _capture_due_landmarks(self, tp: TrackedPool, *, as_of_ts: float) -> list[int]:
        """Record state snapshots into state_db at landmarks t = 3, 15, 30, 60 min (data capture only)."""
        elapsed = float(as_of_ts) - tp.init.block_time
        captured_now: list[int] = []
        for lm_min in LANDMARK_MINUTES:
            lm_sec = float(lm_min * 60)
            if elapsed < lm_sec or lm_min in tp.landmarks_captured:
                continue
            tp.landmarks_captured.add(lm_min)
            alive = (tp.first_drain_t_sec is None) or (tp.first_drain_t_sec > lm_sec)
            prot_t = tp.t_protect_sec if tp.t_protect_sec is not None else tp.t_protect_sec_late
            prot_type = tp.lp_protection_type or tp.late_protection_type
            lp_protected_at_t = bool(
                prot_t is not None
                and prot_t <= lm_sec
                and (tp.first_drain_t_sec is None or prot_t < tp.first_drain_t_sec)
            )
            sample_at_t = tp.momentum._value_at_or_before(tp.init.block_time + lm_sec)
            r_over_r0 = (
                round(sample_at_t.ratio_to_r0, 6)
                if sample_at_t is not None
                else tp.momentum.snapshot().latest_ratio_to_r0
            )
            t_drain_for_row = None if alive else tp.first_drain_t_sec
            self.state_db.record_landmark(
                pool=tp.init.pool,
                landmark_min=lm_min,
                captured_at=float(as_of_ts),
                elapsed_sec=round(elapsed, 3),
                alive=alive,
                lp_protected_at_t=lp_protected_at_t,
                lp_protection_type=prot_type if lp_protected_at_t else None,
                lp_status=tp.lp_status,
                r_over_r0=r_over_r0,
                holder_status=tp.holder_status,
                holder_confirmed=tp.holder_confirmed,
                bundle_status=tp.bundle_status,
                t_drain_sec=t_drain_for_row,
                staged=bool(tp.staged_drain and not alive),
            )
            captured_now.append(lm_min)
        return captured_now

    def _run_due_holder_rechecks(self, tp: TrackedPool, *, as_of_ts: float) -> bool:
        """Execute any due scheduled holder rechecks (e.g. 180s, 300s) for a tracked pool."""
        if not self.cfg.holder_concentration.enabled:
            return False
        elapsed_s = float(as_of_ts) - tp.init.block_time
        ran_any = False
        for check_sec in self.cfg.holder_concentration.recheck_at_seconds:
            if elapsed_s >= float(check_sec) and check_sec not in tp.holder_rechecks_done:
                tp.holder_rechecks_done.add(check_sec)
                self._run_holder_concentration_check(
                    tp, is_provisional=False, is_scheduled_recheck=True, now_ts=as_of_ts
                )
                ran_any = True
        return ran_any

    def tick(self, *, now_ts: float | None = None) -> None:
        """Periodic timer hook for scheduled holder rechecks and landmark captures (t=3/15/30/60m)."""
        cur_ts = float(now_ts if now_ts is not None else self._now())
        watch_limit = self.effective_pool_watch_seconds
        for tp in list(self.pools.values()):
            if (cur_ts - tp.init.block_time) > watch_limit and all(
                m in tp.landmarks_captured for m in LANDMARK_MINUTES
            ):
                continue
            rechecked = self._run_due_holder_rechecks(tp, as_of_ts=cur_ts)
            captured = self._capture_due_landmarks(tp, as_of_ts=cur_ts)
            if rechecked or captured:
                self._persist_pool(tp)
            if rechecked:
                self._maybe_emit_candidate(tp)

    def on_initialize_signature(
        self, init_sig: str, *, received_at: float | None = None
    ) -> TrackedPool | None:
        """Process a newly discovered Raydium CPMM Initialize signature immediately at slot 0."""
        if not init_sig or init_sig in self.seen_init_sigs:
            return None
        self.seen_init_sigs.add(init_sig)

        tx_data, err = self.rpc.get_transaction(init_sig)
        if err or not tx_data:
            return None

        init_pool = parse_initialize_tx_full(tx_data)
        if init_pool is None:
            return None
        if init_pool.pool in self.pools:
            return self.pools[init_pool.pool]
        if self.keep_state and init_pool.pool in self.existing_db_pools:
            return None

        cur_ts = float(received_at if received_at is not None else self._now())
        t0_ts = init_pool.block_time if init_pool.block_time > 0 else cur_ts
        momentum = ReserveMomentumTracker(
            r0_raw=init_pool.initial_wsol_raw,
            t0_timestamp=t0_ts,
            cfg=self.cfg.momentum,
        )
        tp = TrackedPool(
            init=init_pool,
            momentum=momentum,
            lp_supply_initial=init_pool.initial_lp_supply,
            last_creator_lp_balance=init_pool.initial_lp_supply,
            last_lp_sig=init_sig,
            last_lp_slot=init_pool.slot_0,
            last_pool_sig=init_sig,
            last_pool_slot=init_pool.slot_0,
            session_label=self.session_label,
            created_at=cur_ts,
        )
        tp.seen_lp_sigs.add(init_sig)

        self.pools[init_pool.pool] = tp
        self.lp_mint_to_pool[init_pool.lp_mint] = init_pool.pool
        self.creator_lp_ata_to_pool[init_pool.creator_lp_ata] = init_pool.pool
        self.wsol_vault_to_pool[init_pool.wsol_vault] = init_pool.pool

        # Record initial reserve sample
        self.state_db.record_reserve_event(
            pool=init_pool.pool,
            timestamp=t0_ts,
            slot=init_pool.slot_0,
            reserve_raw=init_pool.initial_wsol_raw,
            delta_raw=0,
            ratio_to_r0=1.0,
            source="INITIALIZE",
        )

        # Immediately queue dynamic subscriptions for lp_mint, creator_lp_ata, wsol_vault
        self._queue_pool_subscriptions(tp)

        # Step 2: Immediate 1-shot getMultipleAccounts([target_mint, lp_mint, creator_lp_ata, wsol_vault, target_vault])
        self._run_initial_accounts_check(tp)

        # Step 4: Immediate Slot-0 bundle check
        if self.cfg.slot0_bundle.enabled:
            self._run_slot0_bundle_check(tp)
        else:
            tp.bundle_status = "CLEAN"

        # Step 5: Provisional t=0 Holder Concentration check (never emits WARN_HOLDER_CONCENTRATION at t=0)
        if self.cfg.holder_concentration.enabled:
            self._run_holder_concentration_check(
                tp, is_provisional=True, is_scheduled_recheck=False, now_ts=cur_ts
            )
        else:
            tp.holder_status = "OK"
            tp.holder_confirmed = True

        self._persist_pool(tp)
        self._maybe_emit_candidate(tp)
        return tp

    def _run_initial_accounts_check(self, tp: TrackedPool) -> None:
        addrs = [
            tp.init.target_mint,
            tp.init.lp_mint,
            tp.init.creator_lp_ata,
            tp.init.wsol_vault,
            tp.init.target_vault,
        ]
        acct_map, ctx_slot, err = self.rpc.get_multiple_accounts(addrs)
        if err:
            self._mark_pool_degraded(tp, f"initial_getMultipleAccounts_failed:{err}")
            return

        snap = parse_initial_accounts_snapshot(
            acct_map,
            target_mint=tp.init.target_mint,
            lp_mint=tp.init.lp_mint,
            creator_lp_ata=tp.init.creator_lp_ata,
            wsol_vault=tp.init.wsol_vault,
            target_vault=tp.init.target_vault,
            context_slot=ctx_slot,
        )
        tp.mint_authority = snap["mint_authority"]
        tp.freeze_authority = snap["freeze_authority"]
        tp.permanent_delegate = snap["permanent_delegate"]
        tp.transfer_fee_bps = snap["transfer_fee_bps"]
        if snap["mint_supply_raw"] is not None:
            tp.mint_supply_raw = int(snap["mint_supply_raw"])
        if tp.lp_supply_initial is None and snap["lp_supply_raw"] is not None:
            tp.lp_supply_initial = int(snap["lp_supply_raw"])
        if snap["creator_lp_balance"] is not None:
            tp.last_creator_lp_balance = int(snap["creator_lp_balance"])

        if snap["wsol_vault_balance"] is not None and snap["wsol_vault_balance"] != tp.init.initial_wsol_raw:
            self.on_wsol_vault_account_update(
                tp.init.pool,
                int(snap["wsol_vault_balance"]),
                slot=ctx_slot,
                timestamp=float(self._now()),
                source="INITIAL_GMA",
            )

        # If creator LP balance already dropped to 0 at slot 0, inspect lp_mint signatures by instruction/logs!
        if snap["atomic_lp_change_detected"]:
            self.replay_pool_lp_signatures(tp.init.pool)

    def _run_slot0_bundle_check(self, tp: TrackedPool) -> None:
        cfg = self.cfg.slot0_bundle
        slot_end = tp.init.slot_0 + max(0, cfg.slot_window)
        txs: list[dict[str, Any]] = []
        degraded = False

        sigs, sig_err = self.rpc.get_signatures_for_address(
            tp.init.pool, limit=cfg.signature_fetch_limit
        )
        if sig_err:
            degraded = True
        else:
            seen_sigs: set[str] = set()
            for entry in sigs:
                if entry.get("err") is not None:
                    continue
                sig = str(entry.get("signature") or "")
                slot = entry.get("slot")
                if not sig or sig == tp.init.init_sig or sig in seen_sigs:
                    continue
                if slot is not None and (int(slot) < tp.init.slot_0 or int(slot) > slot_end):
                    continue
                seen_sigs.add(sig)
                tx_data, tx_err = self.rpc.get_transaction(sig)
                if tx_data and not tx_err:
                    txs.append(tx_data)
                else:
                    degraded = True
            if sigs:
                newest = sigs[0]
                tp.last_pool_sig = str(newest.get("signature") or tp.last_pool_sig or "")
                if newest.get("slot") is not None:
                    tp.last_pool_slot = int(newest["slot"])

        # Optional getBlock(slot_0) fallback if getSignaturesForAddress failed or returned 0 slot-0 siblings
        if cfg.use_get_block_fallback and (sig_err is not None or not txs):
            block_data, block_err = self.rpc.get_block(tp.init.slot_0)
            if block_data and not block_err:
                degraded = False
                for btx in block_data.get("transactions") or []:
                    if not isinstance(btx, dict):
                        continue
                    btx_wrapped = {"result": {**btx, "slot": tp.init.slot_0}}
                    keys = (btx.get("transaction") or {}).get("message", {}).get("accountKeys") or []
                    key_strs = [k.get("pubkey", "") if isinstance(k, dict) else str(k) for k in keys]
                    loaded = (btx.get("meta") or {}).get("loadedAddresses") or {}
                    key_strs.extend(loaded.get("writable") or [])
                    key_strs.extend(loaded.get("readonly") or [])
                    if tp.init.pool in key_strs or tp.init.wsol_vault in key_strs:
                        txs.append(btx_wrapped)

        result = evaluate_slot0_bundle(
            slot_0=tp.init.slot_0,
            init_sig=tp.init.init_sig,
            wsol_vault=tp.init.wsol_vault,
            target_vault=tp.init.target_vault,
            initial_wsol_raw=tp.init.initial_wsol_raw,
            initial_target_raw=tp.init.initial_target_raw,
            txs=txs,
            cfg=cfg,
            degraded=degraded,
        )
        tp.bundle_result = result
        if result.warn_bundle_buy:
            tp.bundle_status = "WARN_BUNDLE_BUY"
            self.alerts.emit(
                "WARN_BUNDLE_BUY",
                pool=tp.init.pool,
                target_mint=tp.init.target_mint,
                degraded=tp.degraded or result.degraded,
                holder_provisional=tp.holder_provisional,
                details={
                    "slot_0": result.slot_0,
                    "slot0_buy_tx_count": result.slot0_buy_tx_count,
                    "slot0_unique_buyers": result.slot0_unique_buyers,
                    "slot0_wsol_inflow_ratio": result.slot0_wsol_inflow_ratio,
                    "slot0_target_absorbed_share": result.slot0_target_absorbed_share,
                    "jito_tip_tx_count": result.jito_tip_tx_count,
                    "jito_tip_accounts_seen": list(result.jito_tip_accounts_seen),
                    "reasons": list(result.reasons),
                },
            )
        elif result.degraded:
            tp.bundle_status = "DEGRADED"
            self._mark_pool_degraded(tp, "slot0_bundle_check_degraded")
        else:
            tp.bundle_status = "CLEAN"

    def _run_holder_concentration_check(
        self,
        tp: TrackedPool,
        *,
        is_provisional: bool = False,
        is_scheduled_recheck: bool = False,
        now_ts: float | None = None,
    ) -> None:
        cfg = self.cfg.holder_concentration
        check_ts = float(now_ts if now_ts is not None else self._now())
        res, err = self.rpc.get_token_largest_accounts(tp.init.target_mint)
        if err or not res:
            tp.holder_status = "DEGRADED"
            tp.holder_confirmed = False
            self._mark_pool_degraded(tp, f"holder_check_failed:{err}")
            return

        hc = evaluate_holder_concentration(
            largest_accounts_result=res,
            target_vault=tp.init.target_vault,
            mint_supply_raw=tp.mint_supply_raw,
            cfg=cfg,
            excluded_addresses=self.cfg.lp_protection.incinerator_addresses,
        )
        tp.holder_result = hc
        if hc.degraded:
            tp.holder_status = "DEGRADED"
            tp.holder_confirmed = False
            self._mark_pool_degraded(tp, f"holder_check_degraded:{','.join(hc.reasons)}")
            return

        tp.holder_check_count += 1
        status_now = "WARN_HOLDER_CONCENTRATION" if hc.warn_holder_concentration else "OK"

        # Step 2: t=0 measurement is strictly provisional; store in state_db & JSONL field, never emit WARN at t=0.
        if is_provisional:
            tp.holder_status = status_now
            tp.holder_confirmed = False
            tp.holder_consecutive_warn_count = 1 if hc.warn_holder_concentration else 0
            tp.holder_provisional = {
                "provisional": True,
                "status": status_now,
                "top1_share": hc.top1_share,
                "top5_share": hc.top5_share,
                "top10_share": hc.top10_share,
                "vault_share": hc.vault_share,
                "non_vault_accounts_count": hc.non_vault_accounts_count,
                "reasons": list(hc.reasons),
                "measured_at": check_ts,
            }
            return

        # Subsequent measurement (scheduled 180s/300s recheck or explicit confirmation check)
        if hc.warn_holder_concentration:
            tp.holder_consecutive_warn_count += 1
            tp.holder_status = "WARN_HOLDER_CONCENTRATION"
            confirmed_warn = bool(is_scheduled_recheck or tp.holder_consecutive_warn_count >= 2)
            if confirmed_warn:
                tp.holder_confirmed = True
                if not tp.holder_warn_emitted:
                    tp.holder_warn_emitted = True
                    self.alerts.emit(
                        "WARN_HOLDER_CONCENTRATION",
                        pool=tp.init.pool,
                        target_mint=tp.init.target_mint,
                        degraded=tp.degraded,
                        holder_provisional=tp.holder_provisional,
                        details={
                            "top1_share": hc.top1_share,
                            "top5_share": hc.top5_share,
                            "top10_share": hc.top10_share,
                            "vault_share": hc.vault_share,
                            "non_vault_accounts_count": hc.non_vault_accounts_count,
                            "reasons": list(hc.reasons),
                            "provisional": False,
                            "confirmed": True,
                            "consecutive_warn_count": tp.holder_consecutive_warn_count,
                        },
                    )
        else:
            tp.holder_consecutive_warn_count = 0
            tp.holder_status = "OK"
            tp.holder_confirmed = True

    def on_lp_log_signature(
        self,
        pool: str,
        signature: str,
        *,
        slot: int | None = None,
        received_at: float | None = None,
    ) -> dict[str, Any] | None:
        """Process a transaction touching a tracked pool's lp_mint or creator_lp_ata."""
        tp = self.pools.get(pool)
        if tp is None or not signature or signature in tp.seen_lp_sigs:
            return None
        tp.seen_lp_sigs.add(signature)
        tp.last_lp_sig = signature
        if slot is not None:
            tp.last_lp_slot = max(int(slot), int(tp.last_lp_slot or 0))

        tx_data, err = self.rpc.get_transaction(signature)
        if err or not tx_data:
            self._mark_pool_degraded(tp, f"lp_getTransaction_failed:{signature[:10]}:{err}")
            return None

        parsed = parse_lp_protection_tx(
            tx_data,
            pool_creator=tp.init.pool_creator,
            lp_mint=tp.init.lp_mint,
            creator_lp_ata=tp.init.creator_lp_ata,
            pool=tp.init.pool,
            init_block_time=tp.init.block_time,
            lp_supply_initial=tp.lp_supply_initial,
            cumulative_burned_before=tp.cumulative_lp_burned,
            lp_cfg=self.cfg.lp_protection,
        )
        if not parsed:
            return None

        if parsed.get("slot") is not None:
            tp.last_lp_slot = max(int(parsed["slot"]), int(tp.last_lp_slot or 0))

        cur_ts = float(received_at if received_at is not None else self._now())
        event_ts = (
            float(parsed["block_time"])
            if parsed.get("block_time") is not None
            else cur_ts
        )

        # Amendment 23: Raydium Locker CollectCpFees is strictly excluded as non-drain
        if parsed.get("is_locker_collect_fees"):
            self.state_db.record_lp_event(
                {
                    "pool": tp.init.pool,
                    "signature": signature,
                    "slot": parsed.get("slot"),
                    "block_time": parsed.get("block_time"),
                    "event_type": parsed["event_type"],
                    "instruction_name": parsed.get("instruction_name"),
                    "lp_status": parsed["lp_status"],
                    "burn_amount": parsed.get("burn_amount"),
                    "transfer_to": parsed.get("transfer_to"),
                    "is_locker_collect_fees": True,
                    "t_from_init_sec": parsed.get("t_from_init_sec"),
                    "staged_classification": None,
                    "is_staged_drain": False,
                    "recorded_at": cur_ts,
                }
            )
            self.locker_collect_fees_excluded_count += 1
            self._capture_due_landmarks(tp, as_of_ts=max(cur_ts, event_ts))
            self._persist_pool(tp)
            return parsed

        # Creator Withdraw / Drain detection (including staged creator withdraw)
        if parsed.get("is_drain"):
            t_drain = parsed.get("t_from_init_sec")
            if t_drain is None:
                t_drain = round(event_ts - tp.init.block_time, 3)
            t_drain_f = float(t_drain)

            # Capture any due landmarks strictly BEFORE this Withdraw so alive=1 is preserved accurately
            if t_drain_f > 0:
                self._capture_due_landmarks(
                    tp, as_of_ts=tp.init.block_time + max(0.0, t_drain_f - 0.001)
                )

            if parsed.get("parsed_drain"):
                tp.drain_txs.append(tx_data)
            staged = classify_staged_creator_withdraw(
                tp.drain_txs,
                pool_creator=tp.init.pool_creator,
                baseline_wsol_raw=tp.init.initial_wsol_raw,
                already_criterion_b=bool(
                    (parsed.get("parsed_drain") or {}).get("criterion_b_passed")
                ),
            )
            staged_cls = staged.get("classification")
            is_staged = bool(staged_cls == "STAGED_CREATOR_WITHDRAW")

            tp.drain_detected = True
            tp.lp_status = "CREATOR_DRAIN_DETECTED"
            if tp.first_drain_t_sec is None or t_drain_f < tp.first_drain_t_sec:
                tp.first_drain_t_sec = t_drain_f
            if is_staged:
                tp.staged_drain = True

            self.state_db.record_lp_event(
                {
                    "pool": tp.init.pool,
                    "signature": signature,
                    "slot": parsed.get("slot"),
                    "block_time": parsed.get("block_time"),
                    "event_type": parsed["event_type"],
                    "instruction_name": parsed.get("instruction_name"),
                    "lp_status": tp.lp_status,
                    "burn_amount": parsed.get("burn_amount"),
                    "transfer_to": parsed.get("transfer_to"),
                    "is_locker_collect_fees": False,
                    "t_from_init_sec": t_drain_f,
                    "staged_classification": staged_cls,
                    "is_staged_drain": is_staged,
                    "recorded_at": cur_ts,
                }
            )
            # Annotate already-captured landmarks (< t_drain_sec) with post-landmark drain metadata
            self.state_db.record_post_landmark_drain(
                pool=tp.init.pool,
                t_drain_sec=tp.first_drain_t_sec,
                staged=tp.staged_drain,
            )
            # Capture any landmarks at or after t_drain_sec (these record alive=0)
            self._capture_due_landmarks(tp, as_of_ts=max(cur_ts, event_ts))

            self.alerts.emit(
                "WARN_CREATOR_DRAIN",
                pool=tp.init.pool,
                target_mint=tp.init.target_mint,
                degraded=tp.degraded,
                holder_provisional=tp.holder_provisional,
                details={
                    "signature": signature,
                    "t_from_init_sec": t_drain_f,
                    "t_drain_sec": tp.first_drain_t_sec,
                    "criterion_b_passed": bool(
                        (parsed.get("parsed_drain") or {}).get("criterion_b_passed")
                    ),
                    "staged_classification": staged_cls,
                    "staged": tp.staged_drain,
                    "wsol_delta": (parsed.get("parsed_drain") or {}).get("wsol_delta"),
                },
            )
            self._persist_pool(tp)
            return parsed

        # Non-drain LP event (BURN / LOCK / TRANSFER / OTHER)
        sender_wallet = parsed.get("signer") or tp.init.pool_creator
        is_noise_transfer = False
        if parsed["event_type"] == "TRANSFER":
            cnt = tp.transfer_counts_by_sender.get(sender_wallet, 0) + 1
            tp.transfer_counts_by_sender[sender_wallet] = cnt
            if cnt >= int(self.cfg.lp_protection.transfer_noise_min_count):
                is_noise_transfer = True

        prot_frac = parsed.get("protected_lp_fraction")
        self.state_db.record_lp_event(
            {
                "pool": tp.init.pool,
                "signature": signature,
                "slot": parsed.get("slot"),
                "block_time": parsed.get("block_time"),
                "event_type": parsed["event_type"],
                "instruction_name": parsed.get("instruction_name"),
                "lp_status": parsed["lp_status"],
                "burn_amount": parsed.get("burn_amount"),
                "transfer_to": parsed.get("transfer_to"),
                "is_locker_collect_fees": False,
                "t_from_init_sec": parsed.get("t_from_init_sec"),
                "staged_classification": None,
                "is_staged_drain": False,
                "protected_lp_fraction": prot_frac,
                "noise_transfer": is_noise_transfer,
                "sender_wallet": sender_wallet,
                "recorded_at": cur_ts,
            }
        )
        if is_noise_transfer:
            self.state_db.mark_pool_sender_transfers_noisy(
                pool=tp.init.pool, sender_wallet=sender_wallet
            )

        if parsed["event_type"] == "BURN":
            tp.cumulative_lp_burned += int(parsed.get("burn_amount") or 0)

        if prot_frac is not None:
            frac_f = float(prot_frac)
            if tp.protected_lp_fraction is None or frac_f > tp.protected_lp_fraction:
                tp.protected_lp_fraction = frac_f

        # Capture any due landmarks strictly before this LP event timestamp to preserve pre-event lp_status
        ev_elapsed = (
            float(parsed["t_from_init_sec"])
            if parsed.get("t_from_init_sec") is not None
            else max(0.0, event_ts - tp.init.block_time)
        )
        if ev_elapsed > 0:
            self._capture_due_landmarks(
                tp, as_of_ts=tp.init.block_time + max(0.0, ev_elapsed - 0.001)
            )

        # Enforce monotonicity of full LP protection statuses (LP_FULLY_BURNED, LP_LOCKED):
        # OTHER / Deposit / Initialize / TRANSFER / partial lock NEVER downgrade full protection.
        tp.lp_status = resolve_monotonic_lp_status(
            tp.lp_status,
            event_type=str(parsed["event_type"]),
            incoming_status=str(parsed["lp_status"]),
            is_drain=False,
        )
        early_protection_applied = False
        if parsed.get("is_protection"):
            t_prot = parsed.get("t_from_init_sec")
            if t_prot is None:
                t_prot = round(event_ts - tp.init.block_time, 3)
            within_window = (
                t_prot is None or float(t_prot) <= self.cfg.lp_protection.max_t_protect_seconds
            )
            if within_window:
                early_protection_applied = True
                tp.lp_protection_type = parsed["protection_type"]
                if tp.t_protect_sec is None:
                    tp.t_protect_sec = float(t_prot) if t_prot is not None else None
                if not tp.lp_protected_alert_emitted:
                    tp.lp_protected_alert_emitted = True
                    self.alerts.emit(
                        "INFO_LP_PROTECTED",
                        pool=tp.init.pool,
                        target_mint=tp.init.target_mint,
                        degraded=tp.degraded,
                        holder_provisional=tp.holder_provisional,
                        details={
                            "lp_status": tp.lp_status,
                            "lp_protection_type": tp.lp_protection_type,
                            "instruction_name": parsed.get("instruction_name"),
                            "t_protect_sec": tp.t_protect_sec,
                            "signature": signature,
                            "transfer_to": parsed.get("transfer_to"),
                        },
                    )
            elif not tp.lp_protected_alert_emitted:
                # Step 3: Observational LATE_LP_PROTECTED (after max_t_protect_seconds).
                # MUST NOT emit CANDIDATE_LP_PROTECTED_MOMENTUM or modify early protection/candidate state.
                t_prot_f = float(t_prot)
                tp.late_protection_flag = True
                tp.late_protection_type = parsed["protection_type"]
                if tp.t_protect_sec_late is None:
                    tp.t_protect_sec_late = t_prot_f
                if not tp.late_lp_protected_alert_emitted:
                    tp.late_lp_protected_alert_emitted = True
                    snap = tp.momentum.snapshot()
                    creator_lp_pre = parsed.get("creator_lp_pre")
                    if creator_lp_pre is None:
                        creator_lp_pre = tp.last_creator_lp_balance
                    creator_lp_post = parsed.get("creator_lp_post")
                    self.alerts.emit(
                        "INFO_LATE_LP_PROTECTED",
                        pool=tp.init.pool,
                        target_mint=tp.init.target_mint,
                        degraded=tp.degraded,
                        holder_provisional=tp.holder_provisional,
                        details={
                            "pool": tp.init.pool,
                            "protection_type": parsed["protection_type"],
                            "t_protect_sec": t_prot_f,
                            "delta_5m": snap.delta_5m_pct,
                            "R_current/R0": snap.latest_ratio_to_r0,
                            "R_max/R0": snap.r_max_over_r0,
                            "bundle_status": tp.bundle_status,
                            "holder_status": tp.holder_status,
                            "drain_detected": tp.drain_detected,
                            "creator_lp_pre": creator_lp_pre,
                            "creator_lp_post": creator_lp_post,
                            "lp_status": tp.lp_status,
                            "instruction_name": parsed.get("instruction_name"),
                            "signature": signature,
                            "transfer_to": parsed.get("transfer_to"),
                        },
                    )

        if parsed.get("creator_lp_post") is not None:
            tp.last_creator_lp_balance = int(parsed["creator_lp_post"])

        self._capture_due_landmarks(tp, as_of_ts=max(cur_ts, event_ts))
        self._persist_pool(tp)
        if early_protection_applied:
            self._maybe_emit_candidate(tp)
        return parsed

    def on_creator_lp_ata_account_update(
        self,
        pool: str,
        raw_bytes_or_amount: bytes | int,
        *,
        owner: str = SPL_TOKEN_PROGRAM_ID,
        slot: int | None = None,
        received_at: float | None = None,
    ) -> None:
        """Handle accountSubscribe(creator_lp_ata); always verifies drops via instruction/logs replay."""
        tp = self.pools.get(pool)
        if tp is None:
            return
        if isinstance(raw_bytes_or_amount, int):
            new_bal = raw_bytes_or_amount
        else:
            v = parse_vault_account(raw_bytes_or_amount, owner, vault_address=tp.init.creator_lp_ata)
            if v.status != "OK" or v.amount is None:
                return
            new_bal = int(v.amount)

        prev_bal = tp.last_creator_lp_balance
        tp.last_creator_lp_balance = new_bal
        if prev_bal is not None and new_bal < prev_bal:
            # Never classify by balance drop alone — inspect actual instructions/logs via signature fetch
            self.replay_pool_lp_signatures(pool, received_at=received_at)

    def on_wsol_vault_account_update(
        self,
        pool: str,
        raw_bytes_or_amount: bytes | int,
        *,
        owner: str = SPL_TOKEN_PROGRAM_ID,
        slot: int | None = None,
        timestamp: float | None = None,
        source: str = "WS_ACCOUNT",
    ) -> dict[str, Any] | None:
        """Handle sub-minute accountSubscribe(wsol_vault) reserve updates and evaluate momentum."""
        tp = self.pools.get(pool)
        if tp is None:
            return None
        if isinstance(raw_bytes_or_amount, int):
            reserve_raw = raw_bytes_or_amount
        else:
            v = parse_vault_account(raw_bytes_or_amount, owner, vault_address=tp.init.wsol_vault)
            if v.status != "OK" or v.amount is None:
                return None
            reserve_raw = int(v.amount)

        ts = float(timestamp if timestamp is not None else self._now())
        sample = tp.momentum.add_sample(timestamp=ts, reserve_raw=reserve_raw, slot=slot)
        self.state_db.record_reserve_event(
            pool=tp.init.pool,
            timestamp=sample.timestamp,
            slot=sample.slot,
            reserve_raw=sample.reserve_raw,
            delta_raw=sample.delta_raw,
            ratio_to_r0=sample.ratio_to_r0,
            source=source,
        )

        # Trigger scheduled holder concentration rechecks (e.g. at 180s, 300s)
        self._run_due_holder_rechecks(tp, as_of_ts=ts)

        # Capture any due landmark snapshots (t = 3, 15, 30, 60 min)
        self._capture_due_landmarks(tp, as_of_ts=ts)

        snap = tp.momentum.snapshot(as_of=ts)
        if (
            snap.delta_5m_pct is not None
            and not tp.momentum_5m_alert_emitted
            and snap.delta_5m_pct > self.cfg.momentum.delta_5m_min_pct
        ):
            tp.momentum_5m_alert_emitted = True
            self.alerts.emit(
                "INFO_MOMENTUM_5M",
                pool=tp.init.pool,
                target_mint=tp.init.target_mint,
                degraded=tp.degraded,
                holder_provisional=tp.holder_provisional,
                details={
                    "delta_5m_pct": snap.delta_5m_pct,
                    "rolling_pct": snap.rolling_pct,
                    "r_max_over_r0": snap.r_max_over_r0,
                    "latest_reserve_raw": snap.latest_reserve_raw,
                },
            )

        self._persist_pool(tp)
        self._maybe_emit_candidate(tp)
        return {
            "delta_5m_pct": snap.delta_5m_pct,
            "rolling_pct": snap.rolling_pct,
            "latest_ratio_to_r0": snap.latest_ratio_to_r0,
        }

    def _maybe_emit_candidate(self, tp: TrackedPool) -> bool:
        """Emit CANDIDATE_LP_PROTECTED_MOMENTUM iff ALL 4 criteria pass (with confirmed holder status) and not DEGRADED/GAP_AFFECTED."""
        if tp.candidate_emitted:
            return False
        if self.degraded or tp.degraded or tp.gap_affected:
            return False
        if not tp.is_lp_protected:
            return False
        if tp.drain_detected:
            return False
        if tp.bundle_status != "CLEAN":
            return False
        # Step 2.4: require confirmed holder status (never emit candidate on unconfirmed provisional t=0 status)
        if tp.holder_status != "OK" or not tp.holder_confirmed:
            return False

        snap = tp.momentum.snapshot()
        if snap.delta_5m_pct is None or snap.delta_5m_pct <= self.cfg.momentum.delta_5m_min_pct:
            return False

        tp.candidate_emitted = True
        self._persist_pool(tp)
        self.alerts.emit(
            "CANDIDATE_LP_PROTECTED_MOMENTUM",
            pool=tp.init.pool,
            target_mint=tp.init.target_mint,
            degraded=False,
            holder_provisional=tp.holder_provisional,
            details={
                "lp_status": tp.lp_status,
                "lp_protection_type": tp.lp_protection_type,
                "t_protect_sec": tp.t_protect_sec,
                "delta_5m_pct": snap.delta_5m_pct,
                "rolling_pct": snap.rolling_pct,
                "r_max_over_r0": snap.r_max_over_r0,
                "bundle_status": tp.bundle_status,
                "holder_status": tp.holder_status,
                "holder_confirmed": tp.holder_confirmed,
                "top1_share": tp.holder_result.top1_share if tp.holder_result else None,
                "top5_share": tp.holder_result.top5_share if tp.holder_result else None,
                "top10_share": tp.holder_result.top10_share if tp.holder_result else None,
            },
        )
        return True

    def _replay_pool_lp_signatures_detailed(
        self, pool: str, *, received_at: float | None = None
    ) -> tuple[int, bool, bool]:
        """Replay lp_mint signatures via getSignaturesForAddress(until=last_lp_sig).

        Returns (processed_count, had_error, completeness_proven).
        completeness_proven is True iff RPC succeeded, last_lp_sig was known, signature page
        did not hit replay_signature_limit (so the gap to last_lp_sig was fully bridged), and no tx failed.
        """
        tp = self.pools.get(pool)
        if tp is None:
            return 0, False, True
        limit = int(self.cfg.websocket.replay_signature_limit)
        sigs, err = self.rpc.get_signatures_for_address(
            tp.init.lp_mint,
            limit=limit,
            until=tp.last_lp_sig,
        )
        if err:
            return 0, True, False

        page_saturated = len(sigs) >= limit
        # Process oldest -> newest so cumulative burns/locks apply chronologically
        ordered = list(reversed(sigs))
        processed = 0
        had_err = False
        for entry in ordered:
            if entry.get("err") is not None:
                continue
            sig = str(entry.get("signature") or "")
            if not sig or sig in tp.seen_lp_sigs:
                continue
            slot = entry.get("slot")
            res = self.on_lp_log_signature(pool, sig, slot=slot, received_at=received_at)
            if res is None:
                had_err = True
            else:
                processed += 1
        completeness_proven = (not had_err) and (not page_saturated) and (tp.last_lp_sig is not None)
        return processed, had_err, completeness_proven

    def replay_pool_lp_signatures(
        self, pool: str, *, received_at: float | None = None
    ) -> tuple[int, bool]:
        """Replay lp_mint signatures via getSignaturesForAddress(until=last_lp_sig).

        Returns (processed_count, had_error).
        """
        processed, had_err, _complete = self._replay_pool_lp_signatures_detailed(
            pool, received_at=received_at
        )
        return processed, had_err

    def handle_ws_reconnect(
        self,
        *,
        downtime_seconds: float,
        now_ts: float | None = None,
    ) -> dict[str, Any]:
        """Recover missed Burn/Lock/Withdraw events via getSignaturesForAddress replay on WS reconnect.

        Distinguishes:
        - TRANSIENT_GAP: replay completed without RPC errors across all active pools ->
          clears degraded flag for session & recovered pools, emits INFO_MONITOR_GAP_RECOVERED,
          counts replayed items as recovered_events (not missed).
          If downtime > gap_critical_seconds and replay could not prove completeness for a pool,
          marks ONLY that pool GAP_AFFECTED (not global degraded).
        - PERMANENT_DEGRADED: replay failed with RPC errors after retries ->
          sets degraded=True, increments estimated_missed_events, emits WARN_MONITOR_DEGRADED.
        """
        cur_ts = float(now_ts if now_ts is not None else self._now())
        gap_seconds = round(max(0.0, float(downtime_seconds)), 4)
        gap_end = cur_ts
        gap_start = round(cur_ts - gap_seconds, 4)

        self.reconnect_count += 1
        self.total_downtime_seconds = round(self.total_downtime_seconds + gap_seconds, 4)
        self.unobserved_gaps_count += 1

        critical_sec = float(self.cfg.websocket.gap_critical_seconds)
        watch_limit = self.effective_pool_watch_seconds

        recovered_events = 0
        replay_errors = 0
        gap_affected_pools: list[str] = []

        for pool_addr, tp in list(self.pools.items()):
            # Guarantee re-subscription for at least 120 minutes from Initialize
            if (cur_ts - tp.init.block_time) <= watch_limit:
                self._queue_pool_subscriptions(tp)

            cnt, lp_err, lp_complete = self._replay_pool_lp_signatures_detailed(
                pool_addr, received_at=cur_ts
            )
            recovered_events += cnt

            # Refresh wsol_vault & creator_lp_ata balances after reconnect
            acct_map, ctx_slot, gma_err = self.rpc.get_multiple_accounts(
                [tp.init.wsol_vault, tp.init.creator_lp_ata]
            )
            if not gma_err:
                snap = parse_initial_accounts_snapshot(
                    acct_map,
                    target_mint=tp.init.target_mint,
                    lp_mint=tp.init.lp_mint,
                    creator_lp_ata=tp.init.creator_lp_ata,
                    wsol_vault=tp.init.wsol_vault,
                    target_vault=tp.init.target_vault,
                    context_slot=ctx_slot,
                )
                if snap["wsol_vault_balance"] is not None:
                    self.on_wsol_vault_account_update(
                        pool_addr,
                        int(snap["wsol_vault_balance"]),
                        slot=ctx_slot,
                        timestamp=cur_ts,
                        source="RECONNECT_REFRESH",
                    )

            if lp_err or gma_err:
                replay_errors += 1
                self.estimated_missed_events += 1
                reason = (
                    "ws_reconnect_lp_replay_failed"
                    if lp_err
                    else f"ws_reconnect_gma_failed:{gma_err}"
                )
                if gap_seconds > critical_sec:
                    tp.gap_affected = True
                self._mark_pool_degraded(tp, reason)
            elif gap_seconds > critical_sec and not lp_complete:
                # Gap exceeded gap_critical_seconds and replay did not prove completeness:
                # mark ONLY this pool GAP_AFFECTED, NOT global degraded.
                tp.gap_affected = True
                tp.degraded = False
                tp.degraded_reason = None
                gap_affected_pools.append(pool_addr)
                self._persist_pool(tp)
            else:
                # Clean replay succeeded for this pool: clear pool degraded flag
                tp.degraded = False
                tp.degraded_reason = None
                self._persist_pool(tp)

        self.recovered_events_count += recovered_events

        if replay_errors > 0:
            gap_state = "PERMANENT_DEGRADED"
            replay_ok = False
            self.permanent_degraded_count += 1
            self.degraded = True
            self.last_gap_start = gap_start
            self.last_gap_end = gap_end
            self.last_gap_seconds = gap_seconds
            self.last_replay_ok = replay_ok
            self.last_gap_state = gap_state
            self.alerts.emit(
                "WARN_MONITOR_DEGRADED",
                pool=None,
                target_mint=None,
                degraded=True,
                details={
                    "gap_state": gap_state,
                    "gap_start": gap_start,
                    "gap_end": gap_end,
                    "gap_seconds": gap_seconds,
                    "replay_ok": replay_ok,
                    "recovered_events": recovered_events,
                    "reconnect_count": self.reconnect_count,
                    "total_downtime_seconds": self.total_downtime_seconds,
                    "unobserved_gaps_count": self.unobserved_gaps_count,
                    "estimated_missed_events": self.estimated_missed_events,
                    "replay_errors": replay_errors,
                    "gap_affected_pools": gap_affected_pools,
                    "downtime_seconds": round(gap_seconds, 3),
                },
            )
        else:
            gap_state = "TRANSIENT_GAP"
            replay_ok = len(gap_affected_pools) == 0
            self.transient_gap_count += 1
            # Clear global degraded flag on clean replay recovery
            self.degraded = False
            self.last_gap_start = gap_start
            self.last_gap_end = gap_end
            self.last_gap_seconds = gap_seconds
            self.last_replay_ok = replay_ok
            self.last_gap_state = gap_state
            self.alerts.emit(
                "INFO_MONITOR_GAP_RECOVERED",
                pool=None,
                target_mint=None,
                degraded=False,
                details={
                    "gap_state": gap_state,
                    "gap_start": gap_start,
                    "gap_end": gap_end,
                    "gap_seconds": gap_seconds,
                    "replay_ok": replay_ok,
                    "recovered_events": recovered_events,
                    "reconnect_count": self.reconnect_count,
                    "total_downtime_seconds": self.total_downtime_seconds,
                    "unobserved_gaps_count": self.unobserved_gaps_count,
                    "estimated_missed_events": self.estimated_missed_events,
                    "replay_errors": 0,
                    "gap_affected_pools": gap_affected_pools,
                    "downtime_seconds": round(gap_seconds, 3),
                },
            )

        self.state_db.record_telemetry(
            reconnect_count=self.reconnect_count,
            total_downtime_seconds=self.total_downtime_seconds,
            unobserved_gaps_count=self.unobserved_gaps_count,
            estimated_missed_events=self.estimated_missed_events,
            degraded=self.degraded,
            recorded_at=cur_ts,
            gap_start=gap_start,
            gap_end=gap_end,
            gap_seconds=gap_seconds,
            replay_ok=replay_ok,
            gap_state=gap_state,
            recovered_events=recovered_events,
            session_label=self.session_label,
        )
        return {
            "gap_state": gap_state,
            "gap_start": gap_start,
            "gap_end": gap_end,
            "gap_seconds": gap_seconds,
            "replay_ok": replay_ok,
            "recovered_events": recovered_events,
            "gap_affected_pools": gap_affected_pools,
            "reconnect_count": self.reconnect_count,
            "transient_gap_count": self.transient_gap_count,
            "permanent_degraded_count": self.permanent_degraded_count,
            "total_downtime_seconds": self.total_downtime_seconds,
            "unobserved_gaps_count": self.unobserved_gaps_count,
            "estimated_missed_events": self.estimated_missed_events,
            "replayed_lp_events": recovered_events,
            "replay_errors": replay_errors,
            "degraded": self.degraded,
        }

    def get_telemetry(self) -> dict[str, Any]:
        return {
            "session_label": self.session_label,
            "reconnect_count": self.reconnect_count,
            "transient_gap_count": self.transient_gap_count,
            "permanent_degraded_count": self.permanent_degraded_count,
            "total_downtime_seconds": self.total_downtime_seconds,
            "unobserved_gaps_count": self.unobserved_gaps_count,
            "estimated_missed_events": self.estimated_missed_events,
            "recovered_events_count": self.recovered_events_count,
            "gap_start": self.last_gap_start,
            "gap_end": self.last_gap_end,
            "gap_seconds": self.last_gap_seconds,
            "replay_ok": self.last_replay_ok,
            "gap_state": self.last_gap_state,
            "degraded": self.degraded,
            "tracked_pools_count": len(self.pools),
            "locker_collect_fees_excluded_count": self.locker_collect_fees_excluded_count,
            "rpc_requests": self.rpc.request_count,
            "rpc_retries": self.rpc.retry_count,
            "rpc_errors": self.rpc.error_count,
        }

    async def run_websocket_loop(
        self,
        ws_url: str,
        *,
        max_seconds: float | None = None,
        ws_connect_fn: Any = None,
    ) -> dict[str, Any]:
        """Run the async WebSocket intake + dynamic pool subscription loop with reconnect replay."""
        import websockets

        start_mono = time.monotonic()
        ssl_ctx = ssl.create_default_context(cafile=certifi.where())
        connect_fn = ws_connect_fn or (
            lambda url: websockets.connect(url, ssl=ssl_ctx, ping_interval=20, ping_timeout=20)
        )
        safe_ws_url = sanitize_url(ws_url)
        attempt = 0
        was_connected = False
        disconnect_started: float | None = None

        while not self._stop_requested:
            if max_seconds is not None and (time.monotonic() - start_mono) >= max_seconds:
                break
            try:
                async with connect_fn(ws_url) as ws:
                    if was_connected and disconnect_started is not None:
                        downtime = max(0.0, time.monotonic() - disconnect_started)
                        self.handle_ws_reconnect(downtime_seconds=downtime)
                        disconnect_started = None
                    was_connected = True
                    attempt = 0

                    next_req_id = 1
                    pending_req_meta: dict[int, tuple[str, str, str]] = {}
                    sub_id_to_meta: dict[int, tuple[str, str, str]] = {}

                    # Subscribe to Raydium CPMM Fee Account for Initialize discovery
                    fee_req = {
                        "jsonrpc": "2.0",
                        "id": next_req_id,
                        "method": "logsSubscribe",
                        "params": [
                            {"mentions": [self.cfg.websocket.raydium_fee_account]},
                            {"commitment": self.cfg.rpc.commitment},
                        ],
                    }
                    pending_req_meta[next_req_id] = ("discovery", self.cfg.websocket.raydium_fee_account, "")
                    next_req_id += 1
                    await ws.send(json.dumps(fee_req))

                    async def _flush_pending_subs() -> None:
                        nonlocal next_req_id
                        while self.pending_ws_subscriptions:
                            sub_type, addr, pool_addr = self.pending_ws_subscriptions.pop(0)
                            if sub_type == "logsSubscribe":
                                payload = {
                                    "jsonrpc": "2.0",
                                    "id": next_req_id,
                                    "method": "logsSubscribe",
                                    "params": [
                                        {"mentions": [addr]},
                                        {"commitment": self.cfg.rpc.commitment},
                                    ],
                                }
                            else:
                                payload = {
                                    "jsonrpc": "2.0",
                                    "id": next_req_id,
                                    "method": "accountSubscribe",
                                    "params": [
                                        addr,
                                        {"encoding": "base64", "commitment": self.cfg.rpc.commitment},
                                    ],
                                }
                            pending_req_meta[next_req_id] = (sub_type, addr, pool_addr)
                            next_req_id += 1
                            await ws.send(json.dumps(payload))

                    await _flush_pending_subs()

                    while not self._stop_requested:
                        if max_seconds is not None and (time.monotonic() - start_mono) >= max_seconds:
                            return self.get_telemetry()
                        try:
                            raw_msg = await asyncio.wait_for(ws.recv(), timeout=1.0)
                        except asyncio.TimeoutError:
                            self.tick()
                            await _flush_pending_subs()
                            continue

                        msg = json.loads(raw_msg) if isinstance(raw_msg, str) else raw_msg
                        if not isinstance(msg, dict):
                            continue

                        # Handle subscription ACK
                        if "id" in msg and "result" in msg and isinstance(msg["result"], int):
                            req_id = int(msg["id"])
                            meta = pending_req_meta.pop(req_id, None)
                            if meta is not None:
                                sub_id_to_meta[int(msg["result"])] = meta
                            continue

                        method = msg.get("method")
                        params = msg.get("params") or {}
                        sub_id = params.get("subscription")
                        res_obj = params.get("result") or {}
                        val = res_obj.get("value") or {}
                        ctx = res_obj.get("context") or {}
                        slot = ctx.get("slot")

                        meta = sub_id_to_meta.get(int(sub_id)) if sub_id is not None else None
                        if method == "logsNotification":
                            if val.get("err") is not None:
                                continue
                            sig = str(val.get("signature") or "")
                            logs = [str(l) for l in (val.get("logs") or [])]
                            if meta and meta[0] == "discovery":
                                if any("Instruction: Initialize" in l for l in logs):
                                    self.on_initialize_signature(sig)
                                    await _flush_pending_subs()
                            elif meta and meta[0] == "logsSubscribe":
                                pool_addr = meta[2]
                                self.on_lp_log_signature(pool_addr, sig, slot=slot)
                        elif method == "accountNotification" and meta and meta[0] == "accountSubscribe":
                            addr = meta[1]
                            pool_addr = meta[2]
                            owner = str(val.get("owner") or SPL_TOKEN_PROGRAM_ID)
                            data_field = val.get("data")
                            raw_b: bytes | None = None
                            if isinstance(data_field, list) and data_field:
                                raw_b = base64.b64decode(data_field[0])
                            elif isinstance(data_field, str) and data_field:
                                raw_b = base64.b64decode(data_field)
                            if raw_b is not None:
                                if addr == self.pools[pool_addr].init.wsol_vault:
                                    self.on_wsol_vault_account_update(
                                        pool_addr, raw_b, owner=owner, slot=slot
                                    )
                                elif addr == self.pools[pool_addr].init.creator_lp_ata:
                                    self.on_creator_lp_ata_account_update(
                                        pool_addr, raw_b, owner=owner, slot=slot
                                    )

                        await _flush_pending_subs()
            except StopAsyncIteration:
                break
            except Exception as exc:
                if disconnect_started is None:
                    disconnect_started = time.monotonic()
                delay = min(
                    self.cfg.websocket.reconnect_backoff_base_seconds * (2**attempt),
                    self.cfg.websocket.reconnect_backoff_max_seconds,
                )
                attempt += 1
                if self.cfg.alerts.console_enabled:
                    self.alerts._console_fn(
                        f"[PHASE2 WS RECONNECT] url={safe_ws_url} err={sanitize_text(type(exc).__name__)} "
                        f"attempt={attempt} backoff={delay:.1f}s"
                    )
                if max_seconds is not None and (time.monotonic() - start_mono) + delay >= max_seconds:
                    break
                await asyncio.sleep(delay)

        return self.get_telemetry()
