"""Real-time momentum tracker, slot-0 bundle filter, and holder concentration filter for Phase 2."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from .config import HolderConcentrationConfig, MomentumConfig, Slot0BundleConfig
from .parsers import _extract_account_keys


@dataclass(frozen=True)
class ReserveSample:
    timestamp: float
    slot: int | None
    reserve_raw: int
    delta_raw: int
    ratio_to_r0: float


@dataclass(frozen=True)
class MomentumSnapshot:
    latest_timestamp: float
    latest_reserve_raw: int
    latest_ratio_to_r0: float
    latest_delta_pct: float
    delta_5m_pct: float | None
    rolling_pct: dict[int, float | None]
    r_max_over_r0: float
    drawdown_from_peak_pct: float
    samples_count: int


class ReserveMomentumTracker:
    """Sub-minute wSOL vault reserve tracker (driven directly by accountSubscribe(wsol_vault)).

    Never waits for 60s snapshots; computes delta_5m and rolling 60/120/180s growth continuously.
    """

    def __init__(self, r0_raw: int, t0_timestamp: float, cfg: MomentumConfig | None = None):
        if r0_raw <= 0:
            raise ValueError("r0_raw must be positive")
        self.r0_raw = int(r0_raw)
        self.t0_timestamp = float(t0_timestamp)
        self.cfg = cfg or MomentumConfig()
        self.samples: list[ReserveSample] = [
            ReserveSample(
                timestamp=self.t0_timestamp,
                slot=None,
                reserve_raw=self.r0_raw,
                delta_raw=0,
                ratio_to_r0=1.0,
            )
        ]

    def add_sample(self, *, timestamp: float, reserve_raw: int, slot: int | None = None) -> ReserveSample:
        ts = float(timestamp)
        val = max(0, int(reserve_raw))
        prev = self.samples[-1].reserve_raw
        delta = val - prev
        ratio = val / float(self.r0_raw)
        sample = ReserveSample(
            timestamp=ts,
            slot=slot,
            reserve_raw=val,
            delta_raw=delta,
            ratio_to_r0=ratio,
        )
        self.samples.append(sample)
        # Keep chronological order if an out-of-order replay sample arrives
        if len(self.samples) >= 2 and self.samples[-2].timestamp > ts:
            self.samples.sort(key=lambda s: s.timestamp)
        return sample

    def _value_at_or_before(self, target_ts: float) -> ReserveSample | None:
        """Return latest sample with timestamp <= target_ts (no forward lookahead, no interpolation)."""
        cand: ReserveSample | None = None
        for s in self.samples:
            if s.timestamp <= target_ts:
                cand = s
            else:
                break
        return cand

    def compute_delta_5m_pct(self) -> float | None:
        """Compute delta_5m = (R(5m) - R0) / R0 * 100 from nearest valid observation to t0 + window_5m_seconds."""
        target_ts = self.t0_timestamp + self.cfg.window_5m_seconds
        tol = self.cfg.window_5m_tolerance_seconds
        best: tuple[float, ReserveSample] | None = None
        for s in self.samples:
            err = abs(s.timestamp - target_ts)
            if err <= tol:
                if best is None or err < best[0]:
                    best = (err, s)
        if best is None:
            # If latest observation is already past target_ts, use the last observation at or before target_ts
            # (step-held vault state from accountSubscribe where balance did not change between updates).
            if self.samples[-1].timestamp >= target_ts:
                prev = self._value_at_or_before(target_ts)
                if prev is not None:
                    return round((prev.reserve_raw - self.r0_raw) / float(self.r0_raw) * 100.0, 4)
            return None
        r5 = best[1].reserve_raw
        return round((r5 - self.r0_raw) / float(self.r0_raw) * 100.0, 4)

    def compute_rolling_pct(self, window_seconds: int, as_of: float | None = None) -> float | None:
        """Compute rolling growth percentage over the last `window_seconds`."""
        now_ts = float(as_of) if as_of is not None else self.samples[-1].timestamp
        if now_ts - self.t0_timestamp < float(window_seconds):
            return None
        cur = self._value_at_or_before(now_ts)
        past = self._value_at_or_before(now_ts - float(window_seconds))
        if cur is None or past is None or past.reserve_raw <= 0:
            return None
        return round((cur.reserve_raw - past.reserve_raw) / float(past.reserve_raw) * 100.0, 4)

    def snapshot(self, as_of: float | None = None) -> MomentumSnapshot:
        latest = self.samples[-1]
        r_max_raw = max(s.reserve_raw for s in self.samples)
        r_max_over_r0 = round(r_max_raw / float(self.r0_raw), 6)
        dd_pct = (
            round((latest.reserve_raw - r_max_raw) / float(r_max_raw) * 100.0, 4)
            if r_max_raw > 0
            else 0.0
        )
        rolling = {
            int(w): self.compute_rolling_pct(int(w), as_of=as_of)
            for w in self.cfg.rolling_windows_seconds
        }
        return MomentumSnapshot(
            latest_timestamp=latest.timestamp,
            latest_reserve_raw=latest.reserve_raw,
            latest_ratio_to_r0=round(latest.ratio_to_r0, 6),
            latest_delta_pct=round((latest.ratio_to_r0 - 1.0) * 100.0, 4),
            delta_5m_pct=self.compute_delta_5m_pct(),
            rolling_pct=rolling,
            r_max_over_r0=r_max_over_r0,
            drawdown_from_peak_pct=dd_pct,
            samples_count=len(self.samples),
        )


@dataclass(frozen=True)
class BundleCheckResult:
    warn_bundle_buy: bool
    reasons: tuple[str, ...]
    slot_0: int
    slot_window_end: int
    slot0_buy_tx_count: int
    slot0_unique_buyers: int
    slot0_wsol_inflow_raw: int
    slot0_wsol_inflow_ratio: float
    slot0_target_absorbed_raw: int
    slot0_target_absorbed_share: float
    jito_tip_tx_count: int
    jito_tip_accounts_seen: tuple[str, ...]
    degraded: bool = False


def evaluate_slot0_bundle(
    *,
    slot_0: int,
    init_sig: str,
    wsol_vault: str,
    target_vault: str,
    initial_wsol_raw: int,
    initial_target_raw: int,
    txs: list[dict[str, Any]],
    cfg: Slot0BundleConfig | None = None,
    degraded: bool = False,
) -> BundleCheckResult:
    """Detect slot-0 / adjacent-slot bundle-buy patterns and Jito tip transfers.

    Uses strictly configured `cfg.jito_tip_accounts` (never invents addresses).
    """
    c = cfg or Slot0BundleConfig()
    slot_end = int(slot_0) + max(0, int(c.slot_window))
    jito_tips = set(c.jito_tip_accounts)

    buy_tx_count = 0
    buyers: set[str] = set()
    wsol_inflow = 0
    target_outflow = 0
    jito_tip_tx_count = 0
    jito_seen: set[str] = set()

    for tx_data in txs or []:
        if not isinstance(tx_data, dict):
            continue
        res = tx_data.get("result") if "result" in tx_data else tx_data
        if not isinstance(res, dict):
            continue
        meta = res.get("meta") or {}
        if meta.get("err") is not None:
            continue

        tx_slot = res.get("slot")
        if tx_slot is not None and (int(tx_slot) < int(slot_0) or int(tx_slot) > slot_end):
            continue

        tx = res.get("transaction") or {}
        sigs = tx.get("signatures") or []
        sig = str(sigs[0]) if sigs else ""
        if sig and init_sig and sig == init_sig:
            continue

        account_keys = _extract_account_keys(res)
        signer = account_keys[0] if account_keys else ""

        # Compute vault deltas in this tx
        pre_map: dict[int, int] = {}
        for tb in meta.get("preTokenBalances") or []:
            idx = tb.get("accountIndex")
            amt = int((tb.get("uiTokenAmount") or {}).get("amount") or 0)
            if idx is not None:
                pre_map[int(idx)] = amt

        post_map: dict[int, int] = {}
        for tb in meta.get("postTokenBalances") or []:
            idx = tb.get("accountIndex")
            amt = int((tb.get("uiTokenAmount") or {}).get("amount") or 0)
            if idx is not None:
                post_map[int(idx)] = amt

        wsol_delta = 0
        target_delta = 0
        for idx, addr in enumerate(account_keys):
            if addr == wsol_vault:
                wsol_delta = post_map.get(idx, 0) - pre_map.get(idx, 0)
            elif addr == target_vault:
                target_delta = post_map.get(idx, 0) - pre_map.get(idx, 0)

        # A buy into the CPMM pool adds wSOL to wsol_vault (>0) and removes target from target_vault (<0)
        is_buy = (wsol_delta > 0) and (target_delta < 0)
        if is_buy:
            buy_tx_count += 1
            if signer:
                buyers.add(signer)
            wsol_inflow += wsol_delta
            target_outflow += -target_delta

        # Check for Jito tip account SOL transfer (postBalance > preBalance on any configured Jito tip account)
        if jito_tips:
            pre_sol = meta.get("preBalances") or []
            post_sol = meta.get("postBalances") or []
            tx_tipped = False
            for idx, addr in enumerate(account_keys):
                if addr in jito_tips:
                    bal_pre = int(pre_sol[idx]) if idx < len(pre_sol) else 0
                    bal_post = int(post_sol[idx]) if idx < len(post_sol) else 0
                    if bal_post > bal_pre or (not pre_sol and not post_sol):
                        tx_tipped = True
                        jito_seen.add(addr)
            if tx_tipped and is_buy:
                jito_tip_tx_count += 1

    inflow_ratio = round(wsol_inflow / float(initial_wsol_raw), 6) if initial_wsol_raw > 0 else 0.0
    absorbed_share = (
        round(target_outflow / float(initial_target_raw), 6) if initial_target_raw > 0 else 0.0
    )

    reasons: list[str] = []
    if c.enabled:
        if buy_tx_count > c.max_slot0_buy_txs:
            reasons.append(f"slot0_buy_tx_count={buy_tx_count}>{c.max_slot0_buy_txs}")
        if inflow_ratio > c.max_slot0_wsol_inflow_ratio:
            reasons.append(
                f"slot0_wsol_inflow_ratio={inflow_ratio:.4f}>{c.max_slot0_wsol_inflow_ratio:.4f}"
            )
        if absorbed_share > c.max_slot0_target_absorbed_share:
            reasons.append(
                f"slot0_target_absorbed_share={absorbed_share:.4f}>{c.max_slot0_target_absorbed_share:.4f}"
            )
        if c.warn_on_jito_tip_with_buy and jito_tip_tx_count > 0:
            reasons.append(f"jito_tip_buys={jito_tip_tx_count}")

    return BundleCheckResult(
        warn_bundle_buy=bool(reasons),
        reasons=tuple(reasons),
        slot_0=int(slot_0),
        slot_window_end=slot_end,
        slot0_buy_tx_count=buy_tx_count,
        slot0_unique_buyers=len(buyers),
        slot0_wsol_inflow_raw=wsol_inflow,
        slot0_wsol_inflow_ratio=inflow_ratio,
        slot0_target_absorbed_raw=target_outflow,
        slot0_target_absorbed_share=absorbed_share,
        jito_tip_tx_count=jito_tip_tx_count,
        jito_tip_accounts_seen=tuple(sorted(jito_seen)),
        degraded=degraded,
    )


@dataclass(frozen=True)
class HolderConcentrationResult:
    warn_holder_concentration: bool
    reasons: tuple[str, ...]
    mint_supply_raw: int
    vault_amount_raw: int
    vault_share: float
    non_vault_accounts_count: int
    top1_share: float
    top5_share: float
    top10_share: float
    top_accounts: tuple[dict[str, Any], ...]
    degraded: bool = False


def evaluate_holder_concentration(
    *,
    largest_accounts_result: dict[str, Any] | None,
    target_vault: str,
    mint_supply_raw: int | None,
    cfg: HolderConcentrationConfig | None = None,
    excluded_addresses: set[str] | tuple[str, ...] | None = None,
) -> HolderConcentrationResult:
    """Compute top1_share, top5_share, top10_share AFTER subtracting target_vault from largest accounts."""
    c = cfg or HolderConcentrationConfig()
    if not largest_accounts_result or not isinstance(largest_accounts_result, dict):
        return HolderConcentrationResult(
            warn_holder_concentration=False,
            reasons=("holder_data_unavailable",),
            mint_supply_raw=int(mint_supply_raw or 0),
            vault_amount_raw=0,
            vault_share=0.0,
            non_vault_accounts_count=0,
            top1_share=0.0,
            top5_share=0.0,
            top10_share=0.0,
            top_accounts=(),
            degraded=True,
        )

    entries = largest_accounts_result.get("value") or []
    excluded = {str(target_vault).strip()}
    if excluded_addresses:
        excluded.update(str(a).strip() for a in excluded_addresses if a)

    vault_amount = 0
    non_vault: list[tuple[str, int]] = []
    total_seen = 0

    for item in entries:
        if not isinstance(item, dict):
            continue
        addr = str(item.get("address") or "").strip()
        amt_str = item.get("amount")
        if not addr or amt_str is None:
            continue
        try:
            amt = int(amt_str)
        except ValueError:
            continue
        if amt < 0:
            continue
        total_seen += amt
        if addr == str(target_vault).strip():
            vault_amount += amt
            continue
        if addr in excluded:
            continue
        non_vault.append((addr, amt))

    non_vault.sort(key=lambda x: x[1], reverse=True)
    supply = int(mint_supply_raw) if (mint_supply_raw is not None and int(mint_supply_raw) > 0) else total_seen
    if supply <= 0:
        return HolderConcentrationResult(
            warn_holder_concentration=False,
            reasons=("mint_supply_unavailable",),
            mint_supply_raw=0,
            vault_amount_raw=vault_amount,
            vault_share=0.0,
            non_vault_accounts_count=len(non_vault),
            top1_share=0.0,
            top5_share=0.0,
            top10_share=0.0,
            top_accounts=(),
            degraded=True,
        )

    top1_amt = non_vault[0][1] if len(non_vault) >= 1 else 0
    top5_amt = sum(a for _, a in non_vault[:5])
    top10_amt = sum(a for _, a in non_vault[:10])

    top1_share = round(top1_amt / float(supply), 6)
    top5_share = round(top5_amt / float(supply), 6)
    top10_share = round(top10_amt / float(supply), 6)
    vault_share = round(vault_amount / float(supply), 6)

    reasons: list[str] = []
    if c.enabled:
        if top1_share > c.top1_max_share:
            reasons.append(f"top1_share={top1_share:.4f}>{c.top1_max_share:.4f}")
        if top5_share > c.top5_max_share:
            reasons.append(f"top5_share={top5_share:.4f}>{c.top5_max_share:.4f}")
        if top10_share > c.top10_max_share:
            reasons.append(f"top10_share={top10_share:.4f}>{c.top10_max_share:.4f}")

    top_summary = tuple(
        {"address": addr, "amount_raw": amt, "share": round(amt / float(supply), 6)}
        for addr, amt in non_vault[:10]
    )

    return HolderConcentrationResult(
        warn_holder_concentration=bool(reasons),
        reasons=tuple(reasons),
        mint_supply_raw=supply,
        vault_amount_raw=vault_amount,
        vault_share=vault_share,
        non_vault_accounts_count=len(non_vault),
        top1_share=top1_share,
        top5_share=top5_share,
        top10_share=top10_share,
        top_accounts=top_summary,
        degraded=False,
    )
