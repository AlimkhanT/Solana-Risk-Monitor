"""Configuration loader and strict safety validation for Phase 2 monitor."""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml

FORBIDDEN_DB_NAMES = frozenset({
    "monitor.sqlite3",
    "monitor_cohort6_final_backup.sqlite3",
})


@dataclass(frozen=True)
class RpcConfig:
    timeout_seconds: float = 15.0
    requests_per_second: float = 8.0
    max_retries: int = 3
    backoff_base_seconds: float = 0.75
    backoff_max_seconds: float = 8.0
    commitment: str = "confirmed"


@dataclass(frozen=True)
class WebSocketConfig:
    raydium_cpmm_program_id: str = "CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C"
    raydium_fee_account: str = "DNXgeM9EiiaAbaWvwjHj9fQQLAX5ZsfHyvmYUNRAdNC8"
    reconnect_backoff_base_seconds: float = 2.0
    reconnect_backoff_max_seconds: float = 30.0
    max_pool_watch_seconds: float = 3600.0
    degraded_gap_threshold_seconds: float = 30.0
    gap_critical_seconds: float = 30.0
    sleep_gap_min_seconds: float = 60.0
    replay_signature_limit: int = 50
    max_vault_slot_lag: int = 2


@dataclass(frozen=True)
class LpProtectionConfig:
    max_t_protect_seconds: float = 900.0
    min_burn_share: float = 0.99
    min_lock_share: float = 0.90
    incinerator_addresses: tuple[str, ...] = (
        "1nc1nerator11111111111111111111111111111111",
        "11111111111111111111111111111111",
    )
    verified_locker_programs: tuple[str, ...] = (
        "LockrWmn6K5twhz3y9w1dQERbmgSaRkfnTeTKbpofwE",
        "strmRqUCoQUgGUan5YhzUZa6KqdzwX5L6FpUxfmKg5m",
    )
    verified_locker_authorities: tuple[str, ...] = (
        "3f7GcQFG397GAaEnv51zR6tsTVihYRydnydDD1cXekxH",
    )
    exclude_locker_collect_cp_fees: bool = True
    transfer_noise_min_count: int = 5


@dataclass(frozen=True)
class Slot0BundleConfig:
    enabled: bool = True
    slot_window: int = 1
    signature_fetch_limit: int = 25
    use_get_block_fallback: bool = True
    max_slot0_buy_txs: int = 2
    max_slot0_wsol_inflow_ratio: float = 0.50
    max_slot0_target_absorbed_share: float = 0.25
    warn_on_jito_tip_with_buy: bool = True
    jito_tip_accounts: tuple[str, ...] = ()


@dataclass(frozen=True)
class HolderConcentrationConfig:
    enabled: bool = True
    top1_max_share: float = 0.15
    top5_max_share: float = 0.35
    top10_max_share: float = 0.50
    recheck_at_seconds: tuple[int, ...] = (180, 300)


@dataclass(frozen=True)
class MomentumConfig:
    window_5m_seconds: float = 300.0
    window_5m_tolerance_seconds: float = 45.0
    delta_5m_min_pct: float = 20.0
    rolling_windows_seconds: tuple[int, ...] = (60, 120, 180)
    rolling_info_min_pct: float = 10.0


@dataclass(frozen=True)
class AlertsConfig:
    console_enabled: bool = True
    telegram_enabled: bool = True
    telegram_timeout_seconds: float = 10.0
    telegram_bot_token_env: str = "TELEGRAM_BOT_TOKEN"
    telegram_chat_id_env: str = "TELEGRAM_CHAT_ID"


@dataclass(frozen=True)
class Phase2Config:
    read_only: bool = True
    advisory_only: bool = True
    allow_trade_execution: bool = False
    state_db_path: Path = Path("data/phase2_state.sqlite3")
    alerts_jsonl_path: Path = Path("data/phase2_alerts.jsonl")
    rpc: RpcConfig = field(default_factory=RpcConfig)
    websocket: WebSocketConfig = field(default_factory=WebSocketConfig)
    lp_protection: LpProtectionConfig = field(default_factory=LpProtectionConfig)
    slot0_bundle: Slot0BundleConfig = field(default_factory=Slot0BundleConfig)
    holder_concentration: HolderConcentrationConfig = field(
        default_factory=HolderConcentrationConfig
    )
    momentum: MomentumConfig = field(default_factory=MomentumConfig)
    alerts: AlertsConfig = field(default_factory=AlertsConfig)

    def validate(self) -> None:
        """Enforce strict read-only and database isolation invariants."""
        if not self.read_only or not self.advisory_only or self.allow_trade_execution:
            raise ValueError(
                "Phase 2 monitor is strictly read-only / alert-only; trade execution is forbidden."
            )
        db_name = self.state_db_path.name.lower()
        if db_name in FORBIDDEN_DB_NAMES or db_name.startswith("monitor_backup_"):
            raise ValueError(
                f"Phase 2 monitor MUST NOT use scientific database {self.state_db_path!s}; "
                "configure a dedicated state_db_path such as data/phase2_state.sqlite3."
            )
        if self.rpc.requests_per_second <= 0:
            raise ValueError("rpc.requests_per_second must be > 0")
        if self.rpc.timeout_seconds <= 0:
            raise ValueError("rpc.timeout_seconds must be > 0")
        if not (0.0 < self.holder_concentration.top1_max_share <= 1.0):
            raise ValueError("holder_concentration.top1_max_share must be in (0, 1]")
        if not (0.0 < self.holder_concentration.top5_max_share <= 1.0):
            raise ValueError("holder_concentration.top5_max_share must be in (0, 1]")
        if not (0.0 < self.holder_concentration.top10_max_share <= 1.0):
            raise ValueError("holder_concentration.top10_max_share must be in (0, 1]")


def _as_tuple_str(val: Any, default: tuple[str, ...]) -> tuple[str, ...]:
    if val is None:
        return default
    return tuple(str(x).strip() for x in val if str(x).strip())


def _as_tuple_int(val: Any, default: tuple[int, ...]) -> tuple[int, ...]:
    if val is None:
        return default
    return tuple(int(x) for x in val)


def load_phase2_config(path: str | Path) -> Phase2Config:
    """Load Phase 2 monitor configuration from YAML file and validate safety invariants."""
    cfg_path = Path(path)
    raw = yaml.safe_load(cfg_path.read_text(encoding="utf-8")) or {}
    if not isinstance(raw, dict):
        raise ValueError(f"Expected YAML mapping in {cfg_path}")

    mode = raw.get("mode") or {}
    paths = raw.get("paths") or {}
    rpc_raw = raw.get("rpc") or {}
    ws_raw = raw.get("websocket") or {}
    lp_raw = raw.get("lp_protection") or {}
    bundle_raw = raw.get("slot0_bundle_filter") or {}
    holder_raw = raw.get("holder_concentration") or {}
    mom_raw = raw.get("momentum") or {}
    alerts_raw = raw.get("alerts") or {}

    default_lp = LpProtectionConfig()
    default_holder = HolderConcentrationConfig()
    default_mom = MomentumConfig()

    cfg = Phase2Config(
        read_only=bool(mode.get("read_only", True)),
        advisory_only=bool(mode.get("advisory_only", True)),
        allow_trade_execution=bool(mode.get("allow_trade_execution", False)),
        state_db_path=Path(paths.get("state_db_path", "data/phase2_state.sqlite3")),
        alerts_jsonl_path=Path(paths.get("alerts_jsonl_path", "data/phase2_alerts.jsonl")),
        rpc=RpcConfig(
            timeout_seconds=float(rpc_raw.get("timeout_seconds", 15.0)),
            requests_per_second=float(rpc_raw.get("requests_per_second", 8.0)),
            max_retries=int(rpc_raw.get("max_retries", 3)),
            backoff_base_seconds=float(rpc_raw.get("backoff_base_seconds", 0.75)),
            backoff_max_seconds=float(rpc_raw.get("backoff_max_seconds", 8.0)),
            commitment=str(rpc_raw.get("commitment", "confirmed")),
        ),
        websocket=WebSocketConfig(
            raydium_cpmm_program_id=str(
                ws_raw.get("raydium_cpmm_program_id", WebSocketConfig.raydium_cpmm_program_id)
            ),
            raydium_fee_account=str(
                ws_raw.get("raydium_fee_account", WebSocketConfig.raydium_fee_account)
            ),
            reconnect_backoff_base_seconds=float(
                ws_raw.get("reconnect_backoff_base_seconds", 2.0)
            ),
            reconnect_backoff_max_seconds=float(
                ws_raw.get("reconnect_backoff_max_seconds", 30.0)
            ),
            max_pool_watch_seconds=float(ws_raw.get("max_pool_watch_seconds", 3600.0)),
            degraded_gap_threshold_seconds=float(
                ws_raw.get("degraded_gap_threshold_seconds", 30.0)
            ),
            gap_critical_seconds=float(
                ws_raw.get(
                    "gap_critical_seconds",
                    ws_raw.get("degraded_gap_threshold_seconds", 30.0),
                )
            ),
            sleep_gap_min_seconds=float(ws_raw.get("sleep_gap_min_seconds", 60.0)),
            replay_signature_limit=int(ws_raw.get("replay_signature_limit", 50)),
            max_vault_slot_lag=int(ws_raw.get("max_vault_slot_lag", 2)),
        ),
        lp_protection=LpProtectionConfig(
            max_t_protect_seconds=float(lp_raw.get("max_t_protect_seconds", 900.0)),
            min_burn_share=float(lp_raw.get("min_burn_share", 0.99)),
            min_lock_share=float(lp_raw.get("min_lock_share", 0.90)),
            incinerator_addresses=_as_tuple_str(
                lp_raw.get("incinerator_addresses"), default_lp.incinerator_addresses
            ),
            verified_locker_programs=_as_tuple_str(
                lp_raw.get("verified_locker_programs"), default_lp.verified_locker_programs
            ),
            verified_locker_authorities=_as_tuple_str(
                lp_raw.get("verified_locker_authorities"), default_lp.verified_locker_authorities
            ),
            exclude_locker_collect_cp_fees=bool(
                lp_raw.get("exclude_locker_collect_cp_fees", True)
            ),
            transfer_noise_min_count=int(lp_raw.get("transfer_noise_min_count", 5)),
        ),
        slot0_bundle=Slot0BundleConfig(
            enabled=bool(bundle_raw.get("enabled", True)),
            slot_window=int(bundle_raw.get("slot_window", 1)),
            signature_fetch_limit=int(bundle_raw.get("signature_fetch_limit", 25)),
            use_get_block_fallback=bool(bundle_raw.get("use_get_block_fallback", True)),
            max_slot0_buy_txs=int(bundle_raw.get("max_slot0_buy_txs", 2)),
            max_slot0_wsol_inflow_ratio=float(
                bundle_raw.get("max_slot0_wsol_inflow_ratio", 0.50)
            ),
            max_slot0_target_absorbed_share=float(
                bundle_raw.get("max_slot0_target_absorbed_share", 0.25)
            ),
            warn_on_jito_tip_with_buy=bool(
                bundle_raw.get("warn_on_jito_tip_with_buy", True)
            ),
            jito_tip_accounts=_as_tuple_str(bundle_raw.get("jito_tip_accounts"), ()),
        ),
        holder_concentration=HolderConcentrationConfig(
            enabled=bool(holder_raw.get("enabled", True)),
            top1_max_share=float(holder_raw.get("top1_max_share", 0.15)),
            top5_max_share=float(holder_raw.get("top5_max_share", 0.35)),
            top10_max_share=float(holder_raw.get("top10_max_share", 0.50)),
            recheck_at_seconds=_as_tuple_int(
                holder_raw.get("recheck_at_seconds"), default_holder.recheck_at_seconds
            ),
        ),
        momentum=MomentumConfig(
            window_5m_seconds=float(mom_raw.get("window_5m_seconds", 300.0)),
            window_5m_tolerance_seconds=float(
                mom_raw.get("window_5m_tolerance_seconds", 45.0)
            ),
            delta_5m_min_pct=float(mom_raw.get("delta_5m_min_pct", 20.0)),
            rolling_windows_seconds=_as_tuple_int(
                mom_raw.get("rolling_windows_seconds"), default_mom.rolling_windows_seconds
            ),
            rolling_info_min_pct=float(mom_raw.get("rolling_info_min_pct", 10.0)),
        ),
        alerts=AlertsConfig(
            console_enabled=bool(alerts_raw.get("console_enabled", True)),
            telegram_enabled=bool(alerts_raw.get("telegram_enabled", True)),
            telegram_timeout_seconds=float(alerts_raw.get("telegram_timeout_seconds", 10.0)),
            telegram_bot_token_env=str(
                alerts_raw.get("telegram_bot_token_env", "TELEGRAM_BOT_TOKEN")
            ),
            telegram_chat_id_env=str(
                alerts_raw.get("telegram_chat_id_env", "TELEGRAM_CHAT_ID")
            ),
        ),
    )
    cfg.validate()
    return cfg
