from dataclasses import dataclass
from datetime import datetime, timezone
import json
from pathlib import Path
import signal
import time

from . import db, discovery, labels, sampling, scheduler
from .clients.jupiter import JupiterClient
from .clients.solana_rpc import MAX_MULTIPLE_ACCOUNTS, RpcBatchChunk
from .mint import b58encode
from .models import Quote, QuoteStatus
from .cpmm_math import (
    RoundTripMetrics,
    calculate_k,
    calculate_price_impact_bps,
    calculate_quote_divergence_bps,
    calculate_round_trip_and_price_impact,
    compute_effective_reserves,
    cpmm_swap_base_input,
    get_amm_config,
)
from .pool import (
    POOL_STATE_LEN,
    PoolStateInfo,
    RAYDIUM_CPMM_PROGRAM_ID,
    WSOL_MINT,
    parse_pool_state,
    parse_vault_account,
)
from .simulator import run_promotion_simulations, run_sell_simulation_with_fallback
from .storage import save_raw


@dataclass(frozen=True)
class RpcAccountLookup:
    account: dict | None
    context_slot: int | None
    error: str | None
    batch_raw_ref: str | None
    vault_rpc_request_started_at: float | None = None
    vault_rpc_received_at: float | None = None


def ingest_saved_check(c, raw_dir, check_id, at, reserve, status, payload):
    """Offline ingestion. The raw record is written first; if the snapshot is rejected the raw record stays."""
    ref = save_raw(raw_dir, "observation", payload, at)
    return db.record_snapshot(c, check_id, at, reserve, status, ref)


def get_provider_daily_limit(cfg: dict, provider: str) -> int:
    limits = cfg.get("scope", {}).get("limits", {})
    if provider == "helius_rpc":
        return int(limits.get("helius_daily_request_limit", limits.get("helius_daily_credit_target", 25000)))
    if provider == "jupiter":
        rpm = int(limits.get("jupiter_requests_per_minute", 30))
        return int(limits.get("jupiter_daily_request_limit", rpm * 60 * 24))
    return int(limits.get(f"{provider}_daily_request_limit", 25000))


def check_daily_limit(conn, day_str: str, provider: str, cfg: dict, now: float) -> bool:
    """Check whether provider is within its daily request limit for day_str.

    - If usage >= limit: opens a 'daily_limit_reached' gap in source_gaps (if not already open) and returns False.
    - If usage < limit: closes any open 'daily_limit_reached' gap for this provider (e.g., on UTC day rollover) and returns True.
    """
    limit = get_provider_daily_limit(cfg, provider)
    used = db.get_daily_usage(conn, day_str, provider)
    if used >= limit:
        db.record_gap_start(conn, source=provider, start=now, reason="daily_limit_reached")
        return False
    db.close_open_gaps(conn, end_time=now, source=provider, reason="daily_limit_reached")
    return True


def recover_on_start(conn, now: float) -> int:
    """Close any open collector interruption/shutdown gaps on startup or resume."""
    return db.close_open_gaps(conn, end_time=now, source="collector")


def _fetch_accounts_batched(
    conn,
    rpc_client,
    addresses: list[str],
    cfg: dict,
    day_str: str,
    now_ts: float,
    raw_dir: Path | None = None,
    stage: str = "rpc_batch",
    now_func=None,
) -> dict[str, RpcAccountLookup]:
    """Fetch 1 or more accounts via SolanaRpc, using get_account for 1 address and getMultipleAccounts (chunks <= 100) for >1.

    - Saves raw RPC response ONCE per chunk (with contextSlot) if raw_dir is provided.
    - Never silently retries.
    - Null accounts remain account=None (caller treats as SOURCE_ERROR, never 0 reserve).
    """
    if not rpc_client or not addresses:
        return {}

    clock = now_func if now_func is not None else time.time
    unique_addrs: list[str] = []
    seen: set[str] = set()
    for a in addresses:
        if a and a not in seen:
            seen.add(a)
            unique_addrs.append(a)

    out: dict[str, RpcAccountLookup] = {}
    for i in range(0, len(unique_addrs), MAX_MULTIPLE_ACCOUNTS):
        chunk_addrs = unique_addrs[i : i + MAX_MULTIPLE_ACCOUNTS]
        if not check_daily_limit(conn, day_str, "helius_rpc", cfg, now_ts):
            for addr in chunk_addrs:
                out[addr] = RpcAccountLookup(
                    account=None,
                    context_slot=None,
                    error="DAILY_LIMIT_REACHED",
                    batch_raw_ref=None,
                )
            continue

        vault_rpc_request_started_at = float(clock())
        if hasattr(rpc_client, "get_multiple_accounts"):
            chunks = rpc_client.get_multiple_accounts(chunk_addrs, chunk_size=MAX_MULTIPLE_ACCOUNTS)
            chunk = chunks[0]
        else:
            # Fallback for simple mocks that only implement get_account
            if len(chunk_addrs) == 1:
                addr = chunk_addrs[0]
                res, raw_text, err = rpc_client.get_account(addr)
                if err or not isinstance(res, dict):
                    chunk = RpcBatchChunk(
                        addresses=[addr],
                        accounts={addr: None},
                        raw_text=raw_text or "",
                        context_slot=None,
                        error=err or "RPC_ERROR_OR_SHAPE",
                    )
                else:
                    ctx = res.get("context")
                    ctx_slot = ctx.get("slot") if isinstance(ctx, dict) else None
                    val = res.get("value")
                    chunk = RpcBatchChunk(
                        addresses=[addr],
                        accounts={addr: val if isinstance(val, dict) else None},
                        raw_text=raw_text or "",
                        context_slot=ctx_slot,
                        error=None,
                    )
            else:
                acct_map: dict[str, dict | None] = {}
                first_err: str | None = None
                raw_parts: list[str] = []
                ctx_slot = None
                for addr in chunk_addrs:
                    res, raw_text, err = rpc_client.get_account(addr)
                    raw_parts.append(raw_text or "")
                    if err or not isinstance(res, dict):
                        first_err = first_err or err or "RPC_ERROR_OR_SHAPE"
                        acct_map[addr] = None
                    else:
                        ctx = res.get("context")
                        if ctx_slot is None and isinstance(ctx, dict):
                            ctx_slot = ctx.get("slot")
                        val = res.get("value")
                        acct_map[addr] = val if isinstance(val, dict) else None
                chunk = RpcBatchChunk(
                    addresses=chunk_addrs,
                    accounts=acct_map,
                    raw_text="\n".join(raw_parts),
                    context_slot=ctx_slot,
                    error=first_err,
                )
        vault_rpc_received_at = float(clock())

        # 1 Helius RPC credit per chunk request (official standard tier: 1 credit per getAccountInfo / getMultipleAccounts call)
        db.increment_usage(conn, day_str, "helius_rpc", 1)

        if chunk.error:
            db.record_gap_start(conn, source="helius_rpc", start=now_ts, reason="source_error")
        else:
            db.close_open_gaps(conn, end_time=now_ts, source="helius_rpc", reason="source_error")

        batch_raw_ref = None
        if raw_dir is not None:
            batch_payload = json.dumps(
                {
                    "stage": stage,
                    "addresses": chunk.addresses,
                    "contextSlot": chunk.context_slot,
                    "error": chunk.error,
                    "vault_rpc_request_started_at": vault_rpc_request_started_at,
                    "vault_rpc_received_at": vault_rpc_received_at,
                    "raw_rpc": chunk.raw_text,
                },
                ensure_ascii=False,
            )
            batch_raw_ref = save_raw(raw_dir, stage, batch_payload, now_ts)

        for addr in chunk.addresses:
            out[addr] = RpcAccountLookup(
                account=chunk.accounts.get(addr),
                context_slot=chunk.context_slot,
                error=chunk.error,
                batch_raw_ref=batch_raw_ref,
                vault_rpc_request_started_at=vault_rpc_request_started_at,
                vault_rpc_received_at=vault_rpc_received_at,
            )

    return out


def _quote_many_sequential(jupiter_client, requests: list[tuple[str, str, int]]) -> list[Quote]:
    """Call jupiter_client.quote_many if available, otherwise fall back to sequential quote()."""
    if hasattr(jupiter_client, "quote_many"):
        return jupiter_client.quote_many(requests)
    return [jupiter_client.quote(in_m, out_m, amt) for in_m, out_m, amt in requests]


def _watch_pools_legacy(
    conn,
    pool_addresses: list[str],
    cfg: dict,
    as_of: float | None = None,
    rpc_client=None,
    now_func=time.time,
    offline_mint_map: dict[str, str] | None = None,
    wait_for_window: bool = False,
    sleep_func=time.sleep,
) -> list[dict]:
    """Legacy mode: register all pools into a single window without queue pacing."""
    now_ts = float(now_func())
    if as_of is None:
        as_of = now_ts

    sampling_cfg = cfg["sampling"]
    w = sampling_cfg["window_seconds"]
    active_limit = cfg.get("scope", {}).get("observation", {}).get("active_limit", 10)
    day_str = datetime.fromtimestamp(now_ts, timezone.utc).strftime("%Y-%m-%d")

    # 1. Collect new pool addresses not yet in discoveries
    new_pools: list[str] = []
    seen_pools: set[str] = set()
    for pool in pool_addresses:
        pool = pool.strip()
        if not pool or pool in seen_pools:
            continue
        seen_pools.add(pool)
        existing = conn.execute("SELECT id FROM discoveries WHERE pool=?", (pool,)).fetchone()
        if not existing:
            new_pools.append(pool)

    rpc_lookups: dict[str, RpcAccountLookup] = {}
    if rpc_client is not None and new_pools:
        rpc_lookups = _fetch_accounts_batched(
            conn=conn,
            rpc_client=rpc_client,
            addresses=new_pools,
            cfg=cfg,
            day_str=day_str,
            now_ts=now_ts,
        )

    for pool in new_pools:
        target_mint = None
        if rpc_client is not None:
            lookup = rpc_lookups.get(pool)
            if lookup is None or lookup.error == "DAILY_LIMIT_REACHED":
                print(f"[WATCH] Daily limit reached for helius_rpc; skipping RPC lookup for {pool}")
                continue
            if lookup.error:
                print(f"[WATCH] Pool {pool} RPC lookup failed: {lookup.error}")
                continue
            val = lookup.account
            if not val or not val.get("data"):
                print(f"[WATCH] Pool {pool} not found on chain")
                continue
            raw_b64 = val["data"][0]
            raw_bytes = __import__("base64").b64decode(raw_b64)
            owner = val.get("owner", "")
            p_info = parse_pool_state(raw_bytes, owner=owner, pool_address=pool)
            if p_info.status != "OK" or not p_info.is_cpmm_wsol:
                print(f"[WATCH] Pool {pool} validation failed: {p_info.error}")
                continue
            target_mint = p_info.target_mint
        elif offline_mint_map and pool in offline_mint_map:
            map_val = offline_mint_map[pool]
            target_mint = (map_val.get("target_mint") or map_val.get("mint")) if isinstance(map_val, dict) else map_val
        else:
            raise ValueError(f"Cannot resolve target_mint for pool {pool} (no RPC client or mint map provided)")

        if offline_mint_map and isinstance(offline_mint_map.get(pool), dict):
            event_time = d_info.get("event_time") if d_info.get("event_time") is not None else d_info.get("block_time")
            discovery.register(
                conn,
                mint=target_mint,
                pool=pool,
                detected_at=as_of,
                event_time=event_time,
                source="manual",
                initial_wsol_raw=d_info.get("initial_wsol_raw"),
                initial_target_raw=d_info.get("initial_target_raw"),
                initial_k_raw=d_info.get("initial_k_raw"),
            )
        else:
            discovery.register(conn, mint=target_mint, pool=pool, detected_at=as_of, source="manual")

    # 2. Window-based sampling admissions
    disc_rows = conn.execute("SELECT d.id, d.detected_at FROM discoveries d").fetchall()
    window_starts = sorted({(int(r["detected_at"]) // w) * w for r in disc_rows})

    for ws in window_starts:
        if as_of < ws + w:
            if wait_for_window:
                wait_sec = (ws + w) - float(now_func()) + 0.5
                if wait_sec > 0:
                    print(f"[WATCH] Waiting {wait_sec:.1f}s for minute window [{ws}..{ws+w}) to close...")
                    sleep_func(wait_sec)
                    as_of = float(now_func())
            else:
                continue

        decided = conn.execute("SELECT 1 FROM sampling_windows WHERE window_start=?", (ws,)).fetchone()
        if decided:
            sampling.sweep_late(conn, sampling_cfg)
        else:
            active_count = conn.execute(
                "SELECT COUNT(*) FROM observations WHERE started_at + horizon_s > ?",
                (as_of,),
            ).fetchone()[0]
            free_slots = max(0, active_limit - active_count)
            sampling.admit_window(conn, ws, sampling_cfg, free_slots, as_of)

    return conn.execute(
        """SELECT d.pool, d.mint, d.detected_at, a.window_start, a.decision, a.reason
           FROM admissions a
           JOIN discoveries d ON d.id = a.discovery_id
           ORDER BY a.window_start, d.id"""
    ).fetchall()


def _watch_pools_queued(
    conn,
    pool_addresses: list[str],
    cfg: dict,
    as_of: float | None = None,
    rpc_client=None,
    now_func=time.time,
    offline_mint_map: dict[str, str] | None = None,
    wait_for_window: bool = False,
    sleep_func=time.sleep,
    min_added_at: float | None = None,
    max_added_at: float | None = None,
) -> list[dict]:
    """Queue-based pacing mode: buffers pools in watch_queue and feeds max_admissions_per_window per closed window."""
    now_ts = float(now_func())
    init_time = as_of if as_of is not None else now_ts

    sampling_cfg = cfg["sampling"]
    w = int(sampling_cfg["window_seconds"])
    capacity_per_window = int(sampling_cfg.get("max_admissions_per_window", 2))
    active_limit = cfg.get("scope", {}).get("observation", {}).get("active_limit", 10)

    # 1. Enqueue new pool addresses into watch_queue (FIFO buffer, deduplicated by UNIQUE constraint)
    if pool_addresses:
        db.enqueue_watch_pools(conn, pool_addresses, added_at=init_time)

    # 2. Sweep late arrivals for any previously decided windows
    sampling.sweep_late(conn, sampling_cfg)

    # 3. Pacing loop: feed batches of capacity_per_window into closed minute windows
    current_sim_time = as_of
    while True:
        pending_rows = db.get_pending_watch_queue(
            conn,
            limit=capacity_per_window,
            min_added_at=min_added_at,
            max_added_at=max_added_at,
        )
        if not pending_rows:
            break

        curr_t = current_sim_time if current_sim_time is not None else float(now_func())
        day_str = datetime.fromtimestamp(curr_t, timezone.utc).strftime("%Y-%m-%d")

        # Determine next undecided aligned minute window
        last_decided_row = conn.execute("SELECT MAX(window_start) FROM sampling_windows").fetchone()
        last_decided = last_decided_row[0] if last_decided_row and last_decided_row[0] is not None else None

        min_added = min(float(r["added_at"]) for r in pending_rows)
        batch_window = (int(min_added) // w) * w
        if last_decided is not None:
            ws = max(batch_window, int(last_decided) + w)
        else:
            ws = batch_window

        # Check if window [ws .. ws + w) is closed (curr_t >= ws + w)
        if curr_t < ws + w:
            if wait_for_window:
                wait_sec = (ws + w) - float(now_func()) + 0.5
                if wait_sec > 0:
                    print(f"[WATCH] Waiting {wait_sec:.1f}s for minute window [{ws}..{ws+w}) to close...")
                    sleep_func(wait_sec)
                    curr_t = float(now_func())
                    if current_sim_time is not None:
                        current_sim_time = curr_t
            else:
                # Window not closed yet and not waiting: stop and preserve queue
                break

        # Batch-fetch pool accounts via RPC for this batch if rpc_client is provided
        batch_pools = [r["pool"] for r in pending_rows]
        rpc_lookups: dict[str, RpcAccountLookup] = {}
        if rpc_client is not None and batch_pools:
            rpc_lookups = _fetch_accounts_batched(
                conn=conn,
                rpc_client=rpc_client,
                addresses=batch_pools,
                cfg=cfg,
                day_str=day_str,
                now_ts=curr_t,
            )

        # Validate candidate pools in the batch
        valid_pools: list[tuple[str, str, float, str | None]] = []
        for r in pending_rows:
            pool = r["pool"]
            pool_added_at = float(r["added_at"])

            # If already admitted in past runs, mark ADMITTED and continue
            existing_adm = conn.execute(
                """SELECT a.decision FROM admissions a
                   JOIN discoveries d ON d.id = a.discovery_id
                   WHERE d.pool = ?""",
                (pool,),
            ).fetchone()
            if existing_adm and existing_adm["decision"] == "ADMITTED":
                db.update_watch_queue_item(conn, pool, status="ADMITTED", processed_at=curr_t, window_start=ws)
                continue

            target_mint = None
            parsed_pool_creator = None
            if rpc_client is not None:
                lookup = rpc_lookups.get(pool)
                if lookup is None or lookup.error == "DAILY_LIMIT_REACHED":
                    print(f"[WATCH] Daily limit reached or lookup missing for {pool}")
                    db.update_watch_queue_item(conn, pool, status="REJECTED", processed_at=curr_t, window_start=ws, rejection_reason="rpc_daily_limit")
                    continue
                if lookup.error:
                    print(f"[WATCH] Pool {pool} RPC lookup failed: {lookup.error}")
                    db.update_watch_queue_item(conn, pool, status="REJECTED", processed_at=curr_t, window_start=ws, rejection_reason=f"rpc_error: {lookup.error}")
                    continue
                val = lookup.account
                if not val or not val.get("data"):
                    print(f"[WATCH] Pool {pool} not found on chain")
                    db.update_watch_queue_item(conn, pool, status="REJECTED", processed_at=curr_t, window_start=ws, rejection_reason="not_found_on_chain")
                    continue
                raw_b64 = val["data"][0]
                raw_bytes = __import__("base64").b64decode(raw_b64)
                owner = val.get("owner", "")
                p_info = parse_pool_state(raw_bytes, owner=owner, pool_address=pool)
                if p_info.status != "OK" or not p_info.is_cpmm_wsol:
                    print(f"[WATCH] Pool {pool} validation failed: {p_info.error}")
                    db.update_watch_queue_item(conn, pool, status="REJECTED", processed_at=curr_t, window_start=ws, rejection_reason=f"invalid_pool: {p_info.error}")
                    continue
                target_mint = p_info.target_mint
                parsed_pool_creator = p_info.pool_creator
            elif offline_mint_map and pool in offline_mint_map:
                map_val = offline_mint_map[pool]
                target_mint = (map_val.get("target_mint") or map_val.get("mint")) if isinstance(map_val, dict) else map_val
                if isinstance(map_val, dict):
                    parsed_pool_creator = map_val.get("pool_creator")
            else:
                print(f"[WATCH] Cannot resolve target_mint for pool {pool}")
                db.update_watch_queue_item(conn, pool, status="REJECTED", processed_at=curr_t, window_start=ws, rejection_reason="invalid_pool: mint_not_found")
                continue

            valid_pools.append((pool, target_mint, pool_added_at, parsed_pool_creator))

        if not valid_pools:
            continue

        # Register discoveries for this window
        for pool, target_mint, pool_added_at, parsed_pool_creator in valid_pools:
            disc_detected_at = min(max(pool_added_at, float(ws)), float(ws + w - 0.001))
            existing = conn.execute("SELECT id, pool_creator FROM discoveries WHERE pool=?", (pool,)).fetchone()
            if existing:
                conn.execute(
                    "UPDATE discoveries SET detected_at=?, pool_creator=COALESCE(NULLIF(TRIM(pool_creator), ''), ?) WHERE id=?",
                    (disc_detected_at, parsed_pool_creator, existing["id"]),
                )
            else:
                if offline_mint_map and isinstance(offline_mint_map.get(pool), dict):
                    d_info = offline_mint_map[pool]
                    event_time = d_info.get("event_time") if d_info.get("event_time") is not None else d_info.get("block_time")
                    discovery.register(
                        conn,
                        mint=target_mint,
                        pool=pool,
                        detected_at=disc_detected_at,
                        event_time=event_time,
                        source="manual",
                        initial_wsol_raw=d_info.get("initial_wsol_raw"),
                        initial_target_raw=d_info.get("initial_target_raw"),
                        initial_k_raw=d_info.get("initial_k_raw"),
                        pool_creator=d_info.get("pool_creator") or parsed_pool_creator,
                        payer=d_info.get("payer"),
                    )
                else:
                    discovery.register(
                        conn,
                        mint=target_mint,
                        pool=pool,
                        detected_at=disc_detected_at,
                        source="manual",
                        pool_creator=parsed_pool_creator,
                    )

        # Decide closed window
        active_count = conn.execute(
            "SELECT COUNT(*) FROM observations WHERE started_at + horizon_s > ?",
            (curr_t,),
        ).fetchone()[0]
        free_slots = max(0, active_limit - active_count)
        decide_as_of = max(curr_t, ws + w)
        sampling.admit_window(conn, ws, sampling_cfg, free_slots, decide_as_of)

        # Update watch_queue status based on admission decisions
        for pool, _, _, _ in valid_pools:
            adm = conn.execute(
                """SELECT a.id as adm_id, a.decision, a.reason, d.id as disc_id
                   FROM admissions a
                   JOIN discoveries d ON d.id = a.discovery_id
                   WHERE d.pool = ?""",
                (pool,),
            ).fetchone()
            if not adm:
                continue

            if adm["decision"] == "ADMITTED":
                db.update_watch_queue_item(
                    conn, pool, status="ADMITTED", processed_at=decide_as_of, window_start=ws
                )
            else:
                # Clarification 3:
                # Return to PENDING for subsequent window if not admitted due to window_cap / no_free_slots.
                # Keep the discoveries row intact so pool_creator / initial reserves metadata are not lost!
                if adm["reason"] in ("window_cap", "no_free_slots"):
                    conn.execute("DELETE FROM admissions WHERE id=?", (adm["adm_id"],))
                    db.update_watch_queue_item(
                        conn, pool, status="PENDING", processed_at=decide_as_of, window_start=ws,
                        rejection_reason="deferred_window_cap"
                    )
                else:
                    db.update_watch_queue_item(
                        conn, pool, status="REJECTED", processed_at=decide_as_of, window_start=ws,
                        rejection_reason=adm["reason"]
                    )

        # Advance current_sim_time for subsequent iterations if simulation time was used
        if current_sim_time is not None:
            current_sim_time = max(current_sim_time, ws + w)

    return conn.execute(
        """SELECT d.pool, d.mint, d.detected_at, a.window_start, a.decision, a.reason
           FROM admissions a
           JOIN discoveries d ON d.id = a.discovery_id
           ORDER BY a.window_start, d.id"""
    ).fetchall()


def watch_pools(
    conn,
    pool_addresses: list[str],
    cfg: dict,
    as_of: float | None = None,
    rpc_client=None,
    now_func=time.time,
    offline_mint_map: dict[str, str] | None = None,
    wait_for_window: bool = False,
    sleep_func=time.sleep,
    legacy: bool = False,
    min_added_at: float | None = None,
    max_added_at: float | None = None,
) -> list[dict]:
    """Register pool discoveries and execute sampling admissions for closed minute windows.
    
    Default mode (legacy=False): uses watch_queue buffer to pace admissions in chunks of
    max_admissions_per_window per closed minute window.
    Legacy mode (legacy=True): registers all pools into a single window without queue pacing.
    """
    if legacy:
        return _watch_pools_legacy(
            conn=conn,
            pool_addresses=pool_addresses,
            cfg=cfg,
            as_of=as_of,
            rpc_client=rpc_client,
            now_func=now_func,
            offline_mint_map=offline_mint_map,
            wait_for_window=wait_for_window,
            sleep_func=sleep_func,
        )
    return _watch_pools_queued(
        conn=conn,
        pool_addresses=pool_addresses,
        cfg=cfg,
        as_of=as_of,
        rpc_client=rpc_client,
        now_func=now_func,
        offline_mint_map=offline_mint_map,
        wait_for_window=wait_for_window,
        sleep_func=sleep_func,
        min_added_at=min_added_at,
        max_added_at=max_added_at,
    )


def run_observation_step(
    conn,
    raw_dir: Path,
    cfg: dict,
    jupiter_client: JupiterClient,
    rpc_client=None,
    now_func=time.time,
    vault_balances_map: dict[str, int | None] | None = None,
    default_wsol_vault_map: dict[str, str] | None = None,
) -> dict:
    now = float(now_func())
    day_str = datetime.fromtimestamp(now, timezone.utc).strftime("%Y-%m-%d")
    scope_obs = cfg.get("scope", {}).get("observation", {})
    horizon_s = scope_obs.get("horizon_seconds", 3600)
    interval_s = scope_obs.get("interval_seconds", 60)
    tolerance_s = scope_obs.get("final_tolerance_seconds", 30)
    initial_buy_lamports = int(scope_obs.get("initial_buy_lamports", 10_000_000))

    # Recover any open collector shutdown/interrupted gaps and check daily limit rollovers
    gaps_closed = recover_on_start(conn, now)
    helius_ok = check_daily_limit(conn, day_str, "helius_rpc", cfg, now)
    jupiter_ok = check_daily_limit(conn, day_str, "jupiter", cfg, now)

    promoted = 0
    checks_executed = 0
    missed_marked = scheduler.mark_missed(conn, now, grace_seconds=tolerance_s)
    promotion_sim_queue: list[dict] = []
    anomaly_sim_queue: list[dict] = []

    # 1. Promote newly admitted candidates to active observations
    admitted_rows = conn.execute(
        """SELECT a.discovery_id, d.mint, d.pool, d.detected_at, d.event_time,
                  d.initial_wsol_raw, d.initial_target_raw, d.initial_k_raw,
                  COALESCE(
                      NULLIF(TRIM(d.pool_creator), ''),
                      (SELECT NULLIF(TRIM(fae.pool_creator), '') FROM fee_account_events fae WHERE fae.pool_address = d.pool AND NULLIF(TRIM(fae.pool_creator), '') IS NOT NULL LIMIT 1)
                  ) AS pool_creator,
                  COALESCE(
                      NULLIF(TRIM(d.payer), ''),
                      (SELECT NULLIF(TRIM(fae.payer), '') FROM fee_account_events fae WHERE fae.pool_address = d.pool AND NULLIF(TRIM(fae.payer), '') IS NOT NULL LIMIT 1)
                  ) AS payer,
                  d.is_migration
           FROM admissions a
           JOIN discoveries d ON d.id = a.discovery_id
           LEFT JOIN observations o ON o.discovery_id = a.discovery_id
           WHERE a.decision = 'ADMITTED' AND o.id IS NULL
           ORDER BY a.discovery_id"""
    ).fetchall()

    if admitted_rows:
        # 1a. Batch-fetch PoolState for candidates not in default_wsol_vault_map
        pools_need_rpc = [
            r["pool"]
            for r in admitted_rows
            if not (default_wsol_vault_map and r["pool"] in default_wsol_vault_map)
        ]
        pool_lookups: dict[str, RpcAccountLookup] = {}
        if rpc_client is not None and pools_need_rpc:
            pool_lookups = _fetch_accounts_batched(
                conn=conn,
                rpc_client=rpc_client,
                addresses=pools_need_rpc,
                cfg=cfg,
                day_str=day_str,
                now_ts=now,
                raw_dir=raw_dir,
                stage="rpc_pool_batch",
                now_func=now_func,
            )

        cand_pool_info: dict[int, PoolStateInfo] = {}
        cand_vaults: dict[int, str] = {}
        cand_target_vaults: dict[int, str] = {}
        for cand in admitted_rows:
            disc_id = cand["discovery_id"]
            pool_address = cand["pool"]
            wsol_vault = None
            target_vault = None
            if default_wsol_vault_map and pool_address in default_wsol_vault_map:
                wsol_vault = default_wsol_vault_map[pool_address]
            elif rpc_client is not None:
                lookup = pool_lookups.get(pool_address)
                if lookup and not lookup.error and lookup.account and lookup.account.get("data"):
                    raw_bytes = __import__("base64").b64decode(lookup.account["data"][0])
                    p_info = parse_pool_state(
                        raw_bytes,
                        owner=lookup.account.get("owner", ""),
                        pool_address=pool_address,
                    )
                    if p_info.status == "OK":
                        wsol_vault = p_info.wsol_vault
                        target_vault = p_info.target_vault
                        cand_pool_info[disc_id] = p_info
                        if p_info.pool_creator and not cand["pool_creator"]:
                            conn.execute(
                                "UPDATE discoveries SET pool_creator = COALESCE(NULLIF(TRIM(pool_creator), ''), ?) WHERE id = ?",
                                (p_info.pool_creator, disc_id),
                            )
            if wsol_vault:
                cand_vaults[disc_id] = wsol_vault
            if target_vault:
                cand_target_vaults[disc_id] = target_vault

        # 1b. Batch-fetch both wSOL vault and target vault balances
        all_vault_addrs = list(cand_vaults.values()) + list(cand_target_vaults.values())
        vaults_need_rpc = [
            v
            for v in all_vault_addrs
            if not (vault_balances_map is not None and v in vault_balances_map)
        ]
        seen_v: set[str] = set()
        vaults_need_rpc = [v for v in vaults_need_rpc if not (v in seen_v or seen_v.add(v))]
        vault_lookups: dict[str, RpcAccountLookup] = {}
        if rpc_client is not None and vaults_need_rpc:
            vault_lookups = _fetch_accounts_batched(
                conn=conn,
                rpc_client=rpc_client,
                addresses=vaults_need_rpc,
                cfg=cfg,
                day_str=day_str,
                now_ts=now,
                raw_dir=raw_dir,
                stage="rpc_baseline_vault_batch",
                now_func=now_func,
            )

        ready_cands: list[tuple[dict, str, int, str | None, int | None, RpcAccountLookup | None]] = []
        for cand in admitted_rows:
            disc_id = cand["discovery_id"]
            wsol_vault = cand_vaults.get(disc_id)
            if not wsol_vault:
                continue

            wsol_reserve = None
            v_lookup = None
            if vault_balances_map is not None and wsol_vault in vault_balances_map:
                wsol_reserve = vault_balances_map[wsol_vault]
            elif rpc_client is not None:
                v_lookup = vault_lookups.get(wsol_vault)
                if v_lookup and not v_lookup.error and v_lookup.account and v_lookup.account.get("data"):
                    raw_bytes = __import__("base64").b64decode(v_lookup.account["data"][0])
                    v_info = parse_vault_account(
                        raw_bytes,
                        owner=v_lookup.account.get("owner", ""),
                        vault_address=wsol_vault,
                        expected_mint=WSOL_MINT,
                    )
                    if v_info.status == "OK":
                        wsol_reserve = v_info.amount

            if wsol_reserve is None or wsol_reserve <= 0:
                if cand["initial_wsol_raw"]:
                    taken_at = float(now_func())
                    unobserved_delay = max(0.0, taken_at - float(cand["event_time"])) if cand["event_time"] is not None else None
                    p_info_early = cand_pool_info.get(disc_id)
                    obs_creator = cand["pool_creator"] or (p_info_early.pool_creator if p_info_early else None)
                    oid = db.create_observation(
                        conn,
                        mint=cand["mint"],
                        pool=cand["pool"],
                        start=taken_at,
                        base=cand["initial_wsol_raw"],
                        horizon=0,
                        interval=interval_s,
                        pilot=True,
                        discovery_id=disc_id,
                        q_amount="0",
                        wsol_vault=wsol_vault,
                        target_vault=cand_target_vaults.get(disc_id),
                        initial_wsol_raw=cand["initial_wsol_raw"],
                        initial_target_raw=cand["initial_target_raw"],
                        initial_k_raw=cand["initial_k_raw"],
                        failed_start=1,
                        unobserved_delay_s=unobserved_delay,
                        is_migration=cand["is_migration"] or 0,
                        pool_creator=obs_creator,
                        payer=cand["payer"],
                    )
                    first_check = conn.execute(
                        "SELECT id FROM scheduled_checks WHERE observation_id=? AND due_at=?",
                        (oid, taken_at),
                    ).fetchone()
                    if first_check:
                        db.record_snapshot(
                            conn,
                            first_check["id"],
                            taken_at,
                            wsol_reserve or 0,
                            "ROUTE_LOSS",
                            None,
                            target_reserve_raw=0,
                            effective_wsol_raw=0,
                            effective_target_raw=0,
                            k_raw="0",
                            jup_out_amount="0",
                            vault_rpc_request_started_at=v_lookup.vault_rpc_request_started_at if v_lookup else None,
                            vault_rpc_received_at=v_lookup.vault_rpc_received_at if v_lookup else None,
                        )
                    labels.evaluate(conn, oid, cfg["labels"], as_of=taken_at)
                    promoted += 1
                continue

            target_vault = cand_target_vaults.get(disc_id)
            target_reserve = None
            if target_vault:
                if vault_balances_map is not None and target_vault in vault_balances_map:
                    target_reserve = vault_balances_map[target_vault]
                elif rpc_client is not None:
                    tv_lookup = vault_lookups.get(target_vault)
                    if tv_lookup and not tv_lookup.error and tv_lookup.account and tv_lookup.account.get("data"):
                        raw_bytes = __import__("base64").b64decode(tv_lookup.account["data"][0])
                        t_info = parse_vault_account(
                            raw_bytes,
                            owner=tv_lookup.account.get("owner", ""),
                            vault_address=target_vault,
                            expected_mint=cand["mint"],
                        )
                        if t_info.status == "OK":
                            target_reserve = t_info.amount

            ready_cands.append((cand, wsol_vault, wsol_reserve, target_vault, target_reserve, v_lookup))

        # 1c. Sequential buy quotes via quote_many (respecting daily limit and preserving ~2.1s start stagger)
        if ready_cands and check_daily_limit(conn, day_str, "jupiter", cfg, now):
            jup_limit = get_provider_daily_limit(cfg, "jupiter")
            jup_used = db.get_daily_usage(conn, day_str, "jupiter")
            allowed_count = max(0, jup_limit - jup_used)
            if allowed_count < len(ready_cands):
                ready_cands = ready_cands[:allowed_count]

            t_promo_start = float(now_func())
            buy_requests = [(WSOL_MINT, c["mint"], initial_buy_lamports) for c, _, _, _, _, _ in ready_cands]
            buy_quotes = _quote_many_sequential(jupiter_client, buy_requests)
            db.increment_usage(conn, day_str, "jupiter", len(buy_quotes))

            for (cand, wsol_vault, wsol_reserve, target_vault, target_reserve, v_lookup), buy_quote in zip(ready_cands, buy_quotes):
                taken_at = buy_quote.taken_at if buy_quote.taken_at > 0 else float(now_func())
                disc_id = cand["discovery_id"]
                target_mint = cand["mint"]
                pool_address = cand["pool"]

                if buy_quote.status == QuoteStatus.SOURCE_ERROR:
                    db.record_gap_start(conn, source="jupiter", start=taken_at, reason="source_error")
                    continue
                db.close_open_gaps(conn, end_time=taken_at, source="jupiter", reason="source_error")

                p_info = cand_pool_info.get(disc_id)
                amm_cfg = get_amm_config(p_info.amm_config if p_info else None)
                eff_wsol = compute_effective_reserves(wsol_reserve, p_info.non_lp_fees_wsol if p_info else 0)
                eff_target = compute_effective_reserves(target_reserve, p_info.non_lp_fees_target if p_info else 0) if target_reserve is not None else None
                baseline_k = calculate_k(eff_wsol, eff_target) if (eff_wsol is not None and eff_target is not None) else None
                obs_creator = cand["pool_creator"] or (p_info.pool_creator if p_info else None)

                if buy_quote.status != QuoteStatus.FOUND or not buy_quote.out_amount or buy_quote.out_amount <= 0:
                    if cand["initial_wsol_raw"]:
                        unobserved_delay = max(0.0, taken_at - float(cand["event_time"])) if cand["event_time"] is not None else None
                        oid = db.create_observation(
                            conn,
                            mint=target_mint,
                            pool=pool_address,
                            start=taken_at,
                            base=cand["initial_wsol_raw"],
                            horizon=0,
                            interval=interval_s,
                            pilot=True,
                            discovery_id=disc_id,
                            q_amount="0",
                            wsol_vault=wsol_vault,
                            target_vault=target_vault,
                            initial_wsol_raw=cand["initial_wsol_raw"],
                            initial_target_raw=cand["initial_target_raw"],
                            initial_k_raw=cand["initial_k_raw"],
                            failed_start=1,
                            unobserved_delay_s=unobserved_delay,
                            is_migration=cand["is_migration"] or 0,
                            pool_creator=obs_creator,
                            payer=cand["payer"],
                        )
                        first_check = conn.execute(
                            "SELECT id FROM scheduled_checks WHERE observation_id=? AND due_at=?",
                            (oid, taken_at),
                        ).fetchone()
                        if first_check:
                            db.record_snapshot(
                                conn,
                                first_check["id"],
                                taken_at,
                                wsol_reserve,
                                "ROUTE_LOSS",
                                None,
                                target_reserve_raw=target_reserve,
                                effective_wsol_raw=eff_wsol,
                                effective_target_raw=eff_target,
                                k_raw=baseline_k,
                                jup_out_amount="0",
                                vault_rpc_request_started_at=v_lookup.vault_rpc_request_started_at if v_lookup else None,
                                vault_rpc_received_at=v_lookup.vault_rpc_received_at if v_lookup else None,
                            )
                        labels.evaluate(conn, oid, cfg["labels"], as_of=taken_at)
                        promoted += 1
                    continue

                q_amount = buy_quote.out_amount
                disc_id = cand["discovery_id"]
                target_mint = cand["mint"]
                pool_address = cand["pool"]

                rt_m = calculate_round_trip_and_price_impact(
                    reserve_wsol=eff_wsol,
                    reserve_target=eff_target,
                    trade_fee_rate=amm_cfg.trade_fee_rate,
                    protocol_fee_rate=amm_cfg.protocol_fee_rate,
                    fund_fee_rate=amm_cfg.fund_fee_rate,
                    creator_fee_rate=amm_cfg.creator_fee_rate,
                    enable_creator_fee=p_info.enable_creator_fee if p_info else False,
                ) if (eff_wsol is not None and eff_target is not None) else RoundTripMetrics()

                unobserved_delay = max(0.0, taken_at - float(cand["event_time"])) if cand["event_time"] is not None else None
                oid = db.create_observation(
                    conn,
                    mint=target_mint,
                    pool=pool_address,
                    start=taken_at,
                    base=wsol_reserve,
                    horizon=horizon_s,
                    interval=interval_s,
                    pilot=True,
                    discovery_id=disc_id,
                    q_amount=str(q_amount),
                    wsol_vault=wsol_vault,
                    target_vault=target_vault,
                    amm_config=p_info.amm_config if p_info else None,
                    wsol_is_token_0=p_info.wsol_is_token_0 if p_info else None,
                    trade_fee_rate=amm_cfg.trade_fee_rate if p_info else None,
                    protocol_fee_rate=amm_cfg.protocol_fee_rate if p_info else None,
                    fund_fee_rate=amm_cfg.fund_fee_rate if p_info else None,
                    creator_fee_rate=amm_cfg.creator_fee_rate if p_info else None,
                    creator_fee_on=p_info.creator_fee_on if p_info else None,
                    enable_creator_fee=p_info.enable_creator_fee if p_info else None,
                    mint_decimals=p_info.target_decimals if p_info else None,
                    baseline_target_raw=eff_target,
                    baseline_k_raw=baseline_k,
                    initial_wsol_raw=cand["initial_wsol_raw"],
                    initial_target_raw=cand["initial_target_raw"],
                    initial_k_raw=cand["initial_k_raw"],
                    failed_start=0,
                    unobserved_delay_s=unobserved_delay,
                    is_migration=cand["is_migration"] or 0,
                    pool_creator=obs_creator,
                    payer=cand["payer"],
                )

                first_check = conn.execute(
                    "SELECT id FROM scheduled_checks WHERE observation_id=? AND due_at=?",
                    (oid, taken_at),
                ).fetchone()
                if first_check:
                    raw_payload = json.dumps(
                        {
                            "stage": "baseline",
                            "q_amount": q_amount,
                            "wsol_reserve": wsol_reserve,
                            "target_reserve": target_reserve,
                            "effective_wsol": eff_wsol,
                            "effective_target": eff_target,
                            "baseline_k": baseline_k,
                            "buy_quote_raw": buy_quote.raw,
                            "http_status": buy_quote.http_status,
                            "latency_s": buy_quote.latency_s,
                            "limiter_wait_s": buy_quote.limiter_wait_s,
                            "vault_context_slot": v_lookup.context_slot if v_lookup else None,
                            "vault_batch_raw_ref": v_lookup.batch_raw_ref if v_lookup else None,
                            "vault_rpc_request_started_at": v_lookup.vault_rpc_request_started_at if v_lookup else None,
                            "vault_rpc_received_at": v_lookup.vault_rpc_received_at if v_lookup else None,
                        },
                        ensure_ascii=False,
                    )
                    raw_ref = save_raw(raw_dir, "observation", raw_payload, taken_at)
                    db.record_snapshot(
                        conn,
                        first_check["id"],
                        taken_at,
                        wsol_reserve,
                        "FOUND",
                        raw_ref,
                        target_reserve_raw=target_reserve,
                        effective_wsol_raw=eff_wsol,
                        effective_target_raw=eff_target,
                        k_raw=baseline_k,
                        jup_out_amount=q_amount,
                        rt_001_bps=rt_m.rt_001_bps,
                        rt_01_bps=rt_m.rt_01_bps,
                        rt_1_bps=rt_m.rt_1_bps,
                        rt_5_bps=rt_m.rt_5_bps,
                        pi_001_bps=rt_m.pi_001_bps,
                        pi_01_bps=rt_m.pi_01_bps,
                        pi_1_bps=rt_m.pi_1_bps,
                        pi_5_bps=rt_m.pi_5_bps,
                        vault_rpc_request_started_at=v_lookup.vault_rpc_request_started_at if v_lookup else None,
                        vault_rpc_received_at=v_lookup.vault_rpc_received_at if v_lookup else None,
                    )
                    promoted += 1

                    sim_cfg = cfg.get("simulation", {}).get("simulation") or cfg.get("simulation") or cfg.get("scope", {}).get("simulation") or {}
                    if sim_cfg.get("enabled") and rpc_client is not None:
                        promotion_sim_queue.append({
                            "oid": oid,
                            "check_id": first_check["id"],
                            "pool": pool_address,
                            "mint": target_mint,
                            "wsol_vault": wsol_vault,
                            "target_vault": target_vault,
                            "q_amount": q_amount,
                        })

    # 2. Execute due checks (batched vault RPC + sequential quote_many)
    now_for_due = float(now_func())
    due_checks = scheduler.due(conn, now_for_due)
    valid_due: list[tuple[sqlite3.Row, sqlite3.Row, int, str]] = []
    for check in due_checks:
        obs = conn.execute("SELECT * FROM observations WHERE id=?", (check["observation_id"],)).fetchone()
        if not obs:
            continue
        q_str = obs["q_amount"]
        wsol_vault = obs["wsol_vault"]
        if not q_str or not wsol_vault:
            continue
        valid_due.append((check, obs, int(q_str), wsol_vault))

    if valid_due:
        if check_daily_limit(conn, day_str, "jupiter", cfg, now_for_due):
            jup_limit = get_provider_daily_limit(cfg, "jupiter")
            jup_used = db.get_daily_usage(conn, day_str, "jupiter")
            allowed_count = max(0, jup_limit - jup_used)
            if allowed_count < len(valid_due):
                valid_due = valid_due[:allowed_count]
                # Remaining checks cannot execute; record daily_limit_reached gap
                db.record_gap_start(conn, source="jupiter", start=now_for_due, reason="daily_limit_reached")
                jupiter_ok = False
        else:
            valid_due = []
            jupiter_ok = False

    if valid_due:
        # 2a. Batch-fetch wSOL vault, target vault, and pool accounts in 1 getMultipleAccounts call
        due_addrs_need_rpc: list[str] = []
        for _, obs, _, v in valid_due:
            if not (vault_balances_map is not None and v in vault_balances_map):
                due_addrs_need_rpc.append(v)
            tv = obs["target_vault"] if "target_vault" in obs.keys() else None
            if tv and not (vault_balances_map is not None and tv in vault_balances_map):
                due_addrs_need_rpc.append(tv)
            if obs["pool"]:
                due_addrs_need_rpc.append(obs["pool"])

        seen_due: set[str] = set()
        due_addrs_need_rpc = [a for a in due_addrs_need_rpc if not (a in seen_due or seen_due.add(a))]

        due_vault_lookups: dict[str, RpcAccountLookup] = {}
        if rpc_client is not None and due_addrs_need_rpc:
            due_vault_lookups = _fetch_accounts_batched(
                conn=conn,
                rpc_client=rpc_client,
                addresses=due_addrs_need_rpc,
                cfg=cfg,
                day_str=day_str,
                now_ts=now_for_due,
                raw_dir=raw_dir,
                stage="rpc_vault_batch",
                now_func=now_func,
            )

        # 2b. Sequential Jupiter sell quotes via quote_many
        t_checks_start = float(now_func())
        sell_requests = [(obs["mint"], WSOL_MINT, q) for _, obs, q, _ in valid_due]
        sell_quotes = _quote_many_sequential(jupiter_client, sell_requests)
        db.increment_usage(conn, day_str, "jupiter", len(sell_quotes))

        for (check, obs, q, wsol_vault), sell_quote in zip(valid_due, sell_quotes):
            cid = check["id"]
            obs_id = check["observation_id"]
            taken_at = sell_quote.taken_at if sell_quote.taken_at > 0 else float(now_func())

            if sell_quote.status == QuoteStatus.FOUND:
                quote_status_str = "FOUND"
                out_amt = sell_quote.out_amount
                db.close_open_gaps(conn, end_time=taken_at, source="jupiter", reason="source_error")
            elif sell_quote.status in (QuoteStatus.ROUTE_LOSS, QuoteStatus.NO_ROUTE):
                quote_status_str = "ROUTE_LOSS"
                out_amt = None
                db.close_open_gaps(conn, end_time=taken_at, source="jupiter", reason="source_error")
            else:
                quote_status_str = "SOURCE_ERROR"
                out_amt = None
                db.record_gap_start(conn, source="jupiter", start=taken_at, reason="source_error")

            # Resolve wSOL reserve; null account or chunk failure -> reserve=None and snapshot status=SOURCE_ERROR
            current_reserve: int | None = None
            vault_error: str | None = None
            v_lookup: RpcAccountLookup | None = None

            if vault_balances_map is not None and wsol_vault in vault_balances_map:
                mapped_val = vault_balances_map[wsol_vault]
                if mapped_val is None:
                    current_reserve = None
                    vault_error = "NULL_ACCOUNT"
                else:
                    current_reserve = int(mapped_val)
            elif rpc_client is not None:
                v_lookup = due_vault_lookups.get(wsol_vault)
                if v_lookup is None:
                    current_reserve = None
                    vault_error = "MISSING_LOOKUP"
                elif v_lookup.error:
                    current_reserve = None
                    vault_error = f"CHUNK_ERROR:{v_lookup.error}"
                elif v_lookup.account is None or not v_lookup.account.get("data"):
                    # Null account on chain MUST NOT become 0 reserve; it is a SOURCE_ERROR
                    current_reserve = None
                    vault_error = "NULL_ACCOUNT"
                else:
                    raw_bytes = __import__("base64").b64decode(v_lookup.account["data"][0])
                    v_info = parse_vault_account(
                        raw_bytes,
                        owner=v_lookup.account.get("owner", ""),
                        vault_address=wsol_vault,
                        expected_mint=WSOL_MINT,
                    )
                    if v_info.status == "OK":
                        current_reserve = v_info.amount
                    else:
                        current_reserve = None
                        vault_error = f"INVALID_VAULT:{v_info.error}"

            # Resolve target vault reserve
            target_vault = obs["target_vault"] if "target_vault" in obs.keys() else None
            target_reserve: int | None = None
            if target_vault:
                if vault_balances_map is not None and target_vault in vault_balances_map:
                    target_reserve = vault_balances_map[target_vault]
                elif rpc_client is not None:
                    tv_lookup = due_vault_lookups.get(target_vault)
                    if tv_lookup and not tv_lookup.error and tv_lookup.account and tv_lookup.account.get("data"):
                        raw_bytes = __import__("base64").b64decode(tv_lookup.account["data"][0])
                        t_info = parse_vault_account(
                            raw_bytes,
                            owner=tv_lookup.account.get("owner", ""),
                            vault_address=target_vault,
                            expected_mint=obs["mint"],
                        )
                        if t_info.status == "OK":
                            target_reserve = t_info.amount

            # Resolve fresh pool info and fees
            p_info: PoolStateInfo | None = None
            pool_address = obs["pool"]
            if rpc_client is not None and pool_address:
                p_lookup = due_vault_lookups.get(pool_address)
                if p_lookup and not p_lookup.error and p_lookup.account and p_lookup.account.get("data"):
                    raw_bytes = __import__("base64").b64decode(p_lookup.account["data"][0])
                    parsed_p = parse_pool_state(
                        raw_bytes,
                        owner=p_lookup.account.get("owner", ""),
                        pool_address=pool_address,
                    )
                    if parsed_p.status == "OK":
                        p_info = parsed_p

            non_lp_wsol = p_info.non_lp_fees_wsol if p_info else 0
            non_lp_target = p_info.non_lp_fees_target if p_info else 0
            amm_cfg = get_amm_config(p_info.amm_config if p_info else (obs["amm_config"] if "amm_config" in obs.keys() else None))
            trade_fee_rate = amm_cfg.trade_fee_rate
            protocol_fee_rate = amm_cfg.protocol_fee_rate
            fund_fee_rate = amm_cfg.fund_fee_rate
            creator_fee_rate = amm_cfg.creator_fee_rate
            enable_creator_fee = p_info.enable_creator_fee if p_info else bool(obs["enable_creator_fee"] if "enable_creator_fee" in obs.keys() else False)

            eff_wsol = compute_effective_reserves(current_reserve, non_lp_wsol) if current_reserve is not None else None
            eff_target = compute_effective_reserves(target_reserve, non_lp_target) if target_reserve is not None else None
            k_raw = calculate_k(eff_wsol, eff_target) if (eff_wsol is not None and eff_target is not None) else None

            # Local sell calculation for q target tokens
            local_sell_out: int | None = None
            if eff_wsol is not None and eff_target is not None and q > 0:
                sell_res = cpmm_swap_base_input(
                    reserve_in=eff_target,
                    reserve_out=eff_wsol,
                    amount_in=q,
                    trade_fee_rate=trade_fee_rate,
                    protocol_fee_rate=protocol_fee_rate,
                    fund_fee_rate=fund_fee_rate,
                    creator_fee_rate=creator_fee_rate,
                    enable_creator_fee=enable_creator_fee,
                )
                local_sell_out = sell_res.amount_out

            quote_divergence_bps = calculate_quote_divergence_bps(local_sell_out, sell_quote.out_amount)

            rt_m = calculate_round_trip_and_price_impact(
                reserve_wsol=eff_wsol,
                reserve_target=eff_target,
                trade_fee_rate=trade_fee_rate,
                protocol_fee_rate=protocol_fee_rate,
                fund_fee_rate=fund_fee_rate,
                creator_fee_rate=creator_fee_rate,
                enable_creator_fee=enable_creator_fee,
            ) if (eff_wsol is not None and eff_target is not None) else RoundTripMetrics()

            final_status_str = quote_status_str

            raw_payload = json.dumps(
                {
                    "observation_id": obs_id,
                    "check_id": cid,
                    "due_at": check["due_at"],
                    "taken_at": taken_at,
                    "fixed_q": q,
                    "quote_status": final_status_str,
                    "jupiter_quote_status": quote_status_str,
                    "out_amount": out_amt,
                    "wsol_reserve": current_reserve,
                    "target_reserve": target_reserve,
                    "effective_wsol": eff_wsol,
                    "effective_target": eff_target,
                    "k_raw": k_raw,
                    "local_sell_out": local_sell_out,
                    "quote_divergence_bps": quote_divergence_bps,
                    "sell_quote_raw": sell_quote.raw,
                    "sell_quote_error": sell_quote.error,
                    "http_status": sell_quote.http_status,
                    "latency_s": sell_quote.latency_s,
                    "limiter_wait_s": sell_quote.limiter_wait_s,
                    "vault_error": vault_error,
                    "vault_context_slot": v_lookup.context_slot if v_lookup else None,
                    "vault_batch_raw_ref": v_lookup.batch_raw_ref if v_lookup else None,
                    "vault_rpc_request_started_at": v_lookup.vault_rpc_request_started_at if v_lookup else None,
                    "vault_rpc_received_at": v_lookup.vault_rpc_received_at if v_lookup else None,
                },
                ensure_ascii=False,
            )
            raw_ref = save_raw(raw_dir, "observation", raw_payload, taken_at)

            db.record_snapshot(
                conn,
                cid,
                taken_at,
                current_reserve,
                final_status_str,
                raw_ref,
                target_reserve_raw=target_reserve,
                effective_wsol_raw=eff_wsol,
                effective_target_raw=eff_target,
                k_raw=k_raw,
                jup_out_amount=out_amt,
                local_sell_out_raw=local_sell_out,
                quote_divergence_bps=quote_divergence_bps,
                rt_001_bps=rt_m.rt_001_bps,
                rt_01_bps=rt_m.rt_01_bps,
                rt_1_bps=rt_m.rt_1_bps,
                rt_5_bps=rt_m.rt_5_bps,
                pi_001_bps=rt_m.pi_001_bps,
                pi_01_bps=rt_m.pi_01_bps,
                pi_1_bps=rt_m.pi_1_bps,
                pi_5_bps=rt_m.pi_5_bps,
                vault_rpc_request_started_at=v_lookup.vault_rpc_request_started_at if v_lookup else None,
                vault_rpc_received_at=v_lookup.vault_rpc_received_at if v_lookup else None,
            )
            checks_executed += 1

            sim_cfg = cfg.get("simulation", {}).get("simulation") or cfg.get("simulation") or cfg.get("scope", {}).get("simulation") or {}
            if sim_cfg.get("enabled") and rpc_client is not None and current_reserve is not None:
                base_res = int(obs["baseline_raw"])
                if base_res > 0 and current_reserve <= base_res * 0.5:
                    already_sim = conn.execute(
                        "SELECT 1 FROM simulations WHERE observation_id=? AND trigger_reason LIKE 'anomaly%'",
                        (obs_id,),
                    ).fetchone()
                    if not already_sim:
                        anomaly_sim_queue.append({
                            "oid": obs_id,
                            "check_id": cid,
                            "pool": obs["pool"],
                            "mint": obs["mint"],
                            "wsol_vault": wsol_vault,
                            "target_vault": obs["target_vault"] if "target_vault" in obs.keys() else None,
                            "q_amount": q,
                        })

    # 2.5 Run queued simulations strictly in limiter slack after all baseline snapshots and due checks are recorded
    sim_cfg = cfg.get("simulation", {}).get("simulation") or cfg.get("simulation") or cfg.get("scope", {}).get("simulation") or {}
    if sim_cfg.get("enabled") and rpc_client is not None:
        run_both = bool(sim_cfg.get("run_both_variants", True))
        payer = sim_cfg.get("fallback_payer_pubkey")
        buy_lamports = int(sim_cfg.get("buy_lamports", 10_000_000))

        for item in promotion_sim_queue:
            now_sim = float(now_func())
            if not check_daily_limit(conn, day_str, "jupiter", cfg, now_sim):
                break
            if not check_daily_limit(conn, day_str, "helius_rpc", cfg, now_sim):
                break
            run_promotion_simulations(
                rpc_client=rpc_client,
                jupiter_client=jupiter_client,
                pool=item["pool"],
                mint=item["mint"],
                wsol_vault=item["wsol_vault"],
                target_vault=item["target_vault"],
                sell_amount=item["q_amount"],
                fallback_payer_pubkey=payer,
                buy_lamports=buy_lamports,
                run_both=run_both,
                conn=conn,
                raw_dir=raw_dir,
                observation_id=item["oid"],
                check_id=item["check_id"],
                now_func=now_func,
            )
            db.increment_usage(conn, day_str, "jupiter", 2 if run_both else 1)
            db.increment_usage(conn, day_str, "helius_rpc", 4)

        for item in anomaly_sim_queue:
            now_sim = float(now_func())
            if not check_daily_limit(conn, day_str, "jupiter", cfg, now_sim):
                break
            if not check_daily_limit(conn, day_str, "helius_rpc", cfg, now_sim):
                break
            run_sell_simulation_with_fallback(
                rpc_client=rpc_client,
                jupiter_client=jupiter_client,
                pool=item["pool"],
                mint=item["mint"],
                wsol_vault=item["wsol_vault"],
                target_vault=item["target_vault"],
                sell_amount=item["q_amount"],
                fallback_payer_pubkey=payer,
                buy_lamports=buy_lamports,
                trigger_reason="anomaly_reserve_drop",
                conn=conn,
                raw_dir=raw_dir,
                observation_id=item["oid"],
                check_id=item["check_id"],
                now_func=now_func,
            )
            db.increment_usage(conn, day_str, "jupiter", 2)
            db.increment_usage(conn, day_str, "helius_rpc", 4)

    # 3. Evaluate labels for closed observations
    now_end = float(now_func())
    closed_obs = conn.execute(
        "SELECT id, started_at, horizon_s FROM observations WHERE started_at + horizon_s + ? <= ?",
        (tolerance_s, now_end),
    ).fetchall()
    evaluated = 0
    for o in closed_obs:
        oid = o["id"]
        already_evaluated = conn.execute("SELECT 1 FROM label_results WHERE observation_id=?", (oid,)).fetchone()
        if not already_evaluated:
            labels.evaluate(conn, oid, cfg["labels"], as_of=now_end)
            evaluated += 1

    return {
        "promoted": promoted,
        "checks_executed": checks_executed,
        "missed_marked": missed_marked,
        "evaluated": evaluated,
        "gaps_closed": gaps_closed,
        "helius_limit_ok": helius_ok,
        "jupiter_limit_ok": jupiter_ok,
    }



def run_loop(
    conn,
    raw_dir: Path,
    cfg: dict,
    jupiter_client: JupiterClient,
    rpc_client=None,
    max_ticks: int = 1,
    sleep_interval: float = 1.0,
    now_func=time.time,
    sleep_func=time.sleep,
    vault_balances_map: dict[str, int] | None = None,
    default_wsol_vault_map: dict[str, str] | None = None,
    install_signal_handlers: bool = True,
) -> dict:
    """Execute observation ticks with graceful Ctrl+C / SIGTERM handling and source_gaps recording."""
    stop_requested = False
    prev_sigint = None
    prev_sigterm = None

    def _handle_signal(signum, frame):
        nonlocal stop_requested
        stop_requested = True

    if install_signal_handlers:
        try:
            prev_sigint = signal.signal(signal.SIGINT, _handle_signal)
            prev_sigterm = signal.signal(signal.SIGTERM, _handle_signal)
        except ValueError:
            # Not in main thread
            install_signal_handlers = False

    ticks = 0
    total_promoted = 0
    total_checks = 0
    total_missed = 0
    total_evaluated = 0
    interrupted = False

    try:
        while ticks < max_ticks:
            if stop_requested:
                interrupted = True
                db.record_gap_start(conn, source="collector", start=float(now_func()), reason="interrupted")
                break

            res = run_observation_step(
                conn=conn,
                raw_dir=raw_dir,
                cfg=cfg,
                jupiter_client=jupiter_client,
                rpc_client=rpc_client,
                now_func=now_func,
                vault_balances_map=vault_balances_map,
                default_wsol_vault_map=default_wsol_vault_map,
            )
            ticks += 1
            total_promoted += res["promoted"]
            total_checks += res["checks_executed"]
            total_missed += res["missed_marked"]
            total_evaluated += res["evaluated"]
            print(
                f"[RUN tick {ticks}/{max_ticks}] promoted={res['promoted']} "
                f"checks_executed={res['checks_executed']} missed_marked={res['missed_marked']} "
                f"evaluated={res['evaluated']}"
            )

            if stop_requested:
                interrupted = True
                db.record_gap_start(conn, source="collector", start=float(now_func()), reason="interrupted")
                break

            if ticks < max_ticks:
                sleep_func(sleep_interval)
                if stop_requested:
                    interrupted = True
                    db.record_gap_start(conn, source="collector", start=float(now_func()), reason="interrupted")
                    break
    except KeyboardInterrupt:
        interrupted = True
        db.record_gap_start(conn, source="collector", start=float(now_func()), reason="interrupted")
        print("\n[RUN] Interrupted (Ctrl+C). Recorded open gap in source_gaps and shutting down cleanly.")
    finally:
        if install_signal_handlers:
            if prev_sigint is not None:
                signal.signal(signal.SIGINT, prev_sigint)
            if prev_sigterm is not None:
                signal.signal(signal.SIGTERM, prev_sigterm)

    return {
        "ticks": ticks,
        "promoted": total_promoted,
        "checks_executed": total_checks,
        "missed_marked": total_missed,
        "evaluated": total_evaluated,
        "interrupted": interrupted,
    }

