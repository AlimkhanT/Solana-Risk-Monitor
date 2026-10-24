#!/usr/bin/env python3
"""Live RPC Verification of Binary Mint Parser vs jsonParsed (Task 5).

Queries 3 mints (USDC, pilot cohort token #1, PYUSD) with both:
  - getAccountInfo(encoding="base64") -> parsed by risk_monitor.mint.parse_mint_account_result
  - getAccountInfo(encoding="jsonParsed") -> Solana RPC reference parser

Saves raw responses via storage.save_raw, increments usage_counters, and writes
the factual comparison table to docs/mint_verification.md.
Never logs HELIUS_RPC_URL or API keys.
"""

from datetime import datetime, timezone
import json
import os
from pathlib import Path
import sys
import time

import certifi
import httpx

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR / "src") not in sys.path:
    sys.path.insert(0, str(ROOT_DIR / "src"))

from risk_monitor import db
from risk_monitor.mint import parse_mint_account_result
from risk_monitor.settings import load
from risk_monitor.storage import save_raw

VERIFICATION_MINTS = (
    ("USDC (SPL Token)", "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"),
    ("Pilot Pool #1 Token", "35zU2EtU5UZTvetdKhHY1crUaGkzyjSt2MemLnR566BJ"),
    ("PYUSD (Token-2022)", "2b1kV6DkPAnxd5ixfnxCpjxmKwqjjaYmCZfHsFu24GXo"),
)


def fetch_account_info(http_client: httpx.Client, rpc_url: str, mint: str, encoding: str, last_call: list = [0.0]) -> dict:
    """Call getAccountInfo with specified encoding ('base64' or 'jsonParsed') with rate limit."""
    now = time.time()
    elapsed = now - last_call[0]
    if elapsed < 0.5:
        time.sleep(0.5 - elapsed)
    last_call[0] = time.time()

    payload = {
        "jsonrpc": "2.0",
        "id": 1,
        "method": "getAccountInfo",
        "params": [mint, {"encoding": encoding, "commitment": "confirmed"}],
    }
    resp = http_client.post(rpc_url, json=payload, timeout=15)
    resp.raise_for_status()
    body = resp.json()
    if "error" in body:
        raise RuntimeError(f"RPC error for {mint} ({encoding}): {body['error']}")
    return body["result"]


def load_env_file():
    p = Path(".env")
    if p.exists():
        for line in p.read_text().splitlines():
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                k, v = line.split("=", 1)
                k = k.strip()
                v = v.strip().strip("'\"")
                if k not in os.environ:
                    os.environ[k] = v


def main():
    load_env_file()
    rpc_url = os.environ.get("HELIUS_RPC_URL", "").strip()
    if not rpc_url:
        raise RuntimeError("HELIUS_RPC_URL is not set in environment or .env")

    cfg = load("config")
    data_dir: Path = cfg["data_dir"]
    raw_dir = data_dir / "raw"
    conn = db.connect(data_dir / "monitor.sqlite3")

    rows_summary = []
    try:
        with httpx.Client(verify=certifi.where()) as http_client:
            for label, mint in VERIFICATION_MINTS:
                now_ts = time.time()
                res_b64 = fetch_account_info(http_client, rpc_url, mint, "base64")
                save_raw(
                    raw_dir,
                    "mint_verify",
                    json.dumps({"mint": mint, "encoding": "base64", "result": res_b64}, ensure_ascii=False),
                    now_ts,
                )
                day_str = datetime.fromtimestamp(now_ts, timezone.utc).strftime("%Y-%m-%d")
                db.increment_usage(conn, day_str, "helius_rpc", 1)

                now_ts2 = time.time()
                res_jp = fetch_account_info(http_client, rpc_url, mint, "jsonParsed")
                save_raw(
                    raw_dir,
                    "mint_verify",
                    json.dumps({"mint": mint, "encoding": "jsonParsed", "result": res_jp}, ensure_ascii=False),
                    now_ts2,
                )
                db.increment_usage(conn, day_str, "helius_rpc", 1)

                # Save to tests/fixtures/
                slug = label.split()[0].replace("#", "").replace("(", "").replace(")", "").strip()
                fix_dir = ROOT_DIR / "tests" / "fixtures"
                fix_dir.mkdir(parents=True, exist_ok=True)
                (fix_dir / f"mint_{slug}_base64.json").write_text(
                    json.dumps(res_b64, indent=2, ensure_ascii=False), encoding="utf-8"
                )
                (fix_dir / f"mint_{slug}_jsonParsed.json").write_text(
                    json.dumps(res_jp, indent=2, ensure_ascii=False), encoding="utf-8"
                )

                parsed_bin = parse_mint_account_result(res_b64)
                val_jp = res_jp["value"]
                owner_jp = val_jp["owner"]
                info_jp = val_jp["data"]["parsed"]["info"]
                exts_jp = info_jp.get("extensions", [])
                ext_names_jp = [e.get("extension") for e in exts_jp if isinstance(e, dict)]

                # Compare extensions_status:
                # If jsonParsed has extensions -> parsed_bin should be UNCHECKED
                # If jsonParsed has no extensions -> parsed_bin should be NONE
                expected_ext_status = "UNCHECKED" if exts_jp else "NONE"
                ext_status_matches = (parsed_bin.extensions_status == expected_ext_status)

                fields_match = {
                    "owner": parsed_bin.owner == owner_jp,
                    "decimals": parsed_bin.decimals == int(info_jp["decimals"]),
                    "supply": str(parsed_bin.supply) == str(info_jp["supply"]),
                    "is_initialized": parsed_bin.is_initialized == bool(info_jp["isInitialized"]),
                    "mint_authority": parsed_bin.mint_authority == info_jp.get("mintAuthority"),
                    "freeze_authority": parsed_bin.freeze_authority == info_jp.get("freezeAuthority"),
                    "extensions_status": ext_status_matches,
                }
                match_all = (parsed_bin.status == "OK") and all(fields_match.values())

                raw_b64_len = len(
                    __import__("base64").b64decode(res_b64["value"]["data"][0])
                )

                rec = {
                    "label": label,
                    "mint": mint,
                    "raw_len": raw_b64_len,
                    "bin": parsed_bin,
                    "jp_owner": owner_jp,
                    "jp_decimals": int(info_jp["decimals"]),
                    "jp_supply": str(info_jp["supply"]),
                    "jp_is_init": bool(info_jp["isInitialized"]),
                    "jp_mint_auth": info_jp.get("mintAuthority"),
                    "jp_freeze_auth": info_jp.get("freezeAuthority"),
                    "jp_ext_names": ext_names_jp,
                    "expected_ext_status": expected_ext_status,
                    "fields_match": fields_match,
                    "match_all": match_all,
                }
                rows_summary.append(rec)
                verdict = "MATCH" if match_all else "MISMATCH"
                print(
                    f"[{verdict}] {label} ({mint}): len={raw_b64_len} status={parsed_bin.status} "
                    f"std={parsed_bin.token_standard} decimals={parsed_bin.decimals} "
                    f"supply={parsed_bin.supply} ext_status={parsed_bin.extensions_status} "
                    f"ext_types={parsed_bin.extension_types} match_jsonParsed={match_all}"
                )

        # Write results to docs/mint_verification.md
        write_verification_doc(rows_summary)

    finally:
        conn.close()


def write_verification_doc(rows: list[dict]):
    doc_path = ROOT_DIR / "docs" / "mint_verification.md"
    existing_content = doc_path.read_text(encoding="utf-8")
    split_marker = "## 2. Сверка бинарного парсера (`base64`) с `jsonParsed` на живых аккаунтах Mainnet"
    if split_marker in existing_content:
        header = existing_content.split(split_marker)[0] + split_marker + "\n\n"
    else:
        header = existing_content + "\n\n" + split_marker + "\n\n"

    lines = [header]
    lines.append("Сверка выполнена через Helius RPC (Solana Mainnet, `confirmed` commitment, 6 запросов):\n")
    lines.append(
        "| Поле | USDC (Парсер / RPC) | Пул #1 Токен (Парсер / RPC) | PYUSD (Парсер / RPC) |\n"
        "|---|---|---|---|\n"
    )

    labels = ["owner", "decimals", "supply", "is_initialized", "mint_authority", "freeze_authority", "extensions_status"]
    for field in labels:
        row_cells = [f"`{field}`"]
        for r in rows:
            b = r["bin"]
            if field == "owner":
                val_b = b.owner
                val_j = r["jp_owner"]
            elif field == "decimals":
                val_b = b.decimals
                val_j = r["jp_decimals"]
            elif field == "supply":
                val_b = b.supply
                val_j = r["jp_supply"]
            elif field == "is_initialized":
                val_b = b.is_initialized
                val_j = r["jp_is_init"]
            elif field == "mint_authority":
                val_b = b.mint_authority or "None"
                val_j = r["jp_mint_auth"] or "None"
            elif field == "freeze_authority":
                val_b = b.freeze_authority or "None"
                val_j = r["jp_freeze_auth"] or "None"
            elif field == "extensions_status":
                val_b = f"{b.extensions_status} (types={list(b.extension_types)})"
                val_j = f"{r['expected_ext_status']} ({r['jp_ext_names']})"
            match_flag = "✅" if r["fields_match"][field] else "❌"
            row_cells.append(f"{match_flag} `{val_b}` / `{val_j}`")
        lines.append("| " + " | ".join(row_cells) + " |\n")

    lines.append("\n### 2.1. Сводные вердикты по токенам\n\n")
    lines.append("| Токен | Адрес | Размер (байт) | Стандарт | Статус расширений | Вердикт |\n")
    lines.append("|---|---|---:|---|---|---|\n")
    for r in rows:
        b = r["bin"]
        verdict = "MATCH" if r["match_all"] else "MISMATCH"
        lines.append(
            f"| {r['label']} | `{r['mint']}` | {r['raw_len']} | `{b.token_standard}` | "
            f"`{b.extensions_status}` | **{verdict}** |\n"
        )

    lines.append("\n### 2.2. Зафиксированные фикстуры\n\n")
    lines.append("Сырые ответы Solana JSON-RPC сохранены в `tests/fixtures/`:\n")
    for r in rows:
        slug = r["label"].split()[0].replace("#", "").replace("(", "").replace(")", "").strip()
        lines.append(f"- `tests/fixtures/mint_{slug}_base64.json`\n")
        lines.append(f"- `tests/fixtures/mint_{slug}_jsonParsed.json`\n")

    lines.append("\n### 2.3. Расход кредитов Helius\n\n")
    lines.append(f"- Выполнено HTTP-запросов `getAccountInfo`: `{len(rows) * 2}` (`3` mints × 2 кодировки).\n")
    lines.append(f"- Фактический расход кредитов Helius RPC: `{len(rows) * 2}` (1 кредит на запрос `getAccountInfo`).\n")

    doc_path.write_text("".join(lines), encoding="utf-8")


if __name__ == "__main__":
    main()

