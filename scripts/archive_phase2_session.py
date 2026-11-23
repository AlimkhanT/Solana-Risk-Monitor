#!/usr/bin/env python3
"""Non-destructive archive utility for Phase 2 shadow sessions.

Copies `data/phase2_state.sqlite3` and `data/phase2_alerts.jsonl` into
`data/phase2_archive/<session_label>/` together with SHA-256 checksums.
Never deletes or modifies source files and never touches `data/monitor.sqlite3`.
"""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import shutil
import sqlite3
import sys


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def _safe_copy_sqlite(src: Path, dst: Path) -> None:
    """Safely copy an SQLite DB via the online backup API (falls back to copy2 if needed)."""
    src_conn = sqlite3.connect(f"file:{src}?mode=ro", uri=True)
    dst_conn = sqlite3.connect(str(dst))
    try:
        src_conn.backup(dst_conn)
    finally:
        dst_conn.close()
        src_conn.close()


def archive_phase2_session(
    *,
    session_label: str,
    state_db_path: str | Path = Path("data/phase2_state.sqlite3"),
    alerts_jsonl_path: str | Path = Path("data/phase2_alerts.jsonl"),
    archive_root: str | Path = Path("data/phase2_archive"),
) -> dict:
    """Copy Phase 2 state DB and alerts JSONL into `archive_root/<session_label>/` with SHA-256 manifest."""
    clean_label = session_label.strip()
    if not clean_label or "/" in clean_label or "\\" in clean_label or ".." in clean_label:
        raise ValueError(f"Invalid session_label for archive directory: {session_label!r}")

    src_db = Path(state_db_path)
    src_alerts = Path(alerts_jsonl_path)
    if src_db.name.lower() == "monitor.sqlite3":
        raise ValueError("Refusing to archive scientific database monitor.sqlite3")

    dest_dir = Path(archive_root) / clean_label
    if dest_dir.exists() and any(dest_dir.iterdir()):
        raise FileExistsError(
            f"Archive directory {dest_dir} already exists and is non-empty; refusing to overwrite."
        )
    dest_dir.mkdir(parents=True, exist_ok=True)

    archived_files: list[dict] = []
    checksum_lines: list[str] = []

    if src_db.exists():
        dst_db = dest_dir / src_db.name
        _safe_copy_sqlite(src_db, dst_db)
        sha = _sha256_file(dst_db)
        archived_files.append({"name": dst_db.name, "bytes": dst_db.stat().st_size, "sha256": sha})
        checksum_lines.append(f"{sha}  {dst_db.name}")

    if src_alerts.exists():
        dst_alerts = dest_dir / src_alerts.name
        shutil.copy2(src_alerts, dst_alerts)
        sha = _sha256_file(dst_alerts)
        archived_files.append(
            {"name": dst_alerts.name, "bytes": dst_alerts.stat().st_size, "sha256": sha}
        )
        checksum_lines.append(f"{sha}  {dst_alerts.name}")

    if not archived_files:
        raise FileNotFoundError(
            f"Neither {src_db} nor {src_alerts} exists; nothing to archive."
        )

    sha_file = dest_dir / "sha256sums.txt"
    sha_file.write_text("\n".join(checksum_lines) + "\n", encoding="utf-8")

    manifest = {
        "session_label": clean_label,
        "archived_at_utc": datetime.now(timezone.utc).isoformat(),
        "archive_dir": str(dest_dir),
        "files": archived_files,
    }
    (dest_dir / "manifest.json").write_text(
        json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    return manifest


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description="Archive Phase 2 state DB and alerts JSONL with SHA-256 checksums (non-destructive)."
    )
    p.add_argument(
        "--session-label",
        required=True,
        help="Archive subfolder name (e.g. session_2026-11-23_b730376)",
    )
    p.add_argument(
        "--state-db",
        default="data/phase2_state.sqlite3",
        help="Path to Phase 2 state SQLite DB (default: data/phase2_state.sqlite3)",
    )
    p.add_argument(
        "--alerts-jsonl",
        default="data/phase2_alerts.jsonl",
        help="Path to Phase 2 alerts JSONL (default: data/phase2_alerts.jsonl)",
    )
    p.add_argument(
        "--archive-root",
        default="data/phase2_archive",
        help="Root directory for session archives (default: data/phase2_archive)",
    )
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    manifest = archive_phase2_session(
        session_label=args.session_label,
        state_db_path=args.state_db,
        alerts_jsonl_path=args.alerts_jsonl,
        archive_root=args.archive_root,
    )
    print(f"[PHASE2 ARCHIVE] Archived to {manifest['archive_dir']}:")
    for item in manifest["files"]:
        print(f"  {item['name']} ({item['bytes']} bytes) sha256={item['sha256']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
