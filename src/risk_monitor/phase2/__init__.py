"""Phase 2 Real-Time Raydium CPMM Monitor (strictly read-only / alert-only).

Completely isolated from the scientific cohort collector (`scripts/run_cohort4_collector.py`)
and `data/monitor.sqlite3`. Never holds wallets, private keys, signing, or trade execution.
"""

from .alerts import SafeConsoleWriter
from .config import Phase2Config, load_phase2_config

__all__ = ["Phase2Config", "SafeConsoleWriter", "load_phase2_config"]
