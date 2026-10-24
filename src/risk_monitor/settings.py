from pathlib import Path
import os
import yaml


def load(config_dir="config"):
    p = Path(config_dir)
    cfg = {name: yaml.safe_load((p / (name + "_v1.yaml")).read_text())
           for name in ("scope", "sampling", "labels")}
    sim_file = p / "simulation_v1.yaml"
    if sim_file.exists():
        cfg["simulation"] = yaml.safe_load(sim_file.read_text())
    else:
        cfg["simulation"] = {"simulation": {"enabled": False}}
    cfg["data_dir"] = Path(os.getenv("RISK_MONITOR_DATA_DIR", "data"))
    return cfg
