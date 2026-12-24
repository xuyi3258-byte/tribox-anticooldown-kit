#!/usr/bin/env python3
"""Turnkey keeper entry point (shadow by default).

    python3 examples/keeper_main.py --init        # generate config + .env
    python3 examples/keeper_main.py --check       # read-only verify
    python3 examples/keeper_main.py               # shadow loop (safe)
    python3 examples/keeper_main.py --once        # one shadow tick
    python3 examples/keeper_main.py --execute     # actually act

Fill config.json (machines/timings) and .env (secrets) after --init.
Nothing executes unless --execute is passed explicitly.
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from runtime import KeeperRunner, check_adapter, feasibility_from_config  # noqa: E402
from scheduler import load_config  # noqa: E402


def _load_env_file(path: Path) -> None:
    if not path.exists():
        return
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, value = line.partition("=")
        key = key.strip()
        if key and key not in os.environ:
            os.environ[key] = value.strip().strip('"').strip("'")


def build_adapter(cfg: dict):
    platform = cfg.get("platform") or {}
    if platform.get("type", "instabox") == "generic_http":
        from generic_http_adapter import GenericHttpAdapter
        pcfg = {k: v for k, v in platform.items()
                if k not in ("type", "api_base_env")}
        if not pcfg.get("base_url") and platform.get("api_base_env"):
            pcfg["base_url"] = os.environ.get(platform["api_base_env"], "")
        paths = dict(pcfg.get("paths") or {})
        if "state" in paths and "get_state" not in paths:
            paths["get_state"] = paths.pop("state")
            pcfg["paths"] = paths
        return GenericHttpAdapter.from_config(pcfg)
    from instabox_adapter import adapter_from_env
    return adapter_from_env()


def cmd_init(args) -> int:
    config_path, env_path = Path(args.config), Path(args.env_file)
    if config_path.exists() and not args.force:
        print(f"{config_path} exists; pass --force to overwrite")
        return 1
    n = max(2, min(5, args.machines))
    labels = ["A", "B", "C", "D", "E"][:n]
    machines = [{
        "id": f"machine-{label.lower()}", "role": "service",
        "account": label,
        "base_url": f"https://machine-{label.lower()}.example.com",
    } for label in labels]
    if args.coordinator:
        machines.append({"id": "machine-coordinator", "role": "coordinator",
                         "account": "COORD",
                         "base_url": "https://coordinator.example.com"})
    cfg = {
        "_comment": "Replace placeholders. Secrets ONLY in .env, never here.",
        "platform": {"type": args.platform},
        "machines": machines,
        # Completeness contract: load_config refuses a node list
        # missing one of these instead of running degraded.
        "expected_machine_ids": [m["id"] for m in machines],
        "shift_minutes": 180, "run_cap_minutes": 120,
        "idle_pause_minutes": 30, "cooldown_minutes": 60,
        "prewarm_minutes": 5,
        "pad_skip": {"pad_minutes": 15, "guard_minutes": 45},
        "rotation": {"anchor_epoch": int(time.time())},
        "keeper": {"fail_closed": True, "tick_seconds": 60,
                   "suspend_after_minutes": 5, "api_timeout_seconds": 10},
        "sentinel": {"enabled": False,
                     "base_url": "https://sentinel.example.com",
                     "token_env": "SENTINEL_TOKEN"},
        "entry": {"target_file": "", "webhook_url": "",
                  "token_env": "ENTRY_TOKEN"},
    }
    if args.platform == "generic_http":
        cfg["platform"].update({
            "api_base_env": "PLATFORM_API_BASE",
            "api_key_env": "PLATFORM_API_KEY",
            "auth_header": "Authorization", "auth_prefix": "Bearer ",
            "paths": {"get_state": "/machines/{machine_id}",
                      "resume": "/machines/{machine_id}/resume",
                      "suspend": "/machines/{machine_id}/suspend",
                      "start": "/machines/{machine_id}/start"},
            "state_field": "status",
            "state_map": {"running": "running", "suspended": "suspended",
                          "cooldown": "cooldown", "down": "down"},
        })
    config_path.write_text(json.dumps(cfg, indent=2) + "\n", encoding="utf-8")
    if not env_path.exists() or args.force:
        lines = ["# Secrets only. chmod 600 this file. Never commit it."]
        if args.platform == "generic_http":
            lines += ["PLATFORM_API_BASE=https://api.example.com",
                      "PLATFORM_API_KEY=replace-me"]
        else:
            lines.append("INSTABOX_API_BASE=https://api.example.com")
            for m in machines:
                lines += [f"ACCOUNT_{m['account']}_API_KEY=replace-me",
                          f"ACCOUNT_{m['account']}_MACHINE_ID={m['id']}"]
        lines += ["SENTINEL_TOKEN=replace-me", "ENTRY_TOKEN="]
        env_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
        try:
            env_path.chmod(0o600)
        except OSError:
            pass
    print(f"wrote {config_path} and {env_path}")
    print("next: 1) edit machine ids/base_urls in config  "
          "2) fill real keys in .env  "
          "3) python3 examples/keeper_main.py --check")
    return 0


def cmd_generate_sentinel(args) -> int:
    cfg = load_config(args.config, allow_placeholders=True)
    machines_js = json.dumps(cfg["sentinel_machines"], indent=2)
    out = Path(args.generate_sentinel)
    out.write_text(
        "# Generated from config.json -- regenerate after config changes.\n"
        "# Deploy: examples/deploy/deploy-sentinel.sh (probe_only default)\n"
        'name = "tribox-sentinel"\nmain = "sentinel/worker.js"\n'
        'compatibility_date = "2024-11-01"\n\n[triggers]\n'
        'crons = ["*/5 * * * *"]\n\n[vars]\nSENTINEL_MODE = "probe_only"\n'
        f"SENTINEL_MACHINES_JSON = '''{machines_js}'''\n\n"
        "[[kv_namespaces]]\nbinding = \"SENTINEL_KV\"\n"
        'id = "<your-kv-namespace-id>"\n', encoding="utf-8")
    print(f"wrote {out}; set KV id, then: wrangler secret put SENTINEL_TOKEN"
          " && wrangler deploy")
    return 0


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="tribox keeper (shadow default)")
    ap.add_argument("--config", default="config.json")
    ap.add_argument("--env-file", default=".env")
    ap.add_argument("--state-dir", default=".keeper-state")
    ap.add_argument("--init", action="store_true", help="generate config+.env")
    ap.add_argument("--machines", type=int, default=3)
    ap.add_argument("--coordinator", action="store_true")
    ap.add_argument("--platform", choices=["instabox", "generic_http"],
                    default="instabox")
    ap.add_argument("--force", action="store_true")
    ap.add_argument("--check", action="store_true",
                    help="read-only adapter verification, exits after")
    ap.add_argument("--once", action="store_true", help="single tick")
    ap.add_argument("--execute", action="store_true",
                    help="actually resume/suspend; default shadow")
    ap.add_argument("--interval", type=float,
                    help="tick seconds (default config keeper.tick_seconds)")
    ap.add_argument("--generate-sentinel", metavar="PATH",
                    help="write wrangler.toml derived from config")
    args = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s %(levelname)s %(message)s")
    if args.init:
        return cmd_init(args)
    if args.generate_sentinel:
        return cmd_generate_sentinel(args)
    _load_env_file(Path(args.env_file))
    try:
        cfg = load_config(args.config)
    except (OSError, ValueError) as exc:
        print(f"config error: {exc}\n"
              "run --init first, then replace every placeholder",
              file=sys.stderr)
        return 2
    feas = feasibility_from_config(cfg)
    if not feas["feasible"]:
        print("WARNING rotation parameters infeasible: "
              + "; ".join(feas["problems"]), file=sys.stderr)
    try:
        adapter = build_adapter(cfg)
    except Exception as exc:
        print(f"adapter config error: {exc}\ncheck .env secrets/base URL",
              file=sys.stderr)
        return 2
    if args.check:
        result = check_adapter(cfg, adapter)
        print(json.dumps(result, indent=2, ensure_ascii=False))
        print("check OK (read-only)" if result["ok"] else
              "check FAILED: fix keys/ids/base URL; nothing was touched")
        return 0 if result["ok"] else 1
    runner = KeeperRunner(cfg, adapter, state_dir=args.state_dir,
                          execute=args.execute)
    print(f"keeper {'EXECUTE' if args.execute else 'SHADOW'} mode; "
          f"duty now: {runner.slot().duty_id}")
    if args.once:
        print(json.dumps(runner.tick(), indent=2, ensure_ascii=False,
                         default=str))
        return 0
    interval = args.interval or float(
        (cfg.get("keeper") or {}).get("tick_seconds", 60))
    try:
        runner.run(interval_seconds=interval)
    except KeyboardInterrupt:
        print("stopped")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
