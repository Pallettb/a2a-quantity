#!/usr/bin/env python3
"""Unified entrypoint for running *one PM2 process* that spawns internal workers.

PM2 example (single app, merged logs):
  script: /root/A2A-Project/A2A-Project/bin/python
  interpreter: none
  args: -m src.main
  env:
    WORKER_ROLE: scanner_multi

This keeps PM2 showing ONE process while still running many concurrent SP-API
workers internally.
"""

from __future__ import annotations

import os
import signal
import subprocess
import sys
import time
from dataclasses import dataclass
from typing import List


@dataclass
class ChildSpec:
    name: str
    argv: List[str]
    env_overrides: dict


def _parse_suffixes() -> List[str]:
    """Profiles to spawn.

    Default: A..J (10 profiles)
    Override:
      SPAPI_PROFILE_SUFFIXES=ABCDEFGHIJ
      SPAPI_PROFILE_SUFFIXES=A,B,C
    """
    raw = (os.getenv("SPAPI_PROFILE_SUFFIXES") or "ABCDEFGHIJ").strip().upper()
    raw = raw.replace(",", " ")
    parts = [p for p in raw.split() if p]
    if len(parts) == 1 and parts[0].isalpha() and len(parts[0]) > 1:
        return list(parts[0])
    return parts or list("ABCDEFGHIJ")


def _truthy(name: str, default: bool) -> bool:
    v = os.getenv(name)
    if v is None:
        return default
    return v.strip().lower() in {"1", "true", "yes", "on", "y"}


def _spawn_children(children: List[ChildSpec]):
    procs: List[subprocess.Popen] = []
    alive = True

    def terminate_all():
        nonlocal alive
        if not alive:
            return
        alive = False
        for p in procs:
            try:
                if p.poll() is None:
                    p.terminate()
            except Exception:
                pass
        deadline = time.time() + 15
        while time.time() < deadline:
            if all(p.poll() is not None for p in procs):
                return
            time.sleep(0.2)
        for p in procs:
            try:
                if p.poll() is None:
                    p.kill()
            except Exception:
                pass

    signal.signal(signal.SIGTERM, lambda *_: terminate_all())
    signal.signal(signal.SIGINT, lambda *_: terminate_all())

    base_env = os.environ.copy()

    # Start children
    for c in children:
        env = base_env.copy()
        env.update({k: str(v) for k, v in (c.env_overrides or {}).items() if v is not None})

        # IMPORTANT: don't redirect stdout/stderr so PM2 merge_logs captures everything together.
        p = subprocess.Popen(c.argv, env=env)
        procs.append(p)
        print(f"[scanner_multi] started {c.name} pid={p.pid}", flush=True)

    # Simple watchdog: if a child exits, restart it.
    try:
        while alive:
            for idx, p in enumerate(procs):
                code = p.poll()
                if code is None:
                    continue
                c = children[idx]
                print(f"[scanner_multi] {c.name} exited code={code}; restarting in 2s", flush=True)
                time.sleep(2)
                if not alive:
                    break
                env = base_env.copy()
                env.update({k: str(v) for k, v in (c.env_overrides or {}).items() if v is not None})
                procs[idx] = subprocess.Popen(c.argv, env=env)
                print(f"[scanner_multi] restarted {c.name} pid={procs[idx].pid}", flush=True)
            time.sleep(1)
    finally:
        terminate_all()


def run_scanner_multi():
    suffixes = _parse_suffixes()

    offers_enabled = _truthy("OFFERS_ENABLED", True)
    fees_enabled = _truthy("FEES_ENABLED", False)

    # Optional: reserve last N offers workers for rechecks only
    try:
        recheck_workers = int(os.getenv("OFFERS_RECHECK_WORKERS") or "0")
    except Exception:
        recheck_workers = 0

    py = sys.executable

    children: List[ChildSpec] = []

    if offers_enabled:
        # Build modes first so we can assign lane-specific shard indices (scan lane vs recheck lane)
        offer_specs = []  # (suffix, mode)
        for i, suf in enumerate(suffixes):
            mode = "mixed"
            if recheck_workers > 0 and i >= max(0, len(suffixes) - recheck_workers):
                mode = "recheck_only"
            offer_specs.append((suf, mode))

        scan_suffixes = [s for s, m in offer_specs if m in {"mixed", "scan_only"}]
        recheck_suffixes_lane = [s for s, m in offer_specs if m in {"mixed", "recheck_only"}]

        scan_index_map = {suf: idx for idx, suf in enumerate(scan_suffixes)}
        recheck_index_map = {suf: idx for idx, suf in enumerate(recheck_suffixes_lane)}

        for suf, mode in offer_specs:
            children.append(
                ChildSpec(
                    name=f"offers[{suf}]",
                    argv=[py, "workers/spapi_offers_scanner.py"],
                    env_overrides={
                        "SPAPI_PROFILE_SUFFIX": suf,
                        "OFFERS_QUEUE_MODE": mode,
                        "SPAPI_SCAN_SHARD_INDEX": scan_index_map.get(suf),
                        "SPAPI_SCAN_SHARD_TOTAL": len(scan_suffixes) if scan_suffixes else None,
                        "SPAPI_RECHECK_SHARD_INDEX": recheck_index_map.get(suf),
                        "SPAPI_RECHECK_SHARD_TOTAL": len(recheck_suffixes_lane) if recheck_suffixes_lane else None,
                        "PYTHONUNBUFFERED": "1",
                    },
                )
            )

    if fees_enabled:
        children.append(
            ChildSpec(
                name="fees",
                argv=[py, "workers/spapi_fees_scanner.py"],
                env_overrides={
                    "PYTHONUNBUFFERED": "1",
                },
            )
        )

    if not children:
        raise SystemExit("scanner_multi: nothing enabled (set OFFERS_ENABLED=1)")

    print(
        f"[scanner_multi] launching children offers_enabled={offers_enabled} fees_enabled={fees_enabled} "
        f"suffixes={''.join(suffixes)} recheck_workers={recheck_workers}",
        flush=True,
    )

    _spawn_children(children)


def main():
    role = (os.getenv("WORKER_ROLE") or "").strip().lower()
    if role in {"scanner_multi", "multi", "scanner"}:
        run_scanner_multi()
        return

    print(
        "Set WORKER_ROLE=scanner_multi to spawn internal workers.\n"
        "Optional env:\n"
        "  SPAPI_PROFILE_SUFFIXES=ABCDEFGHIJ\n"
        "  OFFERS_ENABLED=1\n"
        "  FEES_ENABLED=1  (run SP-API fee worker using Keepa avg90 as sell price)\n"
        "  OFFERS_RECHECK_WORKERS=0\n",
        flush=True,
    )
    raise SystemExit(2)


if __name__ == "__main__":
    main()
