#!/usr/bin/env python3
"""
Post Fiat Discovery Protocol — Producer Registration CLI

Registers a producer with a running registry server and optionally
maintains periodic heartbeat pings to preserve liveness grade.

Usage:
    # Register from a config file
    python3 register_producer.py --config producer.json --registry http://localhost:8090

    # Register and start heartbeat loop
    python3 register_producer.py --config producer.json --registry http://localhost:8090 --heartbeat

    # Send a single heartbeat
    python3 register_producer.py --heartbeat-only --producer-id my-producer --registry http://localhost:8090

    # Validate config without registering
    python3 register_producer.py --config producer.json --validate-only
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
from datetime import datetime, timezone
from urllib.request import Request, urlopen
from urllib.error import URLError, HTTPError

# Import validation from registry_server
_dir = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, _dir)
from registry_server import Registry, VALID_CAPABILITIES, VALID_REGISTRARS


# ---------------------------------------------------------------------------
# HTTP helpers
# ---------------------------------------------------------------------------

def _post_json(url: str, data: dict, timeout: int = 30) -> tuple[int, dict]:
    """POST JSON to a URL. Returns (status_code, response_dict)."""
    body = json.dumps(data).encode("utf-8")
    req = Request(url, data=body, method="POST")
    req.add_header("Content-Type", "application/json")
    try:
        with urlopen(req, timeout=timeout) as resp:
            return resp.status, json.loads(resp.read())
    except HTTPError as e:
        try:
            return e.code, json.loads(e.read())
        except Exception:
            return e.code, {"error": str(e)}
    except URLError as e:
        return 0, {"error": f"Connection failed: {e.reason}"}


def _get_json(url: str, timeout: int = 30) -> tuple[int, dict]:
    """GET JSON from a URL."""
    req = Request(url)
    try:
        with urlopen(req, timeout=timeout) as resp:
            return resp.status, json.loads(resp.read())
    except HTTPError as e:
        try:
            return e.code, json.loads(e.read())
        except Exception:
            return e.code, {"error": str(e)}
    except URLError as e:
        return 0, {"error": f"Connection failed: {e.reason}"}


# ---------------------------------------------------------------------------
# Config builder
# ---------------------------------------------------------------------------

def build_producer_entry(config: dict) -> dict:
    """Build a valid producer entry from a config file.

    The config can be a full producer_entry or a simplified config
    with just the key fields. Missing fields are filled with defaults.
    """
    now = datetime.now(timezone.utc).isoformat()

    entry = {
        "producer_id": config.get("producer_id", ""),
        "display_name": config.get("display_name",
                                   config.get("producer_id", "")),
        "description": config.get("description", ""),
        "endpoint_url": config.get("endpoint_url"),
        "repository_url": config.get("repository_url"),
        "capabilities": config.get("capabilities", []),
        "symbol_coverage": config.get("symbol_coverage", {
            "symbols": [],
            "symbol_count": 0,
        }),
        "reputation_summary": config.get("reputation_summary", {
            "score": 0.0,
            "grade": "F",
            "accuracy": 0.0,
            "n_resolved": 0,
        }),
        "supported_protocols": config.get("supported_protocols", {
            "signal_schema": "1.0.0",
        }),
        "liveness": config.get("liveness", {
            "heartbeat_interval_seconds": 900,
        }),
        "registration": config.get("registration", {
            "registered_at": now,
            "registrar": "self_attestation",
            "registration_version": 1,
        }),
    }

    # Optional fields
    if "proof_summary" in config:
        entry["proof_summary"] = config["proof_summary"]
    if "trust_snapshot" in config:
        entry["trust_snapshot"] = config["trust_snapshot"]

    # Ensure symbol_count matches
    sc = entry["symbol_coverage"]
    if "symbol_count" not in sc:
        sc["symbol_count"] = len(sc.get("symbols", []))

    return entry


def validate_config(config: dict) -> list[str]:
    """Validate a producer config. Returns list of error messages."""
    entry = build_producer_entry(config)
    registry = Registry.__new__(Registry)
    registry._entry_schema = None
    registry._lock = __import__("threading").RLock()
    return registry.validate_entry(entry)


# ---------------------------------------------------------------------------
# Registration
# ---------------------------------------------------------------------------

def register(config: dict, registry_url: str) -> tuple[bool, dict]:
    """Register a producer with the registry server."""
    entry = build_producer_entry(config)
    url = f"{registry_url.rstrip('/')}/register"
    status, resp = _post_json(url, entry)

    if status == 201:
        return True, resp
    else:
        return False, resp


# ---------------------------------------------------------------------------
# Heartbeat
# ---------------------------------------------------------------------------

def send_heartbeat(producer_id: str, registry_url: str,
                   reputation_summary: dict = None,
                   proof_summary: dict = None) -> tuple[bool, dict]:
    """Send a single heartbeat to the registry."""
    url = f"{registry_url.rstrip('/')}/heartbeat"
    payload = {
        "producer_id": producer_id,
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }
    if reputation_summary:
        payload["reputation_summary"] = reputation_summary
    if proof_summary:
        payload["proof_summary"] = proof_summary

    status, resp = _post_json(url, payload)
    return status == 200, resp


def heartbeat_loop(producer_id: str, registry_url: str,
                   interval: int = 900,
                   proof_surface_path: str = None):
    """Run a heartbeat loop that pings the registry periodically.

    If proof_surface_path is provided, reads updated reputation/proof
    data from it on each heartbeat to keep the registry entry current.
    """
    print(f"Starting heartbeat loop for '{producer_id}' "
          f"every {interval}s to {registry_url}")

    while True:
        rep_summary = None
        proof_summary = None

        # Optionally refresh from proof surface
        if proof_surface_path and os.path.exists(proof_surface_path):
            try:
                with open(proof_surface_path) as f:
                    proof = json.load(f)
                # Extract reputation summary
                rep = proof.get("reputation", {})
                if rep:
                    rep_summary = {
                        "score": rep.get("score", 0),
                        "grade": rep.get("grade", "F"),
                        "accuracy": proof.get("snapshot", {}).get(
                            "overall", {}).get("accuracy", {}).get("point", 0),
                        "n_resolved": proof.get("snapshot", {}).get(
                            "signal_summary", {}).get("total_resolved", 0),
                    }
                    last_res = proof.get("freshness", {}).get(
                        "last_resolved_at")
                    if last_res:
                        rep_summary["last_resolved_at"] = last_res

                # Extract proof summary
                freshness = proof.get("freshness", {})
                drift = proof.get("drift", {})
                if freshness or drift:
                    proof_summary = {
                        "freshness_grade": freshness.get(
                            "freshness_grade", "UNKNOWN"),
                        "drift_status": drift.get(
                            "drift_status", "UNKNOWN"),
                    }
                    if freshness.get("last_update_at"):
                        proof_summary["last_update_at"] = (
                            freshness["last_update_at"])
            except (json.JSONDecodeError, OSError) as e:
                print(f"Warning: could not read proof surface: {e}")

        ok, resp = send_heartbeat(producer_id, registry_url,
                                  rep_summary, proof_summary)
        ts = datetime.now(timezone.utc).strftime("%H:%M:%S")
        if ok:
            grade = resp.get("producer", {}).get("liveness", {}).get(
                "liveness_grade", "?")
            print(f"[{ts}] Heartbeat OK — liveness: {grade}")
        else:
            print(f"[{ts}] Heartbeat FAILED — {resp}")

        time.sleep(interval)


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def main():
    parser = argparse.ArgumentParser(
        description="Post Fiat Discovery Protocol — Producer Registration")
    parser.add_argument("--config", "-c",
                        help="Path to producer config JSON")
    parser.add_argument("--registry", "-r", default="http://localhost:8090",
                        help="Registry server URL (default: http://localhost:8090)")
    parser.add_argument("--validate-only", action="store_true",
                        help="Validate config without registering")
    parser.add_argument("--heartbeat", action="store_true",
                        help="Start heartbeat loop after registration")
    parser.add_argument("--heartbeat-only", action="store_true",
                        help="Send a single heartbeat (no registration)")
    parser.add_argument("--heartbeat-loop", action="store_true",
                        help="Run continuous heartbeat loop")
    parser.add_argument("--producer-id",
                        help="Producer ID (for heartbeat-only mode)")
    parser.add_argument("--interval", type=int, default=900,
                        help="Heartbeat interval in seconds (default: 900)")
    parser.add_argument("--proof-surface",
                        help="Path to proof surface JSON for heartbeat updates")
    parser.add_argument("--json", action="store_true",
                        help="Output JSON")

    args = parser.parse_args()

    # Validate-only mode
    if args.validate_only:
        if not args.config:
            print("Error: --config required for validation", file=sys.stderr)
            sys.exit(1)
        with open(args.config) as f:
            config = json.load(f)
        errors = validate_config(config)
        if errors:
            if args.json:
                print(json.dumps({"valid": False, "errors": errors}, indent=2))
            else:
                print("INVALID:")
                for e in errors:
                    print(f"  - {e}")
            sys.exit(1)
        else:
            if args.json:
                print(json.dumps({"valid": True, "errors": []}, indent=2))
            else:
                print("VALID")
            sys.exit(0)

    # Heartbeat-only mode
    if args.heartbeat_only:
        pid = args.producer_id
        if not pid:
            print("Error: --producer-id required for heartbeat-only",
                  file=sys.stderr)
            sys.exit(1)
        ok, resp = send_heartbeat(pid, args.registry)
        if args.json:
            print(json.dumps(resp, indent=2))
        elif ok:
            print(f"Heartbeat accepted for '{pid}'")
        else:
            print(f"Heartbeat failed: {resp}", file=sys.stderr)
            sys.exit(1)
        sys.exit(0)

    # Heartbeat loop mode (no registration)
    if args.heartbeat_loop:
        pid = args.producer_id
        if not pid:
            print("Error: --producer-id required for heartbeat-loop",
                  file=sys.stderr)
            sys.exit(1)
        heartbeat_loop(pid, args.registry, args.interval, args.proof_surface)
        sys.exit(0)

    # Registration mode
    if not args.config:
        print("Error: --config required for registration", file=sys.stderr)
        sys.exit(1)

    with open(args.config) as f:
        config = json.load(f)

    # Validate first
    errors = validate_config(config)
    if errors:
        if args.json:
            print(json.dumps({"registered": False, "errors": errors}, indent=2))
        else:
            print("Validation failed:")
            for e in errors:
                print(f"  - {e}")
        sys.exit(1)

    # Register
    ok, resp = register(config, args.registry)
    if args.json:
        print(json.dumps(resp, indent=2))
    elif ok:
        pid = resp.get("producer", {}).get("producer_id", "?")
        print(f"Registered '{pid}' successfully")
    else:
        print(f"Registration failed: {resp}", file=sys.stderr)
        sys.exit(1)

    # Start heartbeat loop if requested
    if ok and (args.heartbeat or args.heartbeat_loop):
        pid = config.get("producer_id", "")
        interval = config.get("liveness", {}).get(
            "heartbeat_interval_seconds", args.interval)
        heartbeat_loop(pid, args.registry, interval, args.proof_surface)


if __name__ == "__main__":
    main()
