#!/usr/bin/env python3
"""
Post Fiat Discovery Protocol — Registry Server

Lightweight HTTP server for producer registration, liveness monitoring,
and consumer discovery queries. Zero external dependencies beyond jsonschema.

Endpoints:
    POST   /register              Register or update a producer
    POST   /heartbeat             Producer liveness heartbeat
    GET    /producers             Discovery query with optional filters
    GET    /producers/{id}        Individual producer detail
    GET    /health                Registry health check
    DELETE /producers/{id}        Remove a producer (admin)

Usage:
    python3 registry_server.py --port 8090 --data registry.json
    python3 registry_server.py --port 8090 --data registry.json --liveness-interval 60
"""
from __future__ import annotations

import argparse
import copy
import json
import os
import re
import sys
import threading
import time
from datetime import datetime, timezone, timedelta
from http.server import HTTPServer, BaseHTTPRequestHandler
from typing import Any, Optional
from urllib.parse import urlparse, parse_qs

try:
    import jsonschema
    from jsonschema import Draft202012Validator
    HAS_JSONSCHEMA = True
except ImportError:
    HAS_JSONSCHEMA = False

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

PROTOCOL_VERSION = "1.0.0"
REGISTRY_VERSION = "1.0.0"

GRADE_ORDER = {"A": 5, "B": 4, "C": 3, "D": 2, "F": 1}
LIVENESS_ORDER = {"ALIVE": 4, "DEGRADED": 3, "UNRESPONSIVE": 2, "UNKNOWN": 1}
DRIFT_ORDER = {"STABLE": 1, "WATCH": 2, "DRIFTING": 3, "DEGRADED": 4, "UNKNOWN": 5}

VALID_CAPABILITIES = {
    "crypto_signals", "equity_signals", "forex_signals",
    "regime_detection", "routing_policy", "weak_symbol_policy",
    "proof_surface", "forward_testing", "multi_symbol", "single_symbol",
}

VALID_REGISTRARS = {"self_attestation", "registry_verified", "consumer_nominated"}

VALID_SORT_FIELDS = {
    "reputation_score", "reputation_grade", "n_resolved",
    "liveness_grade", "last_resolved_at", "registered_at",
}


# ---------------------------------------------------------------------------
# Schema loading
# ---------------------------------------------------------------------------

def _load_protocol_schema() -> Optional[dict]:
    """Load discovery_protocol.json from same directory."""
    schema_path = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                               "discovery_protocol.json")
    if os.path.exists(schema_path):
        with open(schema_path) as f:
            return json.load(f)
    return None


def _get_producer_entry_schema() -> Optional[dict]:
    """Extract producer_entry $def for validation."""
    schema = _load_protocol_schema()
    if schema and "$defs" in schema:
        entry_def = schema["$defs"].get("producer_entry")
        if entry_def:
            # Build a self-contained schema with all $defs for resolution
            return {
                "$schema": "https://json-schema.org/draft/2020-12/schema",
                "$defs": schema["$defs"],
                **entry_def,
            }
    return None


# ---------------------------------------------------------------------------
# Liveness computation
# ---------------------------------------------------------------------------

def compute_liveness_grade(entry: dict, now: Optional[datetime] = None) -> str:
    """Compute liveness grade based on heartbeat freshness.

    ALIVE: heartbeat within interval
    DEGRADED: heartbeat within 2x interval
    UNRESPONSIVE: heartbeat beyond 2x interval or never received
    UNKNOWN: no heartbeat configured
    """
    liveness = entry.get("liveness", {})
    interval = liveness.get("heartbeat_interval_seconds")
    last_hb = liveness.get("last_heartbeat_at")

    if interval is None:
        return "UNKNOWN"
    if last_hb is None:
        return "UNRESPONSIVE"

    now = now or datetime.now(timezone.utc)
    try:
        hb_time = datetime.fromisoformat(last_hb)
        if hb_time.tzinfo is None:
            hb_time = hb_time.replace(tzinfo=timezone.utc)
    except (ValueError, TypeError):
        return "UNRESPONSIVE"

    age_seconds = (now - hb_time).total_seconds()
    if age_seconds <= interval:
        return "ALIVE"
    elif age_seconds <= interval * 2:
        return "DEGRADED"
    else:
        return "UNRESPONSIVE"


def compute_consecutive_misses(entry: dict, now: Optional[datetime] = None) -> int:
    """Count consecutive missed heartbeat windows."""
    liveness = entry.get("liveness", {})
    interval = liveness.get("heartbeat_interval_seconds")
    last_hb = liveness.get("last_heartbeat_at")

    if interval is None or last_hb is None:
        return 0

    now = now or datetime.now(timezone.utc)
    try:
        hb_time = datetime.fromisoformat(last_hb)
        if hb_time.tzinfo is None:
            hb_time = hb_time.replace(tzinfo=timezone.utc)
    except (ValueError, TypeError):
        return 0

    age_seconds = (now - hb_time).total_seconds()
    if age_seconds <= interval:
        return 0
    return int(age_seconds / interval) - 1


# ---------------------------------------------------------------------------
# Registry — thread-safe in-memory store with JSON persistence
# ---------------------------------------------------------------------------

class Registry:
    """Thread-safe producer registry with JSON file persistence."""

    def __init__(self, data_path: str = "registry.json"):
        self._lock = threading.RLock()
        self._data_path = data_path
        self._producers: dict[str, dict] = {}
        self._created_at = datetime.now(timezone.utc).isoformat()
        self._last_modified_at = self._created_at
        self._entry_schema = _get_producer_entry_schema()
        self._load()

    def _load(self):
        """Load registry from disk if exists."""
        if os.path.exists(self._data_path):
            try:
                with open(self._data_path) as f:
                    data = json.load(f)
                self._producers = data.get("producers", {})
                self._created_at = data.get("created_at", self._created_at)
                self._last_modified_at = data.get("last_modified_at",
                                                   self._last_modified_at)
            except (json.JSONDecodeError, OSError):
                pass

    def _save(self):
        """Persist registry to disk atomically."""
        self._last_modified_at = datetime.now(timezone.utc).isoformat()
        data = {
            "registry_version": REGISTRY_VERSION,
            "protocol_version": PROTOCOL_VERSION,
            "created_at": self._created_at,
            "last_modified_at": self._last_modified_at,
            "producers": self._producers,
            "total_registered": len(self._producers),
        }
        tmp_path = self._data_path + ".tmp"
        with open(tmp_path, "w") as f:
            json.dump(data, f, indent=2)
        os.replace(tmp_path, self._data_path)

    def validate_entry(self, entry: dict) -> list[str]:
        """Validate a producer entry against the schema. Returns error messages."""
        errors = []

        # Required fields
        required = ["producer_id", "capabilities", "symbol_coverage",
                     "reputation_summary", "supported_protocols", "liveness",
                     "registration"]
        for field in required:
            if field not in entry:
                errors.append(f"Missing required field: {field}")

        if errors:
            return errors

        # producer_id
        pid = entry.get("producer_id", "")
        if not isinstance(pid, str) or len(pid) < 1 or len(pid) > 128:
            errors.append("producer_id must be 1-128 characters")

        # capabilities
        caps = entry.get("capabilities", [])
        if not isinstance(caps, list):
            errors.append("capabilities must be an array")
        else:
            for cap in caps:
                if cap not in VALID_CAPABILITIES:
                    errors.append(f"Invalid capability: {cap}")

        # symbol_coverage
        sc = entry.get("symbol_coverage", {})
        if "symbols" not in sc:
            errors.append("symbol_coverage.symbols required")
        else:
            for sym in sc.get("symbols", []):
                if not re.match(r"^[A-Z0-9]+$", sym):
                    errors.append(f"Invalid symbol format: {sym}")

        # reputation_summary
        rep = entry.get("reputation_summary", {})
        for field in ["score", "grade", "accuracy", "n_resolved"]:
            if field not in rep:
                errors.append(f"reputation_summary.{field} required")
        if "grade" in rep and rep["grade"] not in GRADE_ORDER:
            errors.append(f"Invalid reputation grade: {rep['grade']}")
        if "score" in rep:
            s = rep["score"]
            if not isinstance(s, (int, float)) or s < 0 or s > 1:
                errors.append("reputation_summary.score must be 0.0-1.0")

        # supported_protocols
        sp = entry.get("supported_protocols", {})
        if "signal_schema" not in sp:
            errors.append("supported_protocols.signal_schema required")

        # liveness
        lv = entry.get("liveness", {})
        if "heartbeat_interval_seconds" not in lv:
            errors.append("liveness.heartbeat_interval_seconds required")
        else:
            hbi = lv["heartbeat_interval_seconds"]
            if not isinstance(hbi, int) or hbi < 60 or hbi > 86400:
                errors.append("heartbeat_interval_seconds must be 60-86400")

        # registration
        reg = entry.get("registration", {})
        if "registered_at" not in reg:
            errors.append("registration.registered_at required")
        if "registrar" not in reg:
            errors.append("registration.registrar required")
        elif reg["registrar"] not in VALID_REGISTRARS:
            errors.append(f"Invalid registrar: {reg['registrar']}")
        if "registration_version" not in reg:
            errors.append("registration.registration_version required")

        # JSON Schema validation if available
        if not errors and HAS_JSONSCHEMA and self._entry_schema:
            try:
                validator = Draft202012Validator(self._entry_schema)
                for err in validator.iter_errors(entry):
                    errors.append(f"Schema: {err.message}")
            except Exception:
                pass

        return errors

    def register(self, entry: dict) -> tuple[dict, list[str]]:
        """Register or update a producer. Returns (entry, errors)."""
        errors = self.validate_entry(entry)
        if errors:
            return {}, errors

        pid = entry["producer_id"]
        now = datetime.now(timezone.utc)

        with self._lock:
            existing = self._producers.get(pid)

            # Set liveness fields
            entry["liveness"]["last_heartbeat_at"] = now.isoformat()
            entry["liveness"]["liveness_grade"] = "ALIVE"
            entry["liveness"]["consecutive_misses"] = 0

            if existing:
                # Update — increment registration version
                old_ver = existing.get("registration", {}).get(
                    "registration_version", 0)
                entry["registration"]["registration_version"] = old_ver + 1
                entry["registration"]["last_updated_at"] = now.isoformat()
                # Preserve original registered_at
                entry["registration"]["registered_at"] = existing[
                    "registration"]["registered_at"]
            else:
                entry["registration"]["registered_at"] = now.isoformat()
                entry["registration"]["last_updated_at"] = now.isoformat()
                entry["registration"].setdefault("registration_version", 1)

            self._producers[pid] = entry
            self._save()
            return entry, []

    def heartbeat(self, producer_id: str,
                  reputation_summary: Optional[dict] = None,
                  proof_summary: Optional[dict] = None) -> tuple[dict, str]:
        """Process a heartbeat. Returns (entry, error_message)."""
        with self._lock:
            entry = self._producers.get(producer_id)
            if entry is None:
                return {}, f"Producer '{producer_id}' not registered"

            now = datetime.now(timezone.utc)
            entry["liveness"]["last_heartbeat_at"] = now.isoformat()
            entry["liveness"]["liveness_grade"] = "ALIVE"
            entry["liveness"]["consecutive_misses"] = 0

            if reputation_summary:
                entry["reputation_summary"].update(reputation_summary)
            if proof_summary:
                entry.setdefault("proof_summary", {}).update(proof_summary)

            entry["registration"]["last_updated_at"] = now.isoformat()
            self._save()
            return entry, ""

    def get_producer(self, producer_id: str) -> Optional[dict]:
        """Get a single producer entry."""
        with self._lock:
            entry = self._producers.get(producer_id)
            if entry:
                # Update liveness grade in real-time
                entry = copy.deepcopy(entry)
                grade = compute_liveness_grade(entry)
                entry["liveness"]["liveness_grade"] = grade
                entry["liveness"]["consecutive_misses"] = (
                    compute_consecutive_misses(entry))
            return entry

    def remove_producer(self, producer_id: str) -> bool:
        """Remove a producer. Returns True if found and removed."""
        with self._lock:
            if producer_id in self._producers:
                del self._producers[producer_id]
                self._save()
                return True
            return False

    def discover(self, query: Optional[dict] = None) -> dict:
        """Execute a discovery query with filters, sort, and pagination."""
        query = query or {}
        filters = query.get("filters", {})
        sort_by = query.get("sort_by", "reputation_score")
        sort_order = query.get("sort_order", "desc")
        limit = query.get("limit", 50)
        offset = query.get("offset", 0)

        now = datetime.now(timezone.utc)

        with self._lock:
            # Snapshot and update liveness
            candidates = []
            for pid, entry in self._producers.items():
                e = copy.deepcopy(entry)
                grade = compute_liveness_grade(e, now)
                e["liveness"]["liveness_grade"] = grade
                e["liveness"]["consecutive_misses"] = (
                    compute_consecutive_misses(e, now))
                candidates.append(e)

        # Apply filters
        filtered = self._apply_filters(candidates, filters)

        # Sort
        filtered = self._sort_producers(filtered, sort_by, sort_order)

        total = len(filtered)
        page = filtered[offset:offset + limit]

        return {
            "query": query,
            "total_matching": total,
            "returned": len(page),
            "producers": page,
            "registry_meta": {
                "registry_version": REGISTRY_VERSION,
                "total_registered": len(self._producers),
                "queried_at": now.isoformat(),
            },
        }

    def _apply_filters(self, producers: list[dict],
                       filters: dict) -> list[dict]:
        """Apply discovery query filters."""
        result = producers

        # min_reputation_grade
        min_grade = filters.get("min_reputation_grade")
        if min_grade and min_grade in GRADE_ORDER:
            min_ord = GRADE_ORDER[min_grade]
            result = [p for p in result
                      if GRADE_ORDER.get(
                          p.get("reputation_summary", {}).get("grade", "F"), 0)
                      >= min_ord]

        # min_reputation_score
        min_score = filters.get("min_reputation_score")
        if min_score is not None:
            result = [p for p in result
                      if p.get("reputation_summary", {}).get("score", 0)
                      >= min_score]

        # capability_tags (AND logic)
        cap_tags = filters.get("capability_tags")
        if cap_tags:
            cap_set = set(cap_tags)
            result = [p for p in result
                      if cap_set.issubset(set(p.get("capabilities", [])))]

        # symbols (AND logic)
        symbols = filters.get("symbols")
        if symbols:
            sym_set = set(symbols)
            result = [p for p in result
                      if sym_set.issubset(
                          set(p.get("symbol_coverage", {}).get("symbols", [])))]

        # liveness_grade
        min_liveness = filters.get("liveness_grade")
        if min_liveness and min_liveness in LIVENESS_ORDER:
            min_lv = LIVENESS_ORDER[min_liveness]
            result = [p for p in result
                      if LIVENESS_ORDER.get(
                          p.get("liveness", {}).get("liveness_grade", "UNKNOWN"),
                          0) >= min_lv]

        # min_schema_version
        min_sv = filters.get("min_schema_version")
        if min_sv:
            result = [p for p in result
                      if _version_gte(
                          p.get("supported_protocols", {}).get(
                              "signal_schema", "0.0.0"),
                          min_sv)]

        # trust_verdict
        trust_verdicts = filters.get("trust_verdict")
        if trust_verdicts:
            tv_set = set(trust_verdicts)
            result = [p for p in result
                      if p.get("trust_snapshot", {}).get(
                          "trust_verdict", "NOT_AUDITED") in tv_set]

        # max_drift_status
        max_drift = filters.get("max_drift_status")
        if max_drift and max_drift in DRIFT_ORDER:
            max_d = DRIFT_ORDER[max_drift]
            result = [p for p in result
                      if DRIFT_ORDER.get(
                          p.get("proof_summary", {}).get(
                              "drift_status", "UNKNOWN"),
                          5) <= max_d]

        # min_resolved_signals
        min_resolved = filters.get("min_resolved_signals")
        if min_resolved is not None:
            result = [p for p in result
                      if p.get("reputation_summary", {}).get("n_resolved", 0)
                      >= min_resolved]

        return result

    def _sort_producers(self, producers: list[dict],
                        sort_by: str, sort_order: str) -> list[dict]:
        """Sort producers by the given field."""
        reverse = sort_order == "desc"

        def _key(p: dict):
            if sort_by == "reputation_score":
                return p.get("reputation_summary", {}).get("score", 0)
            elif sort_by == "reputation_grade":
                return GRADE_ORDER.get(
                    p.get("reputation_summary", {}).get("grade", "F"), 0)
            elif sort_by == "n_resolved":
                return p.get("reputation_summary", {}).get("n_resolved", 0)
            elif sort_by == "liveness_grade":
                return LIVENESS_ORDER.get(
                    p.get("liveness", {}).get("liveness_grade", "UNKNOWN"), 0)
            elif sort_by == "last_resolved_at":
                ts = p.get("reputation_summary", {}).get("last_resolved_at", "")
                return ts if ts else ""
            elif sort_by == "registered_at":
                return p.get("registration", {}).get("registered_at", "")
            return 0

        return sorted(producers, key=_key, reverse=reverse)

    def update_liveness_grades(self):
        """Background task: update liveness grades for all producers."""
        now = datetime.now(timezone.utc)
        with self._lock:
            changed = False
            for pid, entry in self._producers.items():
                old_grade = entry.get("liveness", {}).get("liveness_grade")
                new_grade = compute_liveness_grade(entry, now)
                misses = compute_consecutive_misses(entry, now)
                if old_grade != new_grade:
                    entry["liveness"]["liveness_grade"] = new_grade
                    entry["liveness"]["consecutive_misses"] = misses
                    changed = True
            if changed:
                self._save()

    def to_dict(self) -> dict:
        """Export full registry as dict."""
        with self._lock:
            return {
                "registry_version": REGISTRY_VERSION,
                "protocol_version": PROTOCOL_VERSION,
                "created_at": self._created_at,
                "last_modified_at": self._last_modified_at,
                "producers": copy.deepcopy(self._producers),
                "total_registered": len(self._producers),
            }


def _version_gte(v1: str, v2: str) -> bool:
    """Check if semantic version v1 >= v2."""
    try:
        parts1 = [int(x) for x in v1.split(".")]
        parts2 = [int(x) for x in v2.split(".")]
        return parts1 >= parts2
    except (ValueError, AttributeError):
        return False


# ---------------------------------------------------------------------------
# Background liveness checker
# ---------------------------------------------------------------------------

class LivenessChecker(threading.Thread):
    """Background thread that periodically updates liveness grades."""

    def __init__(self, registry: Registry, interval: int = 30):
        super().__init__(daemon=True)
        self._registry = registry
        self._interval = interval
        self._stop_event = threading.Event()

    def run(self):
        while not self._stop_event.is_set():
            self._registry.update_liveness_grades()
            self._stop_event.wait(self._interval)

    def stop(self):
        self._stop_event.set()


# ---------------------------------------------------------------------------
# HTTP request handler
# ---------------------------------------------------------------------------

class RegistryHandler(BaseHTTPRequestHandler):
    """HTTP handler for the registry server."""

    registry: Registry  # Set by server

    def log_message(self, format, *args):
        """Override to include timestamp."""
        sys.stderr.write(f"[{datetime.now(timezone.utc).isoformat()}] "
                         f"{self.address_string()} - {format % args}\n")

    def _send_json(self, data: Any, status: int = 200):
        body = json.dumps(data, indent=2).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Access-Control-Allow-Origin", "*")
        self.end_headers()
        self.wfile.write(body)

    def _send_error(self, status: int, message: str):
        self._send_json({"error": message}, status)

    def _read_body(self) -> Optional[dict]:
        length = int(self.headers.get("Content-Length", 0))
        if length == 0:
            return None
        body = self.rfile.read(length)
        try:
            return json.loads(body)
        except json.JSONDecodeError:
            return None

    def _parse_path(self) -> tuple[str, dict]:
        parsed = urlparse(self.path)
        params = {k: v[0] if len(v) == 1 else v
                  for k, v in parse_qs(parsed.query).items()}
        return parsed.path.rstrip("/"), params

    def do_OPTIONS(self):
        self.send_response(204)
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods",
                         "GET, POST, DELETE, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type")
        self.end_headers()

    def do_GET(self):
        path, params = self._parse_path()

        if path == "/health":
            self._handle_health()
        elif path == "/producers":
            self._handle_discover(params)
        elif path.startswith("/producers/"):
            pid = path[len("/producers/"):]
            self._handle_get_producer(pid)
        else:
            self._send_error(404, f"Not found: {path}")

    def do_POST(self):
        path, _ = self._parse_path()

        if path == "/register":
            self._handle_register()
        elif path == "/heartbeat":
            self._handle_heartbeat()
        else:
            self._send_error(404, f"Not found: {path}")

    def do_DELETE(self):
        path, _ = self._parse_path()

        if path.startswith("/producers/"):
            pid = path[len("/producers/"):]
            self._handle_delete_producer(pid)
        else:
            self._send_error(404, f"Not found: {path}")

    # --- Handlers ---

    def _handle_health(self):
        registry = self.registry
        data = registry.to_dict()
        self._send_json({
            "status": "ok",
            "registry_version": REGISTRY_VERSION,
            "protocol_version": PROTOCOL_VERSION,
            "total_registered": data["total_registered"],
            "uptime_check": datetime.now(timezone.utc).isoformat(),
        })

    def _handle_register(self):
        body = self._read_body()
        if body is None:
            self._send_error(400, "Invalid JSON body")
            return

        entry, errors = self.registry.register(body)
        if errors:
            self._send_json({"errors": errors}, 400)
            return

        self._send_json({"status": "registered", "producer": entry}, 201)

    def _handle_heartbeat(self):
        body = self._read_body()
        if body is None:
            self._send_error(400, "Invalid JSON body")
            return

        pid = body.get("producer_id")
        if not pid:
            self._send_error(400, "producer_id required")
            return

        entry, error = self.registry.heartbeat(
            pid,
            reputation_summary=body.get("reputation_summary"),
            proof_summary=body.get("proof_summary"),
        )
        if error:
            self._send_error(404, error)
            return

        self._send_json({"status": "heartbeat_accepted", "producer": entry})

    def _handle_discover(self, params: dict):
        # Build query from URL parameters
        query = {}
        filters = {}

        if "min_reputation_grade" in params:
            filters["min_reputation_grade"] = params["min_reputation_grade"]
        if "min_reputation_score" in params:
            try:
                filters["min_reputation_score"] = float(
                    params["min_reputation_score"])
            except ValueError:
                pass
        if "capability_tags" in params:
            val = params["capability_tags"]
            filters["capability_tags"] = (
                val.split(",") if isinstance(val, str) else val)
        if "symbols" in params:
            val = params["symbols"]
            filters["symbols"] = (
                val.split(",") if isinstance(val, str) else val)
        if "liveness_grade" in params:
            filters["liveness_grade"] = params["liveness_grade"]
        if "min_schema_version" in params:
            filters["min_schema_version"] = params["min_schema_version"]
        if "trust_verdict" in params:
            val = params["trust_verdict"]
            filters["trust_verdict"] = (
                val.split(",") if isinstance(val, str) else val)
        if "max_drift_status" in params:
            filters["max_drift_status"] = params["max_drift_status"]
        if "min_resolved_signals" in params:
            try:
                filters["min_resolved_signals"] = int(
                    params["min_resolved_signals"])
            except ValueError:
                pass

        if filters:
            query["filters"] = filters

        if "sort_by" in params and params["sort_by"] in VALID_SORT_FIELDS:
            query["sort_by"] = params["sort_by"]
        if "sort_order" in params and params["sort_order"] in ("asc", "desc"):
            query["sort_order"] = params["sort_order"]
        if "limit" in params:
            try:
                query["limit"] = min(1000, max(1, int(params["limit"])))
            except ValueError:
                pass
        if "offset" in params:
            try:
                query["offset"] = max(0, int(params["offset"]))
            except ValueError:
                pass

        result = self.registry.discover(query)
        self._send_json(result)

    def _handle_get_producer(self, producer_id: str):
        entry = self.registry.get_producer(producer_id)
        if entry is None:
            self._send_error(404, f"Producer '{producer_id}' not found")
            return
        self._send_json(entry)

    def _handle_delete_producer(self, producer_id: str):
        removed = self.registry.remove_producer(producer_id)
        if not removed:
            self._send_error(404, f"Producer '{producer_id}' not found")
            return
        self._send_json({"status": "removed", "producer_id": producer_id})


# ---------------------------------------------------------------------------
# Server factory
# ---------------------------------------------------------------------------

def create_server(port: int = 8090, data_path: str = "registry.json",
                  liveness_interval: int = 30) -> tuple[HTTPServer, LivenessChecker]:
    """Create and return the HTTP server and liveness checker."""
    registry = Registry(data_path)

    handler = type("Handler", (RegistryHandler,), {"registry": registry})
    server = HTTPServer(("0.0.0.0", port), handler)

    checker = LivenessChecker(registry, liveness_interval)
    return server, checker


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def main():
    parser = argparse.ArgumentParser(
        description="Post Fiat Discovery Protocol — Registry Server")
    parser.add_argument("--port", type=int, default=8090,
                        help="Port to listen on (default: 8090)")
    parser.add_argument("--data", default="registry.json",
                        help="Path to registry JSON file (default: registry.json)")
    parser.add_argument("--liveness-interval", type=int, default=30,
                        help="Liveness check interval in seconds (default: 30)")
    args = parser.parse_args()

    server, checker = create_server(args.port, args.data,
                                    args.liveness_interval)
    checker.start()

    print(f"Registry server listening on port {args.port}")
    print(f"Data file: {args.data}")
    print(f"Liveness check interval: {args.liveness_interval}s")

    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nShutting down...")
        checker.stop()
        server.server_close()


if __name__ == "__main__":
    main()
