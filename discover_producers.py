#!/usr/bin/env python3
"""
Post Fiat Discovery Protocol — Consumer Discovery CLI

Queries a registry server to discover producers matching consumer criteria.
Supports filtering by reputation, capabilities, symbols, liveness, drift,
trust verdict, and resolved signal count. Outputs ranked producer lists.

Usage:
    # List all producers
    python3 discover_producers.py --registry http://localhost:8090

    # Filter by minimum reputation grade
    python3 discover_producers.py --registry http://localhost:8090 --min-grade B

    # Filter by capabilities and symbols
    python3 discover_producers.py --registry http://localhost:8090 \
        --capabilities crypto_signals,proof_surface --symbols BTC,ETH

    # Filter by liveness and drift
    python3 discover_producers.py --registry http://localhost:8090 \
        --liveness ALIVE --max-drift WATCH

    # Sort by number of resolved signals
    python3 discover_producers.py --registry http://localhost:8090 \
        --sort n_resolved --order desc

    # Compare specific producers
    python3 discover_producers.py --registry http://localhost:8090 \
        --compare producer-a,producer-b,producer-c

    # Get single producer detail
    python3 discover_producers.py --registry http://localhost:8090 \
        --producer-id my-producer

    # Offline mode: query a local registry JSON file
    python3 discover_producers.py --file registry.json --min-grade B
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import datetime, timezone
from urllib.request import Request, urlopen
from urllib.error import URLError, HTTPError

_dir = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, _dir)
from registry_server import (
    Registry, GRADE_ORDER, LIVENESS_ORDER, DRIFT_ORDER,
    compute_liveness_grade, compute_consecutive_misses,
)


# ---------------------------------------------------------------------------
# HTTP helpers
# ---------------------------------------------------------------------------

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
# Query builder
# ---------------------------------------------------------------------------

def build_query_params(args) -> dict:
    """Build URL query parameters from CLI args."""
    params = {}

    if args.min_grade:
        params["min_reputation_grade"] = args.min_grade
    if args.min_score is not None:
        params["min_reputation_score"] = str(args.min_score)
    if args.capabilities:
        params["capability_tags"] = args.capabilities
    if args.symbols:
        params["symbols"] = args.symbols
    if args.liveness:
        params["liveness_grade"] = args.liveness
    if args.min_schema:
        params["min_schema_version"] = args.min_schema
    if args.trust_verdict:
        params["trust_verdict"] = args.trust_verdict
    if args.max_drift:
        params["max_drift_status"] = args.max_drift
    if args.min_resolved is not None:
        params["min_resolved_signals"] = str(args.min_resolved)
    if args.sort:
        params["sort_by"] = args.sort
    if args.order:
        params["sort_order"] = args.order
    if args.limit:
        params["limit"] = str(args.limit)

    return params


def build_url(base: str, path: str, params: dict) -> str:
    """Build URL with query parameters."""
    url = f"{base.rstrip('/')}{path}"
    if params:
        qs = "&".join(f"{k}={v}" for k, v in params.items())
        url = f"{url}?{qs}"
    return url


# ---------------------------------------------------------------------------
# Offline query
# ---------------------------------------------------------------------------

def query_offline(file_path: str, args) -> dict:
    """Query a local registry JSON file using the same filtering logic."""
    registry = Registry(file_path)

    # Build query dict matching Registry.discover() format
    query = {}
    filters = {}

    if args.min_grade:
        filters["min_reputation_grade"] = args.min_grade
    if args.min_score is not None:
        filters["min_reputation_score"] = args.min_score
    if args.capabilities:
        filters["capability_tags"] = args.capabilities.split(",")
    if args.symbols:
        filters["symbols"] = args.symbols.split(",")
    if args.liveness:
        filters["liveness_grade"] = args.liveness
    if args.min_schema:
        filters["min_schema_version"] = args.min_schema
    if args.trust_verdict:
        filters["trust_verdict"] = args.trust_verdict.split(",")
    if args.max_drift:
        filters["max_drift_status"] = args.max_drift
    if args.min_resolved is not None:
        filters["min_resolved_signals"] = args.min_resolved

    if filters:
        query["filters"] = filters
    if args.sort:
        query["sort_by"] = args.sort
    if args.order:
        query["sort_order"] = args.order
    if args.limit:
        query["limit"] = args.limit

    return registry.discover(query)


# ---------------------------------------------------------------------------
# Comparison matrix
# ---------------------------------------------------------------------------

def compare_producers(producers: list[dict]) -> dict:
    """Build a comparison matrix for multiple producers.

    Returns a structured comparison across reputation, liveness,
    drift, capabilities, and symbol coverage.
    """
    if not producers:
        return {"error": "No producers to compare", "producers": []}

    matrix = {
        "compared_at": datetime.now(timezone.utc).isoformat(),
        "n_compared": len(producers),
        "producers": [],
        "rankings": {},
        "overlap": {},
    }

    for p in producers:
        rep = p.get("reputation_summary", {})
        liveness = p.get("liveness", {})
        proof = p.get("proof_summary", {})
        trust = p.get("trust_snapshot", {})

        matrix["producers"].append({
            "producer_id": p.get("producer_id", "?"),
            "reputation_score": rep.get("score", 0),
            "reputation_grade": rep.get("grade", "F"),
            "accuracy": rep.get("accuracy", 0),
            "n_resolved": rep.get("n_resolved", 0),
            "liveness_grade": liveness.get("liveness_grade", "UNKNOWN"),
            "drift_status": proof.get("drift_status", "UNKNOWN"),
            "freshness_grade": proof.get("freshness_grade", "UNKNOWN"),
            "trust_verdict": trust.get("trust_verdict", "NOT_AUDITED"),
            "capabilities": p.get("capabilities", []),
            "symbols": p.get("symbol_coverage", {}).get("symbols", []),
        })

    # Rankings
    by_rep = sorted(matrix["producers"],
                    key=lambda x: x["reputation_score"], reverse=True)
    matrix["rankings"]["by_reputation"] = [
        p["producer_id"] for p in by_rep]

    by_acc = sorted(matrix["producers"],
                    key=lambda x: x["accuracy"], reverse=True)
    matrix["rankings"]["by_accuracy"] = [
        p["producer_id"] for p in by_acc]

    by_vol = sorted(matrix["producers"],
                    key=lambda x: x["n_resolved"], reverse=True)
    matrix["rankings"]["by_volume"] = [
        p["producer_id"] for p in by_vol]

    # Symbol overlap
    all_symbols = set()
    producer_symbols = {}
    for p in matrix["producers"]:
        syms = set(p["symbols"])
        producer_symbols[p["producer_id"]] = syms
        all_symbols.update(syms)

    matrix["overlap"]["all_symbols"] = sorted(all_symbols)
    matrix["overlap"]["common_symbols"] = sorted(
        set.intersection(*producer_symbols.values())
        if producer_symbols else set())

    # Capability overlap
    all_caps = set()
    for p in matrix["producers"]:
        all_caps.update(p["capabilities"])
    matrix["overlap"]["all_capabilities"] = sorted(all_caps)

    # Recommendation: best overall
    if matrix["producers"]:
        best = max(matrix["producers"],
                   key=lambda x: (
                       x["reputation_score"],
                       1 if x["liveness_grade"] == "ALIVE" else 0,
                       1 if x["drift_status"] == "STABLE" else 0,
                   ))
        matrix["recommendation"] = {
            "best_overall": best["producer_id"],
            "reason": (f"Highest reputation ({best['reputation_grade']}, "
                       f"{best['reputation_score']:.3f}), "
                       f"liveness {best['liveness_grade']}, "
                       f"drift {best['drift_status']}"),
        }

    return matrix


# ---------------------------------------------------------------------------
# Display formatting
# ---------------------------------------------------------------------------

def format_producer_summary(p: dict) -> str:
    """Format a single producer as a human-readable summary."""
    pid = p.get("producer_id", "?")
    rep = p.get("reputation_summary", {})
    liveness = p.get("liveness", {})
    proof = p.get("proof_summary", {})
    trust = p.get("trust_snapshot", {})
    caps = p.get("capabilities", [])
    syms = p.get("symbol_coverage", {}).get("symbols", [])

    lines = [
        f"  {pid}",
        f"    Reputation: {rep.get('grade', '?')} ({rep.get('score', 0):.3f}) "
        f"| Accuracy: {rep.get('accuracy', 0):.1%} "
        f"| Resolved: {rep.get('n_resolved', 0)}",
        f"    Liveness: {liveness.get('liveness_grade', '?')} "
        f"| Drift: {proof.get('drift_status', '?')} "
        f"| Freshness: {proof.get('freshness_grade', '?')}",
    ]

    if trust:
        lines.append(
            f"    Trust: {trust.get('trust_verdict', '?')} "
            f"({trust.get('trust_grade', '?')}, "
            f"{trust.get('trust_score', 0):.3f})")

    if syms:
        lines.append(f"    Symbols: {', '.join(syms[:10])}"
                      + (f" (+{len(syms)-10} more)" if len(syms) > 10 else ""))
    if caps:
        lines.append(f"    Capabilities: {', '.join(caps)}")

    return "\n".join(lines)


def format_comparison(matrix: dict) -> str:
    """Format comparison matrix as human-readable text."""
    lines = [f"=== Producer Comparison ({matrix['n_compared']} producers) ===\n"]

    # Table header
    header = f"{'Producer':<30} {'Rep':>5} {'Acc':>6} {'Resolved':>8} {'Live':>12} {'Drift':>10}"
    lines.append(header)
    lines.append("-" * len(header))

    for p in matrix["producers"]:
        lines.append(
            f"{p['producer_id']:<30} "
            f"{p['reputation_grade']:>5} "
            f"{p['accuracy']:>5.1%} "
            f"{p['n_resolved']:>8} "
            f"{p['liveness_grade']:>12} "
            f"{p['drift_status']:>10}")

    lines.append("")

    # Rankings
    r = matrix.get("rankings", {})
    if r.get("by_reputation"):
        lines.append(f"Best reputation: {r['by_reputation'][0]}")
    if r.get("by_accuracy"):
        lines.append(f"Best accuracy:   {r['by_accuracy'][0]}")
    if r.get("by_volume"):
        lines.append(f"Most signals:    {r['by_volume'][0]}")

    # Overlap
    ov = matrix.get("overlap", {})
    if ov.get("common_symbols"):
        lines.append(f"Common symbols:  {', '.join(ov['common_symbols'])}")

    # Recommendation
    rec = matrix.get("recommendation", {})
    if rec:
        lines.append(f"\nRecommendation: {rec.get('best_overall', '?')}")
        lines.append(f"  {rec.get('reason', '')}")

    return "\n".join(lines)


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def main():
    parser = argparse.ArgumentParser(
        description="Post Fiat Discovery Protocol — Consumer Discovery")
    parser.add_argument("--registry", "-r", default="http://localhost:8090",
                        help="Registry server URL")
    parser.add_argument("--file", "-f",
                        help="Offline mode: path to local registry JSON file")

    # Filters
    parser.add_argument("--min-grade",
                        help="Minimum reputation grade (A/B/C/D/F)")
    parser.add_argument("--min-score", type=float,
                        help="Minimum reputation score (0.0-1.0)")
    parser.add_argument("--capabilities",
                        help="Required capabilities (comma-separated)")
    parser.add_argument("--symbols",
                        help="Required symbols (comma-separated)")
    parser.add_argument("--liveness",
                        help="Minimum liveness grade (ALIVE/DEGRADED/UNRESPONSIVE)")
    parser.add_argument("--min-schema",
                        help="Minimum signal schema version")
    parser.add_argument("--trust-verdict",
                        help="Acceptable trust verdicts (comma-separated)")
    parser.add_argument("--max-drift",
                        help="Maximum drift status (STABLE/WATCH/DRIFTING/DEGRADED)")
    parser.add_argument("--min-resolved", type=int,
                        help="Minimum resolved signals")

    # Sort/pagination
    parser.add_argument("--sort", default="reputation_score",
                        help="Sort field (reputation_score, reputation_grade, "
                             "n_resolved, liveness_grade, last_resolved_at, "
                             "registered_at)")
    parser.add_argument("--order", default="desc",
                        help="Sort order (asc/desc)")
    parser.add_argument("--limit", type=int, default=50,
                        help="Max results")

    # Modes
    parser.add_argument("--producer-id",
                        help="Get single producer detail")
    parser.add_argument("--compare",
                        help="Compare specific producers (comma-separated IDs)")
    parser.add_argument("--json", action="store_true",
                        help="Output JSON")

    args = parser.parse_args()

    # Single producer mode
    if args.producer_id:
        if args.file:
            registry = Registry(args.file)
            entry = registry.get_producer(args.producer_id)
        else:
            url = f"{args.registry.rstrip('/')}/producers/{args.producer_id}"
            status, entry = _get_json(url)
            if status != 200:
                print(f"Error: {entry}", file=sys.stderr)
                sys.exit(1)

        if entry is None:
            print(f"Producer '{args.producer_id}' not found", file=sys.stderr)
            sys.exit(1)

        if args.json:
            print(json.dumps(entry, indent=2))
        else:
            print(format_producer_summary(entry))
        sys.exit(0)

    # Discovery query
    if args.file:
        result = query_offline(args.file, args)
    else:
        params = build_query_params(args)
        url = build_url(args.registry, "/producers", params)
        status, result = _get_json(url)
        if status != 200:
            print(f"Error: {result}", file=sys.stderr)
            sys.exit(1)

    producers = result.get("producers", [])

    # Comparison mode
    if args.compare:
        compare_ids = set(args.compare.split(","))
        to_compare = [p for p in producers
                      if p.get("producer_id") in compare_ids]

        # If we didn't get all from discovery, fetch individually
        if len(to_compare) < len(compare_ids) and not args.file:
            found_ids = {p.get("producer_id") for p in to_compare}
            for pid in compare_ids - found_ids:
                url = f"{args.registry.rstrip('/')}/producers/{pid}"
                status, entry = _get_json(url)
                if status == 200 and entry:
                    to_compare.append(entry)

        matrix = compare_producers(to_compare)
        if args.json:
            print(json.dumps(matrix, indent=2))
        else:
            print(format_comparison(matrix))
        sys.exit(0)

    # Default: list producers
    if args.json:
        print(json.dumps(result, indent=2))
    else:
        total = result.get("total_matching", 0)
        returned = result.get("returned", 0)
        reg_total = result.get("registry_meta", {}).get("total_registered", 0)

        print(f"Found {total} producers matching filters "
              f"(showing {returned}, {reg_total} total registered)\n")

        if not producers:
            print("  No producers match your criteria.")
        else:
            for i, p in enumerate(producers, 1):
                print(f"#{i}")
                print(format_producer_summary(p))
                print()


if __name__ == "__main__":
    main()
