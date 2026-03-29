#!/usr/bin/env python3
"""Tests for pf-discovery-protocol.

Covers: registration validation, liveness grading, heartbeat edge cases,
discovery filtering/ranking, duplicate registration, malformed input,
empty registry, cross-schema compatibility, concurrent registration,
comparison matrix, offline queries, and schema validation.
"""
import argparse
import copy
import json
import os
import sys
import tempfile
import threading
import time
import unittest
from datetime import datetime, timezone, timedelta
from http.server import HTTPServer
from io import BytesIO
from unittest.mock import patch, MagicMock
from urllib.request import Request, urlopen
from urllib.error import URLError, HTTPError

# Add parent directory to path
_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, _dir)

from registry_server import (
    Registry, LivenessChecker, RegistryHandler,
    compute_liveness_grade, compute_consecutive_misses, _version_gte,
    GRADE_ORDER, LIVENESS_ORDER, DRIFT_ORDER,
    VALID_CAPABILITIES, VALID_REGISTRARS,
    create_server, PROTOCOL_VERSION, REGISTRY_VERSION,
)
from register_producer import (
    build_producer_entry, validate_config, register, send_heartbeat,
)
from discover_producers import (
    compare_producers, format_producer_summary, format_comparison,
    build_query_params, query_offline,
)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _make_entry(producer_id="test-producer", grade="B", score=0.65,
                accuracy=0.55, n_resolved=500, capabilities=None,
                symbols=None, heartbeat_interval=900, drift="STABLE",
                freshness="LIVE", registrar="self_attestation",
                schema_version="1.0.0"):
    """Create a minimal valid producer entry for testing."""
    now = datetime.now(timezone.utc).isoformat()
    return {
        "producer_id": producer_id,
        "display_name": f"Test {producer_id}",
        "description": "Test producer",
        "capabilities": capabilities or ["crypto_signals", "proof_surface"],
        "symbol_coverage": {
            "symbols": symbols or ["BTC", "ETH"],
            "symbol_count": len(symbols) if symbols else 2,
        },
        "reputation_summary": {
            "score": score,
            "grade": grade,
            "accuracy": accuracy,
            "n_resolved": n_resolved,
            "last_resolved_at": now,
        },
        "proof_summary": {
            "freshness_grade": freshness,
            "drift_status": drift,
            "last_update_at": now,
        },
        "supported_protocols": {
            "signal_schema": schema_version,
        },
        "liveness": {
            "heartbeat_interval_seconds": heartbeat_interval,
            "last_heartbeat_at": now,
            "liveness_grade": "ALIVE",
            "consecutive_misses": 0,
        },
        "registration": {
            "registered_at": now,
            "registrar": registrar,
            "registration_version": 1,
        },
    }


def _tmp_registry():
    """Create a temp file path for a registry."""
    fd, path = tempfile.mkstemp(suffix=".json")
    os.close(fd)
    os.unlink(path)
    return path


# ===================================================================
# 1. Liveness computation
# ===================================================================

class TestComputeLivenessGrade(unittest.TestCase):

    def test_alive_within_interval(self):
        now = datetime.now(timezone.utc)
        entry = {"liveness": {
            "heartbeat_interval_seconds": 900,
            "last_heartbeat_at": (now - timedelta(seconds=300)).isoformat(),
        }}
        self.assertEqual(compute_liveness_grade(entry, now), "ALIVE")

    def test_degraded_within_2x(self):
        now = datetime.now(timezone.utc)
        entry = {"liveness": {
            "heartbeat_interval_seconds": 900,
            "last_heartbeat_at": (now - timedelta(seconds=1200)).isoformat(),
        }}
        self.assertEqual(compute_liveness_grade(entry, now), "DEGRADED")

    def test_unresponsive_beyond_2x(self):
        now = datetime.now(timezone.utc)
        entry = {"liveness": {
            "heartbeat_interval_seconds": 900,
            "last_heartbeat_at": (now - timedelta(seconds=2000)).isoformat(),
        }}
        self.assertEqual(compute_liveness_grade(entry, now), "UNRESPONSIVE")

    def test_unknown_no_interval(self):
        entry = {"liveness": {}}
        self.assertEqual(compute_liveness_grade(entry), "UNKNOWN")

    def test_unresponsive_no_heartbeat(self):
        entry = {"liveness": {"heartbeat_interval_seconds": 900}}
        self.assertEqual(compute_liveness_grade(entry), "UNRESPONSIVE")

    def test_exact_boundary_alive(self):
        now = datetime.now(timezone.utc)
        entry = {"liveness": {
            "heartbeat_interval_seconds": 900,
            "last_heartbeat_at": (now - timedelta(seconds=900)).isoformat(),
        }}
        self.assertEqual(compute_liveness_grade(entry, now), "ALIVE")

    def test_exact_boundary_degraded(self):
        now = datetime.now(timezone.utc)
        entry = {"liveness": {
            "heartbeat_interval_seconds": 900,
            "last_heartbeat_at": (now - timedelta(seconds=1800)).isoformat(),
        }}
        self.assertEqual(compute_liveness_grade(entry, now), "DEGRADED")

    def test_malformed_timestamp(self):
        entry = {"liveness": {
            "heartbeat_interval_seconds": 900,
            "last_heartbeat_at": "not-a-date",
        }}
        self.assertEqual(compute_liveness_grade(entry), "UNRESPONSIVE")


class TestComputeConsecutiveMisses(unittest.TestCase):

    def test_zero_within_interval(self):
        now = datetime.now(timezone.utc)
        entry = {"liveness": {
            "heartbeat_interval_seconds": 900,
            "last_heartbeat_at": (now - timedelta(seconds=300)).isoformat(),
        }}
        self.assertEqual(compute_consecutive_misses(entry, now), 0)

    def test_one_miss(self):
        now = datetime.now(timezone.utc)
        entry = {"liveness": {
            "heartbeat_interval_seconds": 900,
            "last_heartbeat_at": (now - timedelta(seconds=1900)).isoformat(),
        }}
        self.assertEqual(compute_consecutive_misses(entry, now), 1)

    def test_multiple_misses(self):
        now = datetime.now(timezone.utc)
        entry = {"liveness": {
            "heartbeat_interval_seconds": 900,
            "last_heartbeat_at": (now - timedelta(seconds=5000)).isoformat(),
        }}
        misses = compute_consecutive_misses(entry, now)
        self.assertGreaterEqual(misses, 4)

    def test_no_config(self):
        entry = {"liveness": {}}
        self.assertEqual(compute_consecutive_misses(entry), 0)


# ===================================================================
# 2. Version comparison
# ===================================================================

class TestVersionGte(unittest.TestCase):

    def test_equal(self):
        self.assertTrue(_version_gte("1.0.0", "1.0.0"))

    def test_greater_major(self):
        self.assertTrue(_version_gte("2.0.0", "1.0.0"))

    def test_greater_minor(self):
        self.assertTrue(_version_gte("1.1.0", "1.0.0"))

    def test_less(self):
        self.assertFalse(_version_gte("0.9.0", "1.0.0"))

    def test_malformed(self):
        self.assertFalse(_version_gte("abc", "1.0.0"))


# ===================================================================
# 3. Registry — registration validation
# ===================================================================

class TestRegistrationValidation(unittest.TestCase):

    def setUp(self):
        self.path = _tmp_registry()
        self.registry = Registry(self.path)

    def tearDown(self):
        if os.path.exists(self.path):
            os.unlink(self.path)

    def test_valid_entry_no_errors(self):
        entry = _make_entry()
        errors = self.registry.validate_entry(entry)
        self.assertEqual(errors, [])

    def test_missing_producer_id(self):
        entry = _make_entry()
        del entry["producer_id"]
        errors = self.registry.validate_entry(entry)
        self.assertTrue(any("producer_id" in e for e in errors))

    def test_missing_capabilities(self):
        entry = _make_entry()
        del entry["capabilities"]
        errors = self.registry.validate_entry(entry)
        self.assertTrue(any("capabilities" in e for e in errors))

    def test_invalid_capability(self):
        entry = _make_entry(capabilities=["invalid_cap"])
        errors = self.registry.validate_entry(entry)
        self.assertTrue(any("Invalid capability" in e for e in errors))

    def test_invalid_symbol_format(self):
        entry = _make_entry(symbols=["btc_lowercase"])
        errors = self.registry.validate_entry(entry)
        self.assertTrue(any("Invalid symbol" in e for e in errors))

    def test_missing_reputation_fields(self):
        entry = _make_entry()
        del entry["reputation_summary"]["score"]
        errors = self.registry.validate_entry(entry)
        self.assertTrue(any("score" in e for e in errors))

    def test_score_out_of_range(self):
        entry = _make_entry(score=1.5)
        errors = self.registry.validate_entry(entry)
        self.assertTrue(any("score" in e.lower() for e in errors))

    def test_invalid_grade(self):
        entry = _make_entry()
        entry["reputation_summary"]["grade"] = "X"
        errors = self.registry.validate_entry(entry)
        self.assertTrue(any("grade" in e.lower() for e in errors))

    def test_missing_signal_schema_version(self):
        entry = _make_entry()
        del entry["supported_protocols"]["signal_schema"]
        errors = self.registry.validate_entry(entry)
        self.assertTrue(any("signal_schema" in e for e in errors))

    def test_heartbeat_interval_too_low(self):
        entry = _make_entry(heartbeat_interval=10)
        errors = self.registry.validate_entry(entry)
        self.assertTrue(any("heartbeat_interval" in e for e in errors))

    def test_heartbeat_interval_too_high(self):
        entry = _make_entry(heartbeat_interval=100000)
        errors = self.registry.validate_entry(entry)
        self.assertTrue(any("heartbeat_interval" in e for e in errors))

    def test_invalid_registrar(self):
        entry = _make_entry(registrar="invalid")
        errors = self.registry.validate_entry(entry)
        self.assertTrue(any("registrar" in e.lower() for e in errors))

    def test_missing_registration_fields(self):
        entry = _make_entry()
        del entry["registration"]["registered_at"]
        errors = self.registry.validate_entry(entry)
        self.assertTrue(any("registered_at" in e for e in errors))

    def test_empty_producer_id(self):
        entry = _make_entry(producer_id="")
        errors = self.registry.validate_entry(entry)
        self.assertTrue(len(errors) > 0)


# ===================================================================
# 4. Registry — register and retrieve
# ===================================================================

class TestRegistryOperations(unittest.TestCase):

    def setUp(self):
        self.path = _tmp_registry()
        self.registry = Registry(self.path)

    def tearDown(self):
        if os.path.exists(self.path):
            os.unlink(self.path)

    def test_register_new_producer(self):
        entry = _make_entry("prod-1")
        result, errors = self.registry.register(entry)
        self.assertEqual(errors, [])
        self.assertEqual(result["producer_id"], "prod-1")
        self.assertEqual(result["liveness"]["liveness_grade"], "ALIVE")

    def test_register_persists_to_disk(self):
        entry = _make_entry("prod-1")
        self.registry.register(entry)
        # Load from disk
        reg2 = Registry(self.path)
        p = reg2.get_producer("prod-1")
        self.assertIsNotNone(p)
        self.assertEqual(p["producer_id"], "prod-1")

    def test_get_nonexistent_returns_none(self):
        self.assertIsNone(self.registry.get_producer("nonexistent"))

    def test_remove_producer(self):
        entry = _make_entry("prod-1")
        self.registry.register(entry)
        self.assertTrue(self.registry.remove_producer("prod-1"))
        self.assertIsNone(self.registry.get_producer("prod-1"))

    def test_remove_nonexistent(self):
        self.assertFalse(self.registry.remove_producer("nonexistent"))

    def test_duplicate_registration_updates(self):
        entry = _make_entry("prod-1", score=0.50)
        self.registry.register(entry)

        entry2 = _make_entry("prod-1", score=0.70)
        result, errors = self.registry.register(entry2)
        self.assertEqual(errors, [])
        self.assertEqual(result["reputation_summary"]["score"], 0.70)
        self.assertEqual(result["registration"]["registration_version"], 2)

    def test_duplicate_preserves_registered_at(self):
        entry = _make_entry("prod-1")
        self.registry.register(entry)
        original_reg = self.registry.get_producer("prod-1")[
            "registration"]["registered_at"]

        time.sleep(0.01)
        entry2 = _make_entry("prod-1", score=0.80)
        self.registry.register(entry2)
        updated = self.registry.get_producer("prod-1")
        self.assertEqual(updated["registration"]["registered_at"],
                         original_reg)

    def test_to_dict(self):
        entry = _make_entry("prod-1")
        self.registry.register(entry)
        d = self.registry.to_dict()
        self.assertEqual(d["total_registered"], 1)
        self.assertEqual(d["registry_version"], REGISTRY_VERSION)
        self.assertIn("prod-1", d["producers"])


# ===================================================================
# 5. Registry — heartbeat
# ===================================================================

class TestHeartbeat(unittest.TestCase):

    def setUp(self):
        self.path = _tmp_registry()
        self.registry = Registry(self.path)

    def tearDown(self):
        if os.path.exists(self.path):
            os.unlink(self.path)

    def test_heartbeat_updates_liveness(self):
        entry = _make_entry("prod-1")
        self.registry.register(entry)

        result, err = self.registry.heartbeat("prod-1")
        self.assertEqual(err, "")
        self.assertEqual(result["liveness"]["liveness_grade"], "ALIVE")

    def test_heartbeat_unknown_producer(self):
        result, err = self.registry.heartbeat("nonexistent")
        self.assertIn("not registered", err)

    def test_heartbeat_updates_reputation(self):
        entry = _make_entry("prod-1", score=0.50)
        self.registry.register(entry)

        result, err = self.registry.heartbeat(
            "prod-1",
            reputation_summary={"score": 0.75, "grade": "B"})
        self.assertEqual(result["reputation_summary"]["score"], 0.75)

    def test_heartbeat_updates_proof_summary(self):
        entry = _make_entry("prod-1")
        self.registry.register(entry)

        result, err = self.registry.heartbeat(
            "prod-1",
            proof_summary={"freshness_grade": "STALE",
                           "drift_status": "DRIFTING"})
        self.assertEqual(result["proof_summary"]["freshness_grade"], "STALE")

    def test_heartbeat_resets_consecutive_misses(self):
        entry = _make_entry("prod-1")
        # Set last heartbeat to long ago
        entry["liveness"]["last_heartbeat_at"] = (
            datetime.now(timezone.utc) - timedelta(hours=2)).isoformat()
        self.registry.register(entry)

        result, err = self.registry.heartbeat("prod-1")
        self.assertEqual(result["liveness"]["consecutive_misses"], 0)


# ===================================================================
# 6. Registry — discovery queries
# ===================================================================

class TestDiscoveryFilters(unittest.TestCase):

    def setUp(self):
        self.path = _tmp_registry()
        self.registry = Registry(self.path)
        # Register 5 producers with different attributes
        self.registry.register(_make_entry(
            "alpha", grade="A", score=0.85, n_resolved=3000,
            capabilities=["crypto_signals", "proof_surface"],
            symbols=["BTC", "ETH", "SOL"]))
        self.registry.register(_make_entry(
            "beta", grade="B", score=0.67, n_resolved=500,
            capabilities=["equity_signals"],
            symbols=["NVDA", "AMD"]))
        self.registry.register(_make_entry(
            "gamma", grade="F", score=0.30, n_resolved=1000,
            capabilities=["crypto_signals"],
            symbols=["BTC", "ETH"],
            drift="DEGRADED"))
        self.registry.register(_make_entry(
            "delta", grade="C", score=0.52, n_resolved=30,
            capabilities=["forex_signals", "single_symbol"],
            symbols=["EURUSD"]))
        self.registry.register(_make_entry(
            "epsilon", grade="A", score=0.82, n_resolved=7000,
            capabilities=["crypto_signals", "equity_signals",
                          "proof_surface", "regime_detection"],
            symbols=["BTC", "ETH", "SOL", "NVDA"]))

    def tearDown(self):
        if os.path.exists(self.path):
            os.unlink(self.path)

    def test_no_filters_returns_all(self):
        result = self.registry.discover()
        self.assertEqual(result["total_matching"], 5)

    def test_filter_min_grade_b(self):
        result = self.registry.discover({
            "filters": {"min_reputation_grade": "B"}})
        ids = [p["producer_id"] for p in result["producers"]]
        self.assertIn("alpha", ids)
        self.assertIn("beta", ids)
        self.assertIn("epsilon", ids)
        self.assertNotIn("gamma", ids)
        self.assertNotIn("delta", ids)

    def test_filter_min_score(self):
        result = self.registry.discover({
            "filters": {"min_reputation_score": 0.80}})
        ids = [p["producer_id"] for p in result["producers"]]
        self.assertEqual(set(ids), {"alpha", "epsilon"})

    def test_filter_capabilities(self):
        result = self.registry.discover({
            "filters": {"capability_tags": ["crypto_signals", "proof_surface"]}})
        ids = [p["producer_id"] for p in result["producers"]]
        self.assertIn("alpha", ids)
        self.assertIn("epsilon", ids)
        self.assertNotIn("beta", ids)
        self.assertNotIn("gamma", ids)

    def test_filter_symbols(self):
        result = self.registry.discover({
            "filters": {"symbols": ["BTC", "ETH"]}})
        ids = [p["producer_id"] for p in result["producers"]]
        self.assertIn("alpha", ids)
        self.assertIn("gamma", ids)
        self.assertIn("epsilon", ids)
        self.assertNotIn("beta", ids)
        self.assertNotIn("delta", ids)

    def test_filter_max_drift(self):
        result = self.registry.discover({
            "filters": {"max_drift_status": "WATCH"}})
        ids = [p["producer_id"] for p in result["producers"]]
        self.assertNotIn("gamma", ids)  # DEGRADED excluded
        self.assertIn("alpha", ids)     # STABLE passes

    def test_filter_min_resolved(self):
        result = self.registry.discover({
            "filters": {"min_resolved_signals": 500}})
        ids = [p["producer_id"] for p in result["producers"]]
        self.assertNotIn("delta", ids)  # Only 30

    def test_combined_filters(self):
        result = self.registry.discover({
            "filters": {
                "min_reputation_grade": "B",
                "capability_tags": ["crypto_signals"],
                "symbols": ["BTC"],
            }})
        ids = [p["producer_id"] for p in result["producers"]]
        self.assertEqual(set(ids), {"alpha", "epsilon"})

    def test_filter_min_schema_version(self):
        result = self.registry.discover({
            "filters": {"min_schema_version": "1.0.0"}})
        self.assertEqual(result["total_matching"], 5)

        result = self.registry.discover({
            "filters": {"min_schema_version": "2.0.0"}})
        self.assertEqual(result["total_matching"], 0)


class TestDiscoverySorting(unittest.TestCase):

    def setUp(self):
        self.path = _tmp_registry()
        self.registry = Registry(self.path)
        self.registry.register(_make_entry("a", score=0.50, n_resolved=100))
        self.registry.register(_make_entry("b", score=0.80, n_resolved=500))
        self.registry.register(_make_entry("c", score=0.65, n_resolved=300))

    def tearDown(self):
        if os.path.exists(self.path):
            os.unlink(self.path)

    def test_sort_by_score_desc(self):
        result = self.registry.discover({
            "sort_by": "reputation_score", "sort_order": "desc"})
        ids = [p["producer_id"] for p in result["producers"]]
        self.assertEqual(ids, ["b", "c", "a"])

    def test_sort_by_score_asc(self):
        result = self.registry.discover({
            "sort_by": "reputation_score", "sort_order": "asc"})
        ids = [p["producer_id"] for p in result["producers"]]
        self.assertEqual(ids, ["a", "c", "b"])

    def test_sort_by_n_resolved(self):
        result = self.registry.discover({
            "sort_by": "n_resolved", "sort_order": "desc"})
        ids = [p["producer_id"] for p in result["producers"]]
        self.assertEqual(ids, ["b", "c", "a"])

    def test_pagination_limit(self):
        result = self.registry.discover({"limit": 2})
        self.assertEqual(result["returned"], 2)
        self.assertEqual(result["total_matching"], 3)

    def test_pagination_offset(self):
        result = self.registry.discover({
            "sort_by": "reputation_score", "sort_order": "desc",
            "limit": 1, "offset": 1})
        self.assertEqual(result["returned"], 1)
        self.assertEqual(result["producers"][0]["producer_id"], "c")


# ===================================================================
# 7. Discovery — trust verdict filter
# ===================================================================

class TestTrustVerdictFilter(unittest.TestCase):

    def setUp(self):
        self.path = _tmp_registry()
        self.registry = Registry(self.path)

        e1 = _make_entry("trusted", score=0.85)
        e1["trust_snapshot"] = {"trust_verdict": "TRUST"}
        self.registry.register(e1)

        e2 = _make_entry("cautious", score=0.60)
        e2["trust_snapshot"] = {"trust_verdict": "TRUST_WITH_CAUTION"}
        self.registry.register(e2)

        e3 = _make_entry("untrusted", score=0.30)
        e3["trust_snapshot"] = {"trust_verdict": "DO_NOT_TRUST"}
        self.registry.register(e3)

    def tearDown(self):
        if os.path.exists(self.path):
            os.unlink(self.path)

    def test_filter_trust_only(self):
        result = self.registry.discover({
            "filters": {"trust_verdict": ["TRUST"]}})
        ids = [p["producer_id"] for p in result["producers"]]
        self.assertEqual(ids, ["trusted"])

    def test_filter_multiple_verdicts(self):
        result = self.registry.discover({
            "filters": {"trust_verdict": ["TRUST", "TRUST_WITH_CAUTION"]}})
        ids = {p["producer_id"] for p in result["producers"]}
        self.assertEqual(ids, {"trusted", "cautious"})

    def test_exclude_do_not_trust(self):
        result = self.registry.discover({
            "filters": {"trust_verdict": ["TRUST", "TRUST_WITH_CAUTION",
                                          "INSUFFICIENT_EVIDENCE"]}})
        ids = [p["producer_id"] for p in result["producers"]]
        self.assertNotIn("untrusted", ids)


# ===================================================================
# 8. Liveness downgrade timing
# ===================================================================

class TestLivenessDowngrade(unittest.TestCase):

    def setUp(self):
        self.path = _tmp_registry()
        self.registry = Registry(self.path)

    def tearDown(self):
        if os.path.exists(self.path):
            os.unlink(self.path)

    def test_fresh_producer_alive(self):
        entry = _make_entry("prod-1", heartbeat_interval=900)
        self.registry.register(entry)
        p = self.registry.get_producer("prod-1")
        self.assertEqual(p["liveness"]["liveness_grade"], "ALIVE")

    def test_stale_producer_degrades(self):
        entry = _make_entry("prod-1", heartbeat_interval=900)
        self.registry.register(entry)
        # Manually set last heartbeat to 20 minutes ago
        self.registry._producers["prod-1"]["liveness"]["last_heartbeat_at"] = (
            datetime.now(timezone.utc) - timedelta(minutes=20)).isoformat()
        p = self.registry.get_producer("prod-1")
        self.assertEqual(p["liveness"]["liveness_grade"], "DEGRADED")

    def test_very_stale_unresponsive(self):
        entry = _make_entry("prod-1", heartbeat_interval=900)
        self.registry.register(entry)
        self.registry._producers["prod-1"]["liveness"]["last_heartbeat_at"] = (
            datetime.now(timezone.utc) - timedelta(hours=2)).isoformat()
        p = self.registry.get_producer("prod-1")
        self.assertEqual(p["liveness"]["liveness_grade"], "UNRESPONSIVE")

    def test_update_liveness_grades_batch(self):
        entry = _make_entry("prod-1", heartbeat_interval=900)
        self.registry.register(entry)
        self.registry._producers["prod-1"]["liveness"]["last_heartbeat_at"] = (
            datetime.now(timezone.utc) - timedelta(hours=2)).isoformat()

        self.registry.update_liveness_grades()
        raw = self.registry._producers["prod-1"]
        self.assertEqual(raw["liveness"]["liveness_grade"], "UNRESPONSIVE")

    def test_liveness_filter_in_discovery(self):
        # Register two producers: one alive, one stale
        self.registry.register(_make_entry("fresh", heartbeat_interval=900))
        stale = _make_entry("stale", heartbeat_interval=900)
        self.registry.register(stale)
        self.registry._producers["stale"]["liveness"]["last_heartbeat_at"] = (
            datetime.now(timezone.utc) - timedelta(hours=2)).isoformat()

        result = self.registry.discover({
            "filters": {"liveness_grade": "ALIVE"}})
        ids = [p["producer_id"] for p in result["producers"]]
        self.assertIn("fresh", ids)
        self.assertNotIn("stale", ids)


# ===================================================================
# 9. Comparison matrix
# ===================================================================

class TestComparisonMatrix(unittest.TestCase):

    def test_compare_two_producers(self):
        p1 = _make_entry("alpha", grade="A", score=0.85, n_resolved=3000,
                          symbols=["BTC", "ETH", "SOL"])
        p2 = _make_entry("beta", grade="C", score=0.52, n_resolved=500,
                          symbols=["BTC", "ETH"])
        matrix = compare_producers([p1, p2])
        self.assertEqual(matrix["n_compared"], 2)
        self.assertEqual(matrix["rankings"]["by_reputation"],
                         ["alpha", "beta"])
        self.assertEqual(matrix["overlap"]["common_symbols"], ["BTC", "ETH"])
        self.assertEqual(matrix["recommendation"]["best_overall"], "alpha")

    def test_compare_empty(self):
        matrix = compare_producers([])
        self.assertIn("error", matrix)

    def test_compare_single(self):
        p1 = _make_entry("solo", symbols=["BTC"])
        matrix = compare_producers([p1])
        self.assertEqual(matrix["n_compared"], 1)
        self.assertEqual(matrix["recommendation"]["best_overall"], "solo")

    def test_compare_all_symbols_union(self):
        p1 = _make_entry("a", symbols=["BTC", "ETH"])
        p2 = _make_entry("b", symbols=["SOL", "LINK"])
        matrix = compare_producers([p1, p2])
        self.assertEqual(set(matrix["overlap"]["all_symbols"]),
                         {"BTC", "ETH", "SOL", "LINK"})
        self.assertEqual(matrix["overlap"]["common_symbols"], [])

    def test_ranking_by_volume(self):
        p1 = _make_entry("low", n_resolved=100)
        p2 = _make_entry("high", n_resolved=5000)
        matrix = compare_producers([p1, p2])
        self.assertEqual(matrix["rankings"]["by_volume"], ["high", "low"])


# ===================================================================
# 10. Format output
# ===================================================================

class TestFormatOutput(unittest.TestCase):

    def test_format_producer_summary(self):
        entry = _make_entry("test-prod", grade="B", score=0.67)
        text = format_producer_summary(entry)
        self.assertIn("test-prod", text)
        self.assertIn("B", text)
        self.assertIn("0.670", text)

    def test_format_comparison(self):
        p1 = _make_entry("a", grade="A", score=0.85)
        p2 = _make_entry("b", grade="C", score=0.52)
        matrix = compare_producers([p1, p2])
        text = format_comparison(matrix)
        self.assertIn("Producer Comparison", text)
        self.assertIn("a", text)
        self.assertIn("b", text)

    def test_format_with_trust_snapshot(self):
        entry = _make_entry("trusted")
        entry["trust_snapshot"] = {
            "trust_verdict": "TRUST",
            "trust_grade": "A",
            "trust_score": 0.93,
        }
        text = format_producer_summary(entry)
        self.assertIn("TRUST", text)


# ===================================================================
# 11. Producer entry builder
# ===================================================================

class TestBuildProducerEntry(unittest.TestCase):

    def test_minimal_config(self):
        config = {
            "producer_id": "test",
            "capabilities": ["crypto_signals"],
            "symbol_coverage": {"symbols": ["BTC"]},
            "reputation_summary": {
                "score": 0.50, "grade": "C",
                "accuracy": 0.51, "n_resolved": 100,
            },
            "supported_protocols": {"signal_schema": "1.0.0"},
            "liveness": {"heartbeat_interval_seconds": 900},
            "registration": {
                "registered_at": "2026-03-29T00:00:00+00:00",
                "registrar": "self_attestation",
                "registration_version": 1,
            },
        }
        entry = build_producer_entry(config)
        self.assertEqual(entry["producer_id"], "test")
        self.assertEqual(entry["symbol_coverage"]["symbol_count"], 1)

    def test_defaults_filled(self):
        config = {"producer_id": "bare"}
        entry = build_producer_entry(config)
        self.assertEqual(entry["producer_id"], "bare")
        self.assertIn("liveness", entry)
        self.assertIn("registration", entry)

    def test_symbol_count_auto(self):
        config = {
            "producer_id": "test",
            "symbol_coverage": {"symbols": ["BTC", "ETH", "SOL"]},
        }
        entry = build_producer_entry(config)
        self.assertEqual(entry["symbol_coverage"]["symbol_count"], 3)


# ===================================================================
# 12. Config validation
# ===================================================================

class TestValidateConfig(unittest.TestCase):

    def test_valid_config(self):
        config = _make_entry("valid")
        errors = validate_config(config)
        self.assertEqual(errors, [])

    def test_invalid_config(self):
        config = {"producer_id": ""}
        errors = validate_config(config)
        self.assertTrue(len(errors) > 0)


# ===================================================================
# 13. Empty registry
# ===================================================================

class TestEmptyRegistry(unittest.TestCase):

    def setUp(self):
        self.path = _tmp_registry()
        self.registry = Registry(self.path)

    def tearDown(self):
        if os.path.exists(self.path):
            os.unlink(self.path)

    def test_discover_empty(self):
        result = self.registry.discover()
        self.assertEqual(result["total_matching"], 0)
        self.assertEqual(result["producers"], [])

    def test_get_from_empty(self):
        self.assertIsNone(self.registry.get_producer("nonexistent"))

    def test_heartbeat_empty(self):
        result, err = self.registry.heartbeat("nonexistent")
        self.assertIn("not registered", err)


# ===================================================================
# 14. Malformed input handling
# ===================================================================

class TestMalformedInput(unittest.TestCase):

    def setUp(self):
        self.path = _tmp_registry()
        self.registry = Registry(self.path)

    def tearDown(self):
        if os.path.exists(self.path):
            os.unlink(self.path)

    def test_register_empty_dict(self):
        result, errors = self.registry.register({})
        self.assertTrue(len(errors) > 0)

    def test_register_non_dict_capabilities(self):
        entry = _make_entry("test")
        entry["capabilities"] = "not_a_list"
        errors = self.registry.validate_entry(entry)
        self.assertTrue(any("capabilities" in e for e in errors))

    def test_register_negative_score(self):
        entry = _make_entry("test", score=-0.5)
        errors = self.registry.validate_entry(entry)
        self.assertTrue(any("score" in e.lower() for e in errors))

    def test_register_missing_liveness(self):
        entry = _make_entry("test")
        del entry["liveness"]
        errors = self.registry.validate_entry(entry)
        self.assertTrue(any("liveness" in e for e in errors))

    def test_load_corrupted_file(self):
        with open(self.path, "w") as f:
            f.write("not json")
        reg = Registry(self.path)
        # Should not crash
        self.assertEqual(len(reg._producers), 0)


# ===================================================================
# 15. Cross-schema compatibility
# ===================================================================

class TestCrossSchemaCompat(unittest.TestCase):

    def test_reputation_grades_match_resolution_protocol(self):
        """Grades must match pf-resolution-protocol thresholds."""
        expected = {"A", "B", "C", "D", "F"}
        self.assertEqual(set(GRADE_ORDER.keys()), expected)

    def test_liveness_grades_defined(self):
        expected = {"ALIVE", "DEGRADED", "UNRESPONSIVE", "UNKNOWN"}
        self.assertEqual(set(LIVENESS_ORDER.keys()), expected)

    def test_drift_statuses_match_proof_protocol(self):
        """Drift statuses must match pf-proof-protocol."""
        expected = {"STABLE", "WATCH", "DRIFTING", "DEGRADED", "UNKNOWN"}
        self.assertEqual(set(DRIFT_ORDER.keys()), expected)

    def test_capabilities_include_core_types(self):
        self.assertIn("crypto_signals", VALID_CAPABILITIES)
        self.assertIn("equity_signals", VALID_CAPABILITIES)
        self.assertIn("regime_detection", VALID_CAPABILITIES)
        self.assertIn("proof_surface", VALID_CAPABILITIES)
        self.assertIn("routing_policy", VALID_CAPABILITIES)

    def test_registrar_types(self):
        expected = {"self_attestation", "registry_verified",
                    "consumer_nominated"}
        self.assertEqual(VALID_REGISTRARS, expected)

    def test_symbol_pattern_matches_signal_schema(self):
        """Valid symbols match pf-signal-schema ^[A-Z0-9]+$ pattern."""
        import re
        pattern = r"^[A-Z0-9]+$"
        for sym in ["BTC", "ETH", "SOL", "LINK", "NVDA", "AMD"]:
            self.assertTrue(re.match(pattern, sym), f"{sym} should match")
        for sym in ["btc", "eth-usd", "sol_perp"]:
            self.assertFalse(re.match(pattern, sym), f"{sym} should not match")


# ===================================================================
# 16. Concurrent registration
# ===================================================================

class TestConcurrentRegistration(unittest.TestCase):

    def setUp(self):
        self.path = _tmp_registry()
        self.registry = Registry(self.path)

    def tearDown(self):
        if os.path.exists(self.path):
            os.unlink(self.path)

    def test_concurrent_register(self):
        """Multiple threads registering different producers concurrently."""
        results = {}
        errors_found = []

        def _register(pid):
            entry = _make_entry(pid)
            result, errs = self.registry.register(entry)
            if errs:
                errors_found.extend(errs)
            else:
                results[pid] = result

        threads = [threading.Thread(target=_register, args=(f"prod-{i}",))
                   for i in range(10)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        self.assertEqual(len(errors_found), 0)
        self.assertEqual(len(results), 10)
        # All should be retrievable
        for i in range(10):
            p = self.registry.get_producer(f"prod-{i}")
            self.assertIsNotNone(p)

    def test_concurrent_heartbeat(self):
        """Multiple threads sending heartbeats concurrently."""
        entry = _make_entry("shared")
        self.registry.register(entry)

        errors_found = []

        def _heartbeat():
            _, err = self.registry.heartbeat("shared")
            if err:
                errors_found.append(err)

        threads = [threading.Thread(target=_heartbeat) for _ in range(20)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        self.assertEqual(len(errors_found), 0)
        p = self.registry.get_producer("shared")
        self.assertEqual(p["liveness"]["liveness_grade"], "ALIVE")

    def test_concurrent_register_same_id(self):
        """Multiple threads registering the same producer ID."""
        results = []

        def _register(score):
            entry = _make_entry("same-id", score=score)
            result, errs = self.registry.register(entry)
            if not errs:
                results.append(result)

        threads = [threading.Thread(target=_register,
                                    args=(0.5 + i * 0.05,))
                   for i in range(5)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        # Should all succeed, last one wins
        p = self.registry.get_producer("same-id")
        self.assertIsNotNone(p)


# ===================================================================
# 17. Offline query
# ===================================================================

class TestOfflineQuery(unittest.TestCase):

    def setUp(self):
        self.path = _tmp_registry()
        registry = Registry(self.path)
        registry.register(_make_entry("a", grade="A", score=0.85))
        registry.register(_make_entry("b", grade="C", score=0.52))

    def tearDown(self):
        if os.path.exists(self.path):
            os.unlink(self.path)

    def test_offline_query_all(self):
        args = argparse.Namespace(
            min_grade=None, min_score=None, capabilities=None,
            symbols=None, liveness=None, min_schema=None,
            trust_verdict=None, max_drift=None, min_resolved=None,
            sort="reputation_score", order="desc", limit=50)
        result = query_offline(self.path, args)
        self.assertEqual(result["total_matching"], 2)

    def test_offline_query_filtered(self):
        args = argparse.Namespace(
            min_grade="B", min_score=None, capabilities=None,
            symbols=None, liveness=None, min_schema=None,
            trust_verdict=None, max_drift=None, min_resolved=None,
            sort="reputation_score", order="desc", limit=50)
        result = query_offline(self.path, args)
        self.assertEqual(result["total_matching"], 1)
        self.assertEqual(result["producers"][0]["producer_id"], "a")


# ===================================================================
# 18. Schema validation of protocol JSON
# ===================================================================

class TestProtocolSchemaValidation(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        schema_path = os.path.join(_dir, "discovery_protocol.json")
        with open(schema_path) as f:
            cls.schema = json.load(f)

    def test_schema_is_valid_json_schema(self):
        self.assertEqual(self.schema["$schema"],
                         "https://json-schema.org/draft/2020-12/schema")

    def test_schema_has_required_defs(self):
        defs = set(self.schema.get("$defs", {}).keys())
        required_defs = {
            "producer_entry", "reputation_summary", "liveness_config",
            "registration_metadata", "discovery_query", "discovery_response",
            "heartbeat_request", "registry", "capability_tag",
            "symbol_coverage", "supported_protocols", "proof_summary",
            "reputation_grade", "freshness_grade", "drift_status",
            "trust_verdict", "liveness_grade",
        }
        self.assertTrue(required_defs.issubset(defs),
                        f"Missing: {required_defs - defs}")

    def test_producer_entry_has_required_fields(self):
        pe = self.schema["$defs"]["producer_entry"]
        required = set(pe.get("required", []))
        expected = {"producer_id", "capabilities", "symbol_coverage",
                    "reputation_summary", "supported_protocols",
                    "liveness", "registration"}
        self.assertEqual(required, expected)

    def test_registry_has_required_fields(self):
        reg = self.schema["$defs"]["registry"]
        required = set(reg.get("required", []))
        self.assertIn("producers", required)
        self.assertIn("total_registered", required)


class TestSchemaValidateExamples(unittest.TestCase):
    """Validate example files against the discovery protocol schema."""

    @classmethod
    def setUpClass(cls):
        try:
            from jsonschema import Draft202012Validator
            cls.has_jsonschema = True
            schema_path = os.path.join(_dir, "discovery_protocol.json")
            with open(schema_path) as f:
                full_schema = json.load(f)
            # Build producer entry validator
            entry_def = full_schema["$defs"]["producer_entry"]
            cls.entry_schema = {
                "$schema": "https://json-schema.org/draft/2020-12/schema",
                "$defs": full_schema["$defs"],
                **entry_def,
            }
            cls.validator = Draft202012Validator(cls.entry_schema)
        except ImportError:
            cls.has_jsonschema = False

    def _validate_example(self, filename):
        if not self.has_jsonschema:
            self.skipTest("jsonschema not available")
        path = os.path.join(_dir, "example_discovery", filename)
        with open(path) as f:
            data = json.load(f)
        errors = list(self.validator.iter_errors(data))
        self.assertEqual(len(errors), 0,
                         f"Schema errors in {filename}: "
                         f"{[e.message for e in errors]}")

    def test_producer_alpha_validates(self):
        self._validate_example("producer_alpha.json")

    def test_producer_beta_validates(self):
        self._validate_example("producer_beta.json")

    def test_producer_gamma_validates(self):
        self._validate_example("producer_gamma.json")

    def test_producer_delta_validates(self):
        self._validate_example("producer_delta.json")

    def test_producer_epsilon_validates(self):
        self._validate_example("producer_epsilon.json")


# ===================================================================
# 19. HTTP handler integration
# ===================================================================

class TestHTTPHandler(unittest.TestCase):
    """Test HTTP endpoints via the actual server."""

    @classmethod
    def setUpClass(cls):
        cls.data_path = _tmp_registry()
        cls.server, cls.checker = create_server(
            port=0, data_path=cls.data_path, liveness_interval=999)
        # Get assigned port
        cls.port = cls.server.server_address[1]
        cls.base = f"http://localhost:{cls.port}"
        cls.thread = threading.Thread(target=cls.server.serve_forever)
        cls.thread.daemon = True
        cls.thread.start()
        time.sleep(0.1)

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.checker.stop()
        if os.path.exists(cls.data_path):
            os.unlink(cls.data_path)

    def _post(self, path, data):
        body = json.dumps(data).encode()
        req = Request(f"{self.base}{path}", data=body, method="POST")
        req.add_header("Content-Type", "application/json")
        try:
            with urlopen(req, timeout=5) as resp:
                return resp.status, json.loads(resp.read())
        except HTTPError as e:
            return e.code, json.loads(e.read())

    def _get(self, path):
        req = Request(f"{self.base}{path}")
        try:
            with urlopen(req, timeout=5) as resp:
                return resp.status, json.loads(resp.read())
        except HTTPError as e:
            return e.code, json.loads(e.read())

    def test_health_endpoint(self):
        status, data = self._get("/health")
        self.assertEqual(status, 200)
        self.assertEqual(data["status"], "ok")

    def test_register_via_http(self):
        entry = _make_entry("http-test-1")
        status, data = self._post("/register", entry)
        self.assertEqual(status, 201)
        self.assertEqual(data["status"], "registered")

    def test_get_producer_via_http(self):
        entry = _make_entry("http-test-2")
        self._post("/register", entry)
        status, data = self._get("/producers/http-test-2")
        self.assertEqual(status, 200)
        self.assertEqual(data["producer_id"], "http-test-2")

    def test_get_nonexistent_404(self):
        status, data = self._get("/producers/nonexistent")
        self.assertEqual(status, 404)

    def test_discover_via_http(self):
        entry = _make_entry("http-test-3", grade="A", score=0.90)
        self._post("/register", entry)
        status, data = self._get("/producers?min_reputation_grade=A")
        self.assertEqual(status, 200)
        ids = [p["producer_id"] for p in data["producers"]]
        self.assertIn("http-test-3", ids)

    def test_heartbeat_via_http(self):
        entry = _make_entry("http-hb-1")
        self._post("/register", entry)
        status, data = self._post("/heartbeat", {
            "producer_id": "http-hb-1",
            "timestamp": datetime.now(timezone.utc).isoformat(),
        })
        self.assertEqual(status, 200)
        self.assertEqual(data["status"], "heartbeat_accepted")

    def test_heartbeat_unknown_404(self):
        status, data = self._post("/heartbeat", {
            "producer_id": "unknown",
            "timestamp": datetime.now(timezone.utc).isoformat(),
        })
        self.assertEqual(status, 404)

    def test_register_invalid_400(self):
        status, data = self._post("/register", {"producer_id": ""})
        self.assertEqual(status, 400)

    def test_discover_with_filters(self):
        entry = _make_entry("http-filter-1",
                            capabilities=["crypto_signals", "proof_surface"],
                            symbols=["BTC", "ETH"])
        self._post("/register", entry)
        status, data = self._get(
            "/producers?capability_tags=crypto_signals&symbols=BTC")
        self.assertEqual(status, 200)


# ===================================================================
# 20. LivenessChecker thread
# ===================================================================

class TestLivenessCheckerThread(unittest.TestCase):

    def test_checker_runs(self):
        path = _tmp_registry()
        registry = Registry(path)
        entry = _make_entry("test-lc", heartbeat_interval=60)
        registry.register(entry)
        # Set last heartbeat to 5 minutes ago (beyond 2x of 60s interval)
        registry._producers["test-lc"]["liveness"]["last_heartbeat_at"] = (
            datetime.now(timezone.utc) - timedelta(seconds=300)).isoformat()

        checker = LivenessChecker(registry, interval=1)
        checker.start()
        time.sleep(1.5)
        checker.stop()
        checker.join(timeout=2)

        raw = registry._producers["test-lc"]
        self.assertEqual(raw["liveness"]["liveness_grade"], "UNRESPONSIVE")

        if os.path.exists(path):
            os.unlink(path)


# ===================================================================
# 21. Edge cases
# ===================================================================

class TestEdgeCases(unittest.TestCase):

    def setUp(self):
        self.path = _tmp_registry()
        self.registry = Registry(self.path)

    def tearDown(self):
        if os.path.exists(self.path):
            os.unlink(self.path)

    def test_producer_id_max_length(self):
        entry = _make_entry("a" * 128)
        errors = self.registry.validate_entry(entry)
        self.assertEqual(errors, [])

    def test_producer_id_too_long(self):
        entry = _make_entry("a" * 129)
        errors = self.registry.validate_entry(entry)
        self.assertTrue(len(errors) > 0)

    def test_many_symbols(self):
        syms = [f"SYM{i}" for i in range(100)]
        entry = _make_entry("many-syms", symbols=syms)
        result, errors = self.registry.register(entry)
        self.assertEqual(errors, [])
        self.assertEqual(
            result["symbol_coverage"]["symbol_count"], 100)

    def test_all_capabilities(self):
        entry = _make_entry("all-caps",
                            capabilities=list(VALID_CAPABILITIES))
        errors = self.registry.validate_entry(entry)
        self.assertEqual(errors, [])

    def test_heartbeat_interval_boundaries(self):
        # Minimum: 60
        entry = _make_entry("min-hb", heartbeat_interval=60)
        errors = self.registry.validate_entry(entry)
        self.assertEqual(errors, [])

        # Maximum: 86400
        entry = _make_entry("max-hb", heartbeat_interval=86400)
        errors = self.registry.validate_entry(entry)
        self.assertEqual(errors, [])

    def test_score_boundary_zero(self):
        entry = _make_entry("zero-score", score=0.0, grade="F")
        errors = self.registry.validate_entry(entry)
        self.assertEqual(errors, [])

    def test_score_boundary_one(self):
        entry = _make_entry("max-score", score=1.0, grade="A")
        errors = self.registry.validate_entry(entry)
        self.assertEqual(errors, [])

    def test_discover_with_no_matching_filters(self):
        self.registry.register(_make_entry("only-one"))
        result = self.registry.discover({
            "filters": {"min_reputation_score": 0.99}})
        self.assertEqual(result["total_matching"], 0)


if __name__ == "__main__":
    unittest.main()
