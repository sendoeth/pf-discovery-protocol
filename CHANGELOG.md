# Changelog

## 1.0.0 (2026-03-29)

### Added
- `discovery_protocol.json` — JSON Schema (draft 2020-12) with 17 definitions covering producer registry entries, capability tags, reputation summary embedding, liveness heartbeat semantics, registration metadata, discovery queries, and versioning
- `registry_server.py` — Lightweight HTTP registry server (stdlib only)
  - POST /register for producer registration with schema validation
  - POST /heartbeat for liveness maintenance with optional reputation/proof updates
  - GET /producers for consumer discovery with 9 filter types, sorting, and pagination
  - GET /producers/{id} for individual producer detail
  - GET /health for registry health check
  - DELETE /producers/{id} for producer removal
  - Background liveness checker (configurable interval)
  - Atomic JSON persistence (temp file + os.replace)
  - Thread-safe (RLock) for concurrent access
- `register_producer.py` — Producer registration CLI
  - Config validation against schema
  - Registration with running registry server
  - Heartbeat loop with optional proof surface refresh
  - Validate-only mode
- `discover_producers.py` — Consumer discovery CLI
  - Filtered discovery queries (grade, score, capabilities, symbols, liveness, drift, trust verdict, schema version, resolved signals)
  - Sorted and paginated results
  - Producer comparison matrix (rankings, symbol overlap, recommendation)
  - Offline mode (query local registry JSON)
  - Human-readable and JSON output
- `example_discovery/` — 5 synthetic producers at different tiers
  - alpha-signals: B grade, crypto, full protocol stack, TRUST
  - beta-analytics: C grade, equity, partial protocols, TRUST_WITH_CAUTION
  - gamma-quant: F grade, crypto, DEGRADED drift, DO_NOT_TRUST
  - delta-fx: C grade, forex, cold start, INSUFFICIENT_EVIDENCE
  - epsilon-macro: A grade, crypto+equity, full stack, TRUST
  - 3 worked consumer discovery queries with expected results
- 125 tests across 21 test classes
