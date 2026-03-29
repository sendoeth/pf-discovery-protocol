# pf-discovery-protocol

Producer discovery, registration, and liveness verification protocol for the Post Fiat signal ecosystem.

Defines how consumers discover available signal producers, compare their capabilities and reputation summaries, and verify they are active — so second-consumer onboarding no longer requires out-of-band knowledge of which producers exist.

This is the **eighth companion repository** tying together the entire signal quality stack into a discoverable network.

## Companion Repos

| Repo | What it defines | Discovery integration |
|------|----------------|----------------------|
| [pf-signal-schema](https://github.com/sendoeth/pf-signal-schema) | Canonical signal format | `supported_protocols.signal_schema` version, symbol pattern validation |
| [pf-resolution-protocol](https://github.com/sendoeth/pf-resolution-protocol) | Signal resolution + reputation formula | `reputation_summary` fields (score, grade, accuracy, n_resolved) |
| [pf-routing-protocol](https://github.com/sendoeth/pf-routing-protocol) | Pre-flight routing gates | `routing_policy` capability tag, weak symbol policy |
| [pf-aggregation-protocol](https://github.com/sendoeth/pf-aggregation-protocol) | Multi-producer weighting | Consumer uses discovery to find producers for aggregation |
| [pf-proof-protocol](https://github.com/sendoeth/pf-proof-protocol) | Proof surface maintenance | `proof_summary` fields (freshness_grade, drift_status) |
| [pf-lifecycle-pipeline](https://github.com/sendoeth/pf-lifecycle-pipeline) | Live resolution pipeline | Heartbeat can pull updated reputation from proof surface |
| [pf-consumer-audit](https://github.com/sendoeth/pf-consumer-audit) | Consumer trust verification | `trust_snapshot` embedding (trust_score, trust_verdict) |

## Installation

```bash
git clone https://github.com/sendoeth/pf-discovery-protocol.git
cd pf-discovery-protocol
pip install jsonschema   # only external dependency
```

No Flask, FastAPI, or other web framework needed. The registry server uses Python stdlib `http.server`.

## Quick Start

### Start the registry server

```bash
python3 registry_server.py --port 8090 --data registry.json
```

### Register a producer

```bash
python3 register_producer.py --config example_discovery/producer_alpha.json \
  --registry http://localhost:8090
```

### Discover producers

```bash
# List all producers
python3 discover_producers.py --registry http://localhost:8090

# Filter by minimum B grade + crypto capability
python3 discover_producers.py --registry http://localhost:8090 \
  --min-grade B --capabilities crypto_signals

# Compare specific producers
python3 discover_producers.py --registry http://localhost:8090 \
  --compare alpha-signals,epsilon-macro,gamma-quant --json
```

## Architecture

```
                          ┌─────────────────────┐
                          │   Registry Server    │
                          │  (registry_server.py)│
                          │                      │
  Producer ──POST /register──►  Registry JSON    │
  Producer ──POST /heartbeat──► (atomic persist) │
                          │                      │
  Consumer ──GET /producers───► Discovery Query  │
  Consumer ──GET /producers/id── Producer Detail │
                          └─────────────────────┘

  Offline:
  Consumer ──discover_producers.py --file registry.json──► Filtered Results
```

## Registry Server (`registry_server.py`)

Lightweight HTTP server with zero external dependencies beyond jsonschema.

### Endpoints

| Method | Path | Description |
|--------|------|-------------|
| `POST` | `/register` | Register or update a producer |
| `POST` | `/heartbeat` | Producer liveness heartbeat |
| `GET` | `/producers` | Discovery query with filters |
| `GET` | `/producers/{id}` | Single producer detail |
| `GET` | `/health` | Registry health check |
| `DELETE` | `/producers/{id}` | Remove a producer |

### Discovery Query Parameters

| Parameter | Type | Description |
|-----------|------|-------------|
| `min_reputation_grade` | A/B/C/D/F | Minimum reputation grade |
| `min_reputation_score` | 0.0-1.0 | Minimum reputation score |
| `capability_tags` | comma-sep | Required capabilities (AND logic) |
| `symbols` | comma-sep | Required symbols (AND logic) |
| `liveness_grade` | ALIVE/DEGRADED/UNRESPONSIVE | Minimum liveness |
| `min_schema_version` | semver | Minimum signal schema version |
| `trust_verdict` | comma-sep | Acceptable trust verdicts |
| `max_drift_status` | STABLE/WATCH/DRIFTING/DEGRADED | Maximum drift |
| `min_resolved_signals` | integer | Minimum resolved signals |
| `sort_by` | field name | Sort field (default: reputation_score) |
| `sort_order` | asc/desc | Sort direction (default: desc) |
| `limit` | integer | Max results (default: 50) |
| `offset` | integer | Pagination offset |

### Background Liveness Checker

The server runs a background thread that periodically evaluates all registered producers and downgrades their liveness grade when heartbeats are missed:

| Liveness Grade | Condition |
|---------------|-----------|
| ALIVE | Heartbeat received within declared interval |
| DEGRADED | Heartbeat received within 2x interval |
| UNRESPONSIVE | Heartbeat beyond 2x interval or never received |
| UNKNOWN | No heartbeat interval configured |

### CLI

```bash
python3 registry_server.py --port 8090 --data registry.json --liveness-interval 30
```

## Producer Registration (`register_producer.py`)

### Register from config

```bash
python3 register_producer.py --config producer.json --registry http://localhost:8090
```

### Validate config without registering

```bash
python3 register_producer.py --config producer.json --validate-only
```

### Start heartbeat loop

```bash
# Register + heartbeat
python3 register_producer.py --config producer.json \
  --registry http://localhost:8090 --heartbeat

# Heartbeat with proof surface updates
python3 register_producer.py --heartbeat-loop --producer-id my-producer \
  --registry http://localhost:8090 --proof-surface proof_surface.json --interval 900
```

The heartbeat loop optionally reads an updated proof surface to keep the registry entry current with live reputation and drift status.

### Producer Config Format

Minimal required fields:

```json
{
  "producer_id": "my-producer",
  "capabilities": ["crypto_signals", "proof_surface"],
  "symbol_coverage": {
    "symbols": ["BTC", "ETH"],
    "symbol_count": 2
  },
  "reputation_summary": {
    "score": 0.65,
    "grade": "B",
    "accuracy": 0.55,
    "n_resolved": 500
  },
  "supported_protocols": {
    "signal_schema": "1.0.0"
  },
  "liveness": {
    "heartbeat_interval_seconds": 900
  },
  "registration": {
    "registered_at": "2026-03-29T00:00:00+00:00",
    "registrar": "self_attestation",
    "registration_version": 1
  }
}
```

## Consumer Discovery (`discover_producers.py`)

### CLI Reference

| Flag | Description |
|------|-------------|
| `--registry URL` | Registry server URL |
| `--file PATH` | Offline mode: query local registry JSON |
| `--min-grade GRADE` | Minimum reputation grade |
| `--min-score FLOAT` | Minimum reputation score |
| `--capabilities TAGS` | Required capabilities (comma-separated) |
| `--symbols SYMS` | Required symbols (comma-separated) |
| `--liveness GRADE` | Minimum liveness grade |
| `--max-drift STATUS` | Maximum drift status |
| `--min-resolved INT` | Minimum resolved signals |
| `--sort FIELD` | Sort field |
| `--order asc/desc` | Sort direction |
| `--compare IDS` | Compare specific producers (comma-separated) |
| `--producer-id ID` | Get single producer detail |
| `--json` | Output JSON |

### Comparison Mode

```bash
python3 discover_producers.py --registry http://localhost:8090 \
  --compare alpha-signals,beta-analytics,gamma-quant --json
```

Outputs a structured comparison matrix:
- Rankings by reputation, accuracy, and volume
- Symbol overlap (common symbols across all producers)
- Capability overlap
- Best overall recommendation with reasoning

### Offline Mode

Query a local registry file without a running server:

```bash
python3 discover_producers.py --file registry.json --min-grade B --json
```

## Protocol Schema (`discovery_protocol.json`)

JSON Schema (draft 2020-12) with 17 definitions:

| Definition | Description |
|-----------|-------------|
| `producer_entry` | Full producer registry entry |
| `reputation_summary` | Embedded reputation from pf-resolution-protocol |
| `proof_summary` | Proof surface status from pf-proof-protocol |
| `symbol_coverage` | Symbols covered with counts |
| `supported_protocols` | Protocol version declarations |
| `liveness_config` | Heartbeat interval, grade, misses |
| `registration_metadata` | Registration timestamp, registrar, version |
| `capability_tag` | 10 valid capability tags |
| `discovery_query` | Consumer query with filters, sort, pagination |
| `discovery_response` | Query response with producers and metadata |
| `heartbeat_request` | Heartbeat payload with optional updates |
| `registry` | Top-level registry format |
| `reputation_grade` | A/B/C/D/F (matches pf-resolution-protocol) |
| `freshness_grade` | LIVE/RECENT/STALE/EXPIRED/UNKNOWN |
| `drift_status` | STABLE/WATCH/DRIFTING/DEGRADED/UNKNOWN |
| `trust_verdict` | TRUST/TRUST_WITH_CAUTION/INSUFFICIENT_EVIDENCE/DO_NOT_TRUST/NOT_AUDITED |
| `liveness_grade` | ALIVE/DEGRADED/UNRESPONSIVE/UNKNOWN |

## Example Producers

Five synthetic producers at different tiers:

| Producer | Grade | Score | Symbols | Drift | Trust | Liveness |
|----------|-------|-------|---------|-------|-------|----------|
| epsilon-macro | A | 0.820 | BTC,ETH,SOL,LINK,NVDA,AMD,AVGO | STABLE | TRUST | 900s |
| alpha-signals | B | 0.669 | BTC,ETH,SOL,LINK | STABLE | TRUST | 900s |
| delta-fx | C | 0.580 | EURUSD | STABLE | INSUFFICIENT_EVIDENCE | 600s |
| beta-analytics | C | 0.520 | NVDA,AMD,AVGO,MRVL,TSM | WATCH | TRUST_WITH_CAUTION | 3600s |
| gamma-quant | F | 0.320 | BTC,ETH | DEGRADED | DO_NOT_TRUST | 1800s |

## Second-Consumer Onboarding Walkthrough

This is the step-by-step path for a new consumer joining the network:

### Step 1: Discover producers

```bash
# Find all crypto producers with at least B reputation and stable drift
python3 discover_producers.py --registry http://registry.example.com:8090 \
  --min-grade B --capabilities crypto_signals --max-drift WATCH --json
```

### Step 2: Compare candidates

```bash
# Side-by-side comparison of discovered producers
python3 discover_producers.py --registry http://registry.example.com:8090 \
  --compare alpha-signals,epsilon-macro --json
```

### Step 3: Audit the chosen producer

Use [pf-consumer-audit](https://github.com/sendoeth/pf-consumer-audit) to independently verify:

```bash
# Fetch proof surface from producer's published URL
curl -sL "$(python3 -c "
import json, urllib.request
resp = urllib.request.urlopen('http://registry.example.com:8090/producers/alpha-signals')
p = json.loads(resp.read())
print(p.get('proof_summary', {}).get('proof_surface_url', ''))
")" -o proof_surface.json

# Run consumer audit
python3 ../pf-consumer-audit/audit_producer.py --proof proof_surface.json --json
```

### Step 4: Start consuming signals

```bash
# Integrate via pf-signal-schema
pip install pf-signal-schema  # or clone the repo
# Parse signals using the schema version declared in the producer's registry entry
```

### Step 5: Monitor producer health

```bash
# Periodic health check via cron
*/15 * * * * python3 discover_producers.py \
  --registry http://registry.example.com:8090 \
  --producer-id alpha-signals --json | python3 -c "
import sys, json
p = json.load(sys.stdin)
liveness = p.get('liveness', {}).get('liveness_grade', 'UNKNOWN')
drift = p.get('proof_summary', {}).get('drift_status', 'UNKNOWN')
if liveness != 'ALIVE' or drift in ('DRIFTING', 'DEGRADED'):
    print(f'ALERT: {p[\"producer_id\"]} — liveness={liveness}, drift={drift}')
"
```

### Step 6: Integrate programmatically

```python
import json
from urllib.request import urlopen

# Discover producers
resp = urlopen("http://registry.example.com:8090/producers"
               "?min_reputation_grade=B&capability_tags=crypto_signals")
result = json.loads(resp.read())

for producer in result["producers"]:
    pid = producer["producer_id"]
    rep = producer["reputation_summary"]
    liveness = producer["liveness"]["liveness_grade"]
    drift = producer.get("proof_summary", {}).get("drift_status", "UNKNOWN")

    if liveness == "ALIVE" and drift in ("STABLE", "WATCH"):
        print(f"Candidate: {pid} — {rep['grade']} ({rep['score']:.3f})")
```

## Tests

```bash
python3 -m pytest tests/ -v
```

125 tests across 21 test classes covering:
- Liveness grade computation (ALIVE/DEGRADED/UNRESPONSIVE/UNKNOWN boundaries)
- Consecutive miss counting
- Semantic version comparison
- Registration validation (14 validation rules)
- Registry CRUD operations (register, retrieve, update, delete, persistence)
- Heartbeat processing (liveness reset, reputation/proof updates)
- Discovery filtering (9 filter types: grade, score, capabilities, symbols, liveness, schema version, trust verdict, drift status, resolved signals)
- Discovery sorting and pagination
- Trust verdict filtering
- Liveness downgrade timing
- Comparison matrix (rankings, symbol overlap, recommendation)
- Output formatting
- Producer entry builder
- Config validation
- Empty registry handling
- Malformed input rejection (5 malformation types)
- Cross-schema compatibility with pf-signal-schema and pf-resolution-protocol
- Concurrent registration (10 threads, 20 heartbeat threads, same-ID race)
- Offline query mode
- Protocol schema validation (17 definitions present, required fields)
- Example file schema validation (all 5 producers)
- HTTP integration tests (9 endpoint tests via live server)
- LivenessChecker background thread
- Edge cases (ID length boundaries, many symbols, score boundaries)

## License

MIT
