# LLM Service on Live Crypto Streams

A real-time crypto market summarization service that consumes live exchange streams, maintains sliding-window microstructure features, and serves **structured** market summaries through low-latency APIs. The system includes **latency-aware scheduling** (AIMD + queue-aware admission/degrade) to keep tail latency bounded under bursty load.

## Why this project

LLM-based summarization is useful for human-readable market context, but it is also expensive and latency-heavy, especially at p95 and p99. Live market systems must remain responsive under bursts, transient downstream slowness, and noisy traffic patterns.

This project explores a practical design pattern:

- Hot path: streaming ingest -> online features -> API responses within an SLO
- Control path: adaptive concurrency + quality degradation to protect tail latency

## Key features

- Live streaming ingest via exchange websockets (trades + best bid/ask where available)
- Sliding-window online features (NumPy ring buffers + O(1) incremental updates)
- Structured summaries returned as validated JSON (Pydantic schema)
- Low-latency serving using FastAPI (`/summary`, `/healthz`, `/metrics`)
- Latency-aware scheduling
  - AIMD controller to adapt concurrency budget
  - Queue-aware admission control and graceful degradation:
    - L2: full LLM summary
    - L1: lightweight LLM summary (smaller prompt / fewer features)
    - L0: deterministic template fallback (no LLM)
- Evaluation tooling
  - load generator for burst/ramp scenarios
  - replay mode from recorded NDJSON stream
  - metrics: p50/p95/p99, throughput, SLO violations, degradation frequency

## System overview

### Data plane

1. Ingest websocket events (trade / book-ticker)
2. Normalize events into internal schema
3. Update per-symbol rolling windows (ring buffers)
4. Compute feature snapshot on demand (or periodic refresh)
5. Summarize snapshot (LLM or fallback)
6. Serve response via HTTP API

### Control plane

- Monitors latency and queue depth
- Adjusts concurrency (AIMD)
- Switches quality level (L2 -> L1 -> L0) under overload
- Optionally rejects requests (429) when beyond safe limits

## API

### `GET /summary?symbol=BTCUSDT`

Returns a structured JSON summary for a symbol.

Example response shape:

```json
{
  "symbol": "BTCUSDT",
  "timestamp": "2026-02-03T12:34:56Z",
  "quality_level": "L1",
  "market_state": {
    "mid_price": 43125.2,
    "spread_bps": 0.8,
    "return_60s": -0.0021,
    "volatility_60s": 0.0047,
    "trade_intensity_tps": 12.3,
    "volume_per_sec": 4.8,
    "imbalance": 0.12,
    "anomaly": false
  },
  "summary": {
    "headline": "BTC stable with slightly widening spread; mild sell pressure in last minute.",
    "bullets": [
      "1m return -0.21%, volatility moderate vs 5m baseline",
      "Spread increased to 0.8 bps; liquidity slightly thinner",
      "Trade intensity 12.3 tps, net imbalance +0.12"
    ],
    "risks": [
      "If spread continues widening, volatility spikes may follow in thin liquidity."
    ]
  }
}
```

### `GET /healthz`

Health check.

### `GET /metrics`

Prometheus metrics endpoint (latency histograms, queue depth, quality level counts, SLO violations).

## Scheduling policy

This service targets a tail-latency SLO (example):

- SLO: p95 `/summary` latency <= 200 ms
- Control interval: every 5 seconds
- Signals: rolling p95 latency and queue depth

### AIMD controller (concurrency budget)

Let `C` be the allowed number of concurrent summarization tasks:

- If p95 < target and queue depth is low: `C = C + 1` (additive increase)
- If p95 > target or queue depth is high: `C = max(C_min, floor(C * beta))` (multiplicative decrease)

### Queue-aware degrade

When overload is detected:

- Degrade quality: L2 -> L1 -> L0
- Optionally apply admission control (429) if queue exceeds a hard limit
- Serve cached summaries with short TTL to avoid request storms

## Repository structure

```
src/
  app/              # FastAPI app + routes + schemas
  ingest/           # websocket ingest + normalizer
  features/         # ring buffers + online stats + feature engine
  summarize/        # LLM client + prompt + template fallback
  scheduler/        # AIMD controller + limiter + degrade logic
  eval/             # load generator + replay + metrics analysis
data/
  raw/              # optional recorded NDJSON streams
  parquet/          # Polars snapshots for offline analysis
dashboards/
  grafana.json
tests/
```

## Getting started

### Requirements

- Python 3.11+
- Recommended: uvloop on Linux for lower latency

### Install

```bash
python -m venv .venv
source .venv/bin/activate
pip install -U pip
pip install -e ".[dev]"
```

### Run the service

```bash
uvicorn src.app.main:app --reload --port 8000
```

### Run ingest and API (typical workflow)

In one terminal:

```bash
python -m src.ingest.binance_ws --symbols BTCUSDT ETHUSDT
```

In another terminal:

```bash
uvicorn src.app.main:app --port 8000
```

### Query

```bash
curl "http://localhost:8000/summary?symbol=BTCUSDT"
```

## Configuration

Example environment variables:

```bash
EXCHANGE=binance
SYMBOLS=BTCUSDT,ETHUSDT
WINDOWS_SEC=60,300
SLO_P95_MS=200
CONTROL_INTERVAL_SEC=5
LLM_ENABLED=true|false
LLM_PROVIDER=mock
LLM_LATENCY_MS=120
LLM_CACHE_TTL_SEC=2
OLLAMA_BASE_URL=http://localhost:11434
```

## Evaluation

### Load test

```bash
python -m src.eval.loadgen \
  --url "http://localhost:8000/summary?symbol=BTCUSDT" \
  --rps 50 \
  --duration 60
```

### Replay mode (deterministic)

Record NDJSON events for a time window and replay:

```bash
python -m src.eval.replay --input data/raw/sample.ndjson --speed 1.0
```

### Metrics reported

- Latency: p50, p95, p99
- Throughput: successful responses per second
- Error rates: 4xx and 5xx
- SLO violations count
- Quality level distribution (L2, L1, L0)
- Queue depth over time

## Milestone C: Scheduler + overload testing

### Scheduler behavior

- Queue + concurrency limiter (async) to bound in-flight requests
- AIMD controller adjusts concurrency based on p95 latency and queue depth
- Degrades to a deterministic template summary under overload (quality = L0)

### Prometheus metrics

- `summary_latency_ms` histogram
- `summary_queue_depth` gauge
- `summary_slo_violations_total` counter
- `summary_quality_level_total{level="L2|L0"}` counter

### Overload benchmark workflow

1) Start the API:

```bash
uvicorn src.app.main:app --port 8000
```

2) Run the benchmark (writes CSV):

```bash
python -m src.eval.overload_benchmark \\
  --url "http://localhost:8000/summary?symbol=BTCUSDT" \\
  --rps 100 \\
  --duration 60 \\
  --concurrency 50 \\
  --out benchmarks/overload.csv
```

3) Generate the plot:

```bash
python -m src.eval.plot_benchmark --input benchmarks/overload.csv --output benchmarks/overload.png
```

## Results (to fill in)

| Scenario | Policy | Max RPS (SLO-respecting) | p95 latency (ms) | SLO violations | L0 fallback rate |
| --- | --- | --- | --- | --- | --- |
| Ramp 0->X | Fixed concurrency | TBD | TBD | TBD | TBD |
| Ramp 0->X | AIMD + degrade | TBD | TBD | TBD | TBD |
| Burst | Fixed concurrency | TBD | TBD | TBD | TBD |
| Burst | AIMD + degrade | TBD | TBD | TBD | TBD |

Benchmark plot output: `benchmarks/overload.png` (generate using the workflow above).

## Milestone D: LLM summarizer (pluggable)

### Summary output contract

The summarizer must return structured JSON validated by Pydantic:

```json
{
  "headline": "string",
  "bullets": ["string"],
  "risks": ["string"]
}
```

### LLM provider selection

- `LLM_ENABLED=true` turns on the LLM path.
- `LLM_PROVIDER=mock` uses a deterministic mock with configurable latency.
- `LLM_PROVIDER=ollama` uses a local Ollama model (requires `LLM_MODEL`, optional `OLLAMA_BASE_URL`).
- `LLM_CACHE_TTL_SEC` caches summaries per symbol to avoid request storms.

### Ollama setup and sanity check

1) Pull and run the model:

```bash
ollama run gemma3
```

2) Sanity-check Ollama is reachable:

```bash
curl http://localhost:11434/api/chat -d '{
  "model": "gemma3",
  "messages": [{"role": "user", "content": "Return JSON: {\"headline\":\"ok\",\"bullets\":[],\"risks\":[]}"}],
  "stream": false,
  "format": "json"
}'
```

### Run the server and test

```bash
LLM_ENABLED=true LLM_PROVIDER=ollama LLM_MODEL=gemma3 uvicorn src.app.main:app --port 8000
```

```bash
curl "http://localhost:8000/summary?symbol=BTCUSDT"
```

### Ollama sample output

```json
{
  "symbol": "BTCUSDT",
  "timestamp": "2026-02-10T17:24:57Z",
  "price": 69669.995,
  "return_1m": 4.133944391560007e-05,
  "spread_bps": 0.0014353381243620458,
  "volume_per_sec": 0.005318500000000001,
  "anomaly": false,
  "quality": "L2",
  "summary": {
    "headline": "BTCUSDT Sees Minor Price Increase and Steady Volume",
    "bullets": [
      "Price increased to 69669.995 within the last minute.",
      "1-minute return was 4.133944391560007e-05.",
      "Spread remains relatively tight at 0.0014353381243620458.",
      "Volume per second is consistent at 0.005318500000000001."
    ],
    "risks": [
      "Market volatility is always present.",
      "Price could reverse direction quickly.",
      "Spread changes could impact trading costs."
    ]
  },
  "window_sec": 60.0,
  "trade_count_60s": 20
}
```

### Compare LLM vs template under load

1) Template-only (L0/L2 uses template):

```bash
LLM_ENABLED=false uvicorn src.app.main:app --port 8000
```

2) Mock LLM enabled:

```bash
LLM_ENABLED=true LLM_PROVIDER=mock LLM_LATENCY_MS=120 uvicorn src.app.main:app --port 8000
```

3) Run the same overload benchmark against both and compare:

```bash
python -m src.eval.overload_benchmark \
  --url "http://localhost:8000/summary?symbol=BTCUSDT" \
  --rps 100 \
  --duration 60 \
  --concurrency 50 \
  --out benchmarks/overload.csv
```

Inspect `/metrics` for latency histograms, quality level counts, and SLO violations to see scheduler behavior under load.

## Failure modes and mitigations

- Exchange disconnect: reconnect with backoff; mark symbols stale; serve cached summary
- LLM timeout or slow: degrade to L0; reduce concurrency via AIMD
- Backlog growth: admission control (429), increase cache TTL temporarily, reduce quality
- Schema-invalid LLM output: enforce JSON schema validation; retry once then fallback

## Roadmap

- Add multi-exchange ingest and unified normalization
- Persist feature snapshots to parquet (Polars) for offline analysis
- Add a cost proxy metric (LLM calls per second, tokens per second) and cost-aware scheduling
- Add anomaly detection module (CUSUM / z-score + regime labeling)
- Add dashboard and alerting rules for SLO burn-rate

## Notes and disclaimer

## Terminology

### Ring buffer

A ring buffer (circular buffer) is a fixed-size queue that overwrites the oldest entries when it fills up. Here it is used to keep only the last N seconds of trade events in memory, enabling O(1) append and fast rolling-window feature computation without unbounded growth.

This project is for systems and reliability exploration. It is not trading advice and is not intended to be a profitable strategy.
