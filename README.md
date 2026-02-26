# Genie Retry App

A smart proxy/queue for the [Databricks Genie API](https://docs.databricks.com/aws/en/genie/conversation-api), deployed as a **Databricks App** and exposed as an **MCP server**.

The Genie API has a 5 QPM (queries per minute) rate limit. Instead of letting callers hit HTTP 429 errors and back off individually, this app:

1. **Accepts requests at any rate** from multiple callers / AI agents
2. **Queues them internally** per Genie space and dispatches at ≤ 5 QPM (proactive rate control)
3. **Falls back to exponential backoff** if 429s still occur (defensive retry)
4. **Returns results** when Genie responds — callers just `await`, complexity is hidden

---

## Architecture

```
Claude Code Instance 1 ──┐
Claude Code Instance 2 ──┤  MCP (SSE transport)
Claude Code Instance 3 ──┘
                          │
                          ▼
┌──────────────────────────────────────────────────────┐
│  Databricks App: genie-retry-server (app.py)         │
│                                                      │
│  FastMCP Server                                      │
│  ├── ask_genie(space_id, question, ...)              │
│  ├── stress_test_genie(...)                          │
│  └── list_timing_configs()                           │
│                                                      │
│  Rate-Limited Queue (asyncio)                        │
│  ├── Token bucket: up to qpm req/min per space       │
│  ├── asyncio.Queue for pending requests              │
│  └── Worker dispatches at controlled rate            │
│                                                      │
│  GenieClient (genie_client.py)                       │
│  ├── Exponential backoff + jitter on 429             │
│  ├── Configurable polling until complete             │
│  └── MLflow tracing                                  │
└──────────────────────────────────────────────────────┘
                          │
                          │  Databricks Genie REST API (≤ 5 QPM)
                          ▼
                   Genie Space (your data)
```

Each Genie space gets an **independent queue and token bucket** — callers for Space A are never slowed by callers for Space B.

---

## Files

| File | Description |
|------|-------------|
| `app.py` | FastMCP server — wires tools, rate limiters, and GenieClient together |
| `genie_client.py` | `GenieClient`: synchronous Genie API client with backoff, polling, and MLflow tracing |
| `rate_limiter.py` | `GenieRateLimiter`: token bucket + asyncio FIFO queue |
| `stress_test.py` | `stress_test_api_limit()`: send N concurrent questions, returns a DataFrame |
| `config.py` | Timing profiles and credential loading |
| `app.yaml` | Databricks App command config |
| `requirements.txt` | Python dependencies |
| `.env.template` | Credential template — copy to `.env` and fill in |
| `genie_api_demo.ipynb` | Demo notebook showing GenieClient, stress testing, and trace analysis |

---

## Quickstart

### 1. Clone and install dependencies

```bash
git clone https://github.com/jen-lim_data/genie-retry-app.git
cd genie-retry-app
pip install -r requirements.txt
```

### 2. Set up credentials

```bash
cp .env.template .env
# Edit .env and fill in your Databricks host, token, and Genie space ID
```

### 3. Run locally

```bash
python app.py
# Server starts on http://localhost:8000
```

### 4. Deploy to Databricks Apps

```bash
databricks apps deploy genie-retry-server
```

---

## Connecting Claude Code

After deploying, add the server to `~/.claude/settings.json` (or `.mcp.json`):

```json
{
  "mcpServers": {
    "genie-retry": {
      "type": "sse",
      "url": "https://<your-app>.databricksapps.com/sse",
      "headers": {
        "Authorization": "Bearer <your-databricks-token>"
      }
    }
  }
}
```

Claude Code will then have access to three tools:

| Tool | Description |
|------|-------------|
| `ask_genie` | Ask a question to a Genie space. Automatically queued and rate-limited. |
| `stress_test_genie` | Send N concurrent questions to demo QPM handling. |
| `list_timing_configs` | Show available timing profiles and their parameters. |

---

## Timing Configurations

Pass `config_name` to `ask_genie` to control polling and retry behaviour:

| Name | `initial_poll_interval` | `poll_backoff_after` | `max_poll_wait` | Use case |
|------|------------------------|----------------------|-----------------|----------|
| `default` | 7 s | 120 s | 600 s | Production |
| `early_backoff` | 2 s | 5 s | 600 s | Testing — low-latency responses |
| `early_timeout` | 2 s | 120 s | 5 s | Testing — surface slow responses quickly |

---

## Using GenieClient directly (notebook / scripts)

```python
from genie_client import GenieClient
from config import TIMING_CONFIG_EARLY_BACKOFF

client = GenieClient(
    space_id="your-space-id",
    host="https://your-workspace.azuredatabricks.net",
    token="dapi...",
    timing_config=TIMING_CONFIG_EARLY_BACKOFF,  # optional
)

result = client.ask("What were last month's top accounts by revenue?")
print(result.status)   # COMPLETED
print(result.answer)
```

### Stress testing

```python
from stress_test import stress_test_api_limit

df = stress_test_api_limit(
    genie_client=client,
    question_param="account",
    num_questions=10,
    time_frame_s=30,
)
display(df)
```

---

## Credits

Based on the Genie API best-practices work by Sean Zhang. See `genie_api_demo.ipynb` for the original demo notebook.
