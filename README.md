# MCP Stdio JSON-RPC Wire Tap ⚡

<p align="center">
  <img src="assets/architecture.svg" alt="MCP Stdio JSON-RPC Wire Tap Architecture" width="100%">
</p>

<p align="center">
  <a href="https://github.com/ejajmahmud/mcp-stdio-jsonrpc-wire-tap/releases"><img src="https://img.shields.io/github/v/release/ejajmahmud/mcp-stdio-jsonrpc-wire-tap?color=blue&label=version" alt="GitHub release"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/License-MIT-blue.svg" alt="License: MIT"></a>
  <a href="https://www.python.org/"><img src="https://img.shields.io/badge/python-3.9+-3776AB.svg?style=flat&logo=python&logoColor=white" alt="Python 3.9+"></a>
  <a href="https://github.com/ejajmahmud/mcp-stdio-jsonrpc-wire-tap/actions"><img src="https://img.shields.io/badge/tests-passing-brightgreen.svg" alt="Tests"></a>
</p>

**MCP Stdio JSON-RPC Wire Tap** is a production-ready developer tool and connector: Parses raw JSON-RPC 2.0 NDJSON/stdio streams between MCP clients and servers, pairing request IDs to responses, flagging protocol violations, orphaned IDs, and p95 tool latencies.

---

## 🚀 Problem Statement

Debugging Model Context Protocol stdio integrations is painful because interleaved requests, notifications, malformed JSON lines, duplicate IDs, and stalled tool calls silently hang agents without clear latency or correlation visibility.

---

## ⚡ Architecture Flow

```mermaid
flowchart LR
    Stream["Raw MCP stdio NDJSON"] --> Parse["Frame & Timestamp Parser"]
    Parse --> Schema["JSON-RPC 2.0 Validator"]
    Schema --> Match["Request-Response ID Correlator"]
    Match --> Orphan["Orphan & Unsolicited Detector"]
    Match --> Stats["p50 / p95 Latency Profiler"]
    Orphan --> Report["WireTapReport"]
    Stats --> Report
```

---

## 📊 Performance Benchmarks

| Metric | Tail Raw Logs | Ad-hoc `jq` Filter | MCP Stdio JSON-RPC Wire Tap | Improvement |
|---|---|---|---|---|
| Req-Resp Correlation | Manual ID grep | Breaks on out-of-order | Exact in-flight ID table | **100% call pairing** |
| Orphaned Tool Calls | Silent hang | Missed | Explicit orphan list | **Instant hang diagnosis** |
| p95 Tool Latency | Unmeasured | External script | Linear-interp p95 per tool | **Pinpoints slow tools** |

---

## 🛠️ Installation & Quickstart

```bash
pip install mcp_stdio_jsonrpc_wire_tap
```

### Python API

```python
from mcp_stdio_jsonrpc_wire_tap import inspect_wire_stream

stream = '{"ts_ms": 100, "jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "read_file"}}\n{"ts_ms": 145, "jsonrpc": "2.0", "id": 1, "result": {"ok": true}}\n'
report = inspect_wire_stream(stream)
print(report.healthy, report.p95_latency_ms, report.tool_stats)
```

### CLI Usage

```bash
mcp-stdio-jsonrpc-wire-tap --help
```

---

## 📄 License

MIT License © 2026 Ejaj Mahmud
