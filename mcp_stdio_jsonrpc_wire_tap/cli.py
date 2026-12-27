"""CLI entrypoint for mcp-stdio-jsonrpc-wire-tap."""
import argparse
import json
import sys
from pathlib import Path
from typing import List, Optional

from .core import WireTapError, inspect_wire_stream


def _demo_stream() -> str:
    frames = [
        {"ts_ms": 1000, "jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2025-03-26"}},
        {"ts_ms": 1012, "jsonrpc": "2.0", "id": 1, "result": {"capabilities": {"tools": {}}}},
        {"ts_ms": 1020, "jsonrpc": "2.0", "method": "notifications/initialized"},
        {"ts_ms": 1030, "jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": {"name": "search_repo", "arguments": {"q": "auth"}}},
        {"ts_ms": 1075, "jsonrpc": "2.0", "id": 2, "result": {"content": []}},
        {"ts_ms": 1100, "jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": {"name": "run_build", "arguments": {}}},
        {"ts_ms": 1280, "jsonrpc": "2.0", "id": 3, "result": {"content": [{"type": "text", "text": "ok"}]}},
        {"ts_ms": 1300, "jsonrpc": "2.0", "id": 4, "method": "tools/call", "params": {"name": "hang_tool", "arguments": {}}},
    ]
    return "\n".join(json.dumps(f) for f in frames) + "\n"


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        prog="mcp-stdio-jsonrpc-wire-tap",
        description="Audit MCP JSON-RPC 2.0 NDJSON stdio streams for protocol violations, orphaned IDs, and p95 latency.",
    )
    parser.add_argument("--demo", action="store_true", help="Run built-in MCP stdio trace with an orphaned tool call")
    parser.add_argument("--input", type=str, help="Path to NDJSON wire capture file")
    parser.add_argument("--json", action="store_true", help="Emit structured JSON output")
    args = parser.parse_args(argv)

    if not args.demo and not args.input:
        parser.error("Provide --demo or --input <path>")

    try:
        raw = _demo_stream() if args.demo else Path(args.input).read_text(encoding="utf-8")
        report = inspect_wire_stream(raw)
    except (OSError, ValueError, WireTapError) as exc:
        print(json.dumps({"error": str(exc)}, indent=2), file=sys.stderr)
        return 1

    if args.json:
        print(json.dumps(report.to_dict(), indent=2))
    else:
        print(
            f"healthy={report.healthy} frames={report.total_frames} paired={len(report.paired_calls)} "
            f"orphans={len(report.orphaned_requests)} violations={len(report.violations)} "
            f"p95_ms={report.p95_latency_ms}"
        )
    return 0 if report.healthy else 2


if __name__ == "__main__":
    raise SystemExit(main())
