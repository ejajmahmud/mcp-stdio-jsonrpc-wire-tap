"""Unit tests for mcp-stdio-jsonrpc-wire-tap."""
import io
import json
import unittest
from contextlib import redirect_stdout

from mcp_stdio_jsonrpc_wire_tap import WireTapError, inspect_wire_stream, percentile
from mcp_stdio_jsonrpc_wire_tap.cli import main as cli_main


class TestMcpStdioJsonrpcWireTap(unittest.TestCase):
    def test_healthy_stream_pairs_calls_and_computes_p95(self) -> None:
        lines = [
            json.dumps({"ts_ms": 0, "jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "a"}}),
            json.dumps({"ts_ms": 10, "jsonrpc": "2.0", "id": 1, "result": {}}),
            json.dumps({"ts_ms": 20, "jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": {"name": "a"}}),
            json.dumps({"ts_ms": 120, "jsonrpc": "2.0", "id": 2, "result": {}}),
        ]
        rep = inspect_wire_stream("\n".join(lines))
        self.assertTrue(rep.healthy)
        self.assertEqual(len(rep.paired_calls), 2)
        self.assertAlmostEqual(rep.p50_latency_ms, 55.0)
        self.assertAlmostEqual(rep.p95_latency_ms, 95.5)

    def test_detects_orphaned_and_unsolicited_ids(self) -> None:
        lines = [
            json.dumps({"jsonrpc": "2.0", "id": "r1", "method": "tools/list"}),
            json.dumps({"jsonrpc": "2.0", "id": "r99", "result": {}}),
        ]
        rep = inspect_wire_stream("\n".join(lines))
        self.assertFalse(rep.healthy)
        codes = {v.code for v in rep.violations}
        self.assertIn("ORPHANED_REQUEST", codes)
        self.assertIn("UNSOLICITED_RESPONSE", codes)

    def test_detects_malformed_json_ambiguous_response_and_dup_id(self) -> None:
        lines = [
            "{bad json",
            json.dumps({"jsonrpc": "1.0", "id": 1, "method": "ping"}),
            json.dumps({"jsonrpc": "2.0", "id": 1, "method": "ping"}),
            json.dumps({"jsonrpc": "2.0", "id": 1, "result": {}, "error": {"code": -1, "message": "oops"}}),
        ]
        rep = inspect_wire_stream("\n".join(lines))
        codes = {v.code for v in rep.violations}
        self.assertIn("MALFORMED_JSON", codes)
        self.assertIn("INVALID_JSONRPC_VERSION", codes)
        self.assertIn("DUPLICATE_INFLIGHT_ID", codes)
        self.assertIn("AMBIGUOUS_RESPONSE", codes)

    def test_error_response_and_negative_latency_tracked(self) -> None:
        lines = [
            json.dumps({"ts_ms": 500, "jsonrpc": "2.0", "id": 7, "method": "tools/call", "params": {"name": "fail"}}),
            json.dumps({"ts_ms": 400, "jsonrpc": "2.0", "id": 7, "error": {"code": -32000, "message": "boom"}}),
        ]
        rep = inspect_wire_stream("\n".join(lines))
        self.assertEqual(rep.tool_stats["fail"]["errors"], 1)
        self.assertIn("NEGATIVE_LATENCY", {v.code for v in rep.violations})

    def test_empty_stream_and_percentile_validation(self) -> None:
        with self.assertRaises(WireTapError):
            inspect_wire_stream("   \n")
        with self.assertRaises(WireTapError):
            percentile([1.0, 2.0], 105.0)

    def test_cli_demo_json_captures_orphan(self) -> None:
        buf = io.StringIO()
        with redirect_stdout(buf):
            code = cli_main(["--demo", "--json"])
        self.assertEqual(code, 2)
        payload = json.loads(buf.getvalue())
        self.assertEqual(len(payload["orphaned_requests"]), 1)
        self.assertEqual(payload["orphaned_requests"][0]["tool_name"], "hang_tool")
