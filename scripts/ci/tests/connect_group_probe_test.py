"""Regression tests for lib/connect_group_probe.py against a fake Kafka broker (stdlib only).

The fake broker answers FindCoordinator v0 and DescribeGroups v0 with byte layouts taken from the
Kafka protocol specification, so encoding and decoding are checked without a running cluster.
Run by scripts/ci/tests/stack_health.bats in Phase 4.
"""

from __future__ import annotations

import contextlib
import importlib.util
import io
import socket
import struct
import threading
import unittest
from pathlib import Path

LIB = Path(__file__).resolve().parent.parent / "lib" / "connect_group_probe.py"
spec = importlib.util.spec_from_file_location("connect_group_probe", LIB)
probe = importlib.util.module_from_spec(spec)
assert spec.loader is not None
spec.loader.exec_module(probe)


def kstring(value: str) -> bytes:
    raw = value.encode()
    return struct.pack(">h", len(raw)) + raw


def kbytes(value: bytes) -> bytes:
    return struct.pack(">i", len(value)) + value


class FakeBroker:
    """Serves one canned response per request, keyed by API key, on 127.0.0.1."""

    def __init__(self, responses: dict[int, bytes]) -> None:
        self.responses = responses
        self.requests: list[tuple[int, int, bytes]] = []
        self.server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.server.bind(("127.0.0.1", 0))
        self.server.listen()
        self.port = self.server.getsockname()[1]
        self.thread = threading.Thread(target=self.serve, daemon=True)
        self.thread.start()

    def serve(self) -> None:
        while True:
            try:
                conn, _ = self.server.accept()
            except OSError:
                return
            with conn:
                size = struct.unpack(">i", conn.recv(4, socket.MSG_WAITALL))[0]
                frame = conn.recv(size, socket.MSG_WAITALL)
                api_key, version, correlation_id = struct.unpack(">hhi", frame[:8])
                self.requests.append((api_key, version, frame[8:]))
                body = struct.pack(">i", correlation_id) + self.responses[api_key](self.port)
                conn.sendall(struct.pack(">i", len(body)) + body)

    def close(self) -> None:
        self.server.close()


def coordinator_response(error: int = 0):
    return lambda port: struct.pack(">hi", error, 2) + kstring("127.0.0.1") + struct.pack(">i", port)


def describe_response(state: str, members: list[tuple[str, str]], error: int = 0):
    def build(_port: int) -> bytes:
        body = struct.pack(">i", 1) + struct.pack(">h", error) + kstring("cdc-connect-cluster")
        body += kstring(state) + kstring("connect") + kstring("sessioned")
        body += struct.pack(">i", len(members))
        for client_id, host in members:
            body += kstring(f"{client_id}-uuid") + kstring(client_id) + kstring(host)
            body += kbytes(b"\x00\x01metadata") + kbytes(b"")
        return body

    return build


def run_probe(port: int) -> tuple[int, str]:
    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        code = probe.main(["probe", "cdc-connect-cluster", f"127.0.0.1:{port}"])
    return code, out.getvalue()


class ConnectGroupProbeTest(unittest.TestCase):
    def test_reports_group_state_and_every_member(self) -> None:
        members = [("connect-1", "/10.0.0.1"), ("connect-2", "/10.0.0.2"), ("connect-3", "/10.0.0.3")]
        broker = FakeBroker({10: coordinator_response(), 15: describe_response("Stable", members)})
        try:
            code, output = run_probe(broker.port)
        finally:
            broker.close()
        self.assertEqual(code, 0)
        self.assertEqual(
            output.splitlines(),
            [
                "group=cdc-connect-cluster error=0 state=Stable protocol_type=connect",
                "member client_id=connect-1 host=/10.0.0.1",
                "member client_id=connect-2 host=/10.0.0.2",
                "member client_id=connect-3 host=/10.0.0.3",
            ],
        )
        self.assertEqual([(api, version) for api, version, _ in broker.requests], [(10, 0), (15, 0)])
        find_body = broker.requests[0][2]
        self.assertTrue(find_body.endswith(kstring("cdc-connect-cluster")))
        describe_body = broker.requests[1][2]
        self.assertTrue(describe_body.endswith(struct.pack(">i", 1) + kstring("cdc-connect-cluster")))

    def test_coordinator_error_is_reported_and_fails(self) -> None:
        broker = FakeBroker({10: coordinator_response(error=15)})
        try:
            code, output = run_probe(broker.port)
        finally:
            broker.close()
        self.assertEqual(code, 1)
        self.assertIn("FindCoordinator error 15", output)

    def test_unreachable_broker_fails(self) -> None:
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        code, output = run_probe(port)
        self.assertEqual(code, 1)
        self.assertIn(f"ERROR: 127.0.0.1:{port}:", output)

    def test_truncated_response_is_rejected(self) -> None:
        reader = probe.Reader(struct.pack(">h", 5) + b"ab")
        with self.assertRaises(ValueError):
            reader.string()

    def test_usage_error(self) -> None:
        err = io.StringIO()
        with contextlib.redirect_stderr(err):
            self.assertEqual(probe.main(["probe"]), 2)
        self.assertIn("usage:", err.getvalue())


if __name__ == "__main__":
    unittest.main()
