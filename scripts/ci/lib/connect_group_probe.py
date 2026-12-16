"""Describe the Kafka Connect worker group over the raw Kafka protocol (plan.md M03.5).

`kafka-consumer-groups` refuses groups whose protocol type is "connect" (Kafka 3.9), so
stack-health.sh runs this probe in its tool container on cdc-net instead. Standard library only;
no JVM is started.

  FindCoordinator v0 (api key 10) -> the group coordinator broker
  DescribeGroups  v0 (api key 15) -> state, protocol type and members (client.id, host)

Output (parsed by stack_health.py, section "connect-group"):
  group=<id> error=<code> state=<state> protocol_type=<type>
  member client_id=<client.id> host=<client host>        (one line per member)

With PKI_DIR the probe uses TLS 1.3 with tls.crt and tls.key from that directory and checks the
brokers against ca.pem (the internal listener of docker-compose.tls.yml).

Usage: connect_group_probe.py GROUP_ID BROKER[,BROKER...] [PKI_DIR]   (BROKER = host:port)
Exit 0 when a coordinator answered DescribeGroups, 1 otherwise.
"""

from __future__ import annotations

import socket
import ssl
import struct
import sys

FIND_COORDINATOR = 10
DESCRIBE_GROUPS = 15
CLIENT_ID = b"cdc-lab-stack-health"
TIMEOUT_SECONDS = 10.0
tls: ssl.SSLContext | None = None


class Reader:
    """Big-endian reader over one response body."""

    def __init__(self, data: bytes) -> None:
        self.data = data
        self.pos = 0

    def take(self, size: int) -> bytes:
        if size < 0 or self.pos + size > len(self.data):
            raise ValueError("truncated Kafka response")
        chunk = self.data[self.pos : self.pos + size]
        self.pos += size
        return chunk

    def int16(self) -> int:
        return struct.unpack(">h", self.take(2))[0]

    def int32(self) -> int:
        return struct.unpack(">i", self.take(4))[0]

    def string(self) -> str:
        size = self.int16()
        return "" if size < 0 else self.take(size).decode("utf-8", "replace")

    def skip_bytes(self) -> None:
        size = self.int32()
        if size > 0:
            self.take(size)


def encode_string(value: str) -> bytes:
    raw = value.encode("utf-8")
    return struct.pack(">h", len(raw)) + raw


def request(api_key: int, correlation_id: int, body: bytes) -> bytes:
    header = struct.pack(">hhi", api_key, 0, correlation_id) + struct.pack(">h", len(CLIENT_ID)) + CLIENT_ID
    payload = header + body
    return struct.pack(">i", len(payload)) + payload


def connect(host: str, port: int) -> socket.socket:
    conn = socket.create_connection((host, port), timeout=TIMEOUT_SECONDS)
    if tls is None:
        return conn
    try:
        return tls.wrap_socket(conn, server_hostname=host)
    except BaseException:
        conn.close()
        raise


def tls_context(directory: str) -> ssl.SSLContext:
    context = ssl.create_default_context(cafile=f"{directory}/ca.pem")
    context.minimum_version = ssl.TLSVersion.TLSv1_3
    context.load_cert_chain(f"{directory}/tls.crt", f"{directory}/tls.key")
    return context


def exchange(host: str, port: int, frame: bytes, correlation_id: int) -> Reader:
    with connect(host, port) as conn:
        conn.sendall(frame)
        size = struct.unpack(">i", recv_exact(conn, 4))[0]
        reader = Reader(recv_exact(conn, size))
    if reader.int32() != correlation_id:
        raise ValueError("correlation id mismatch")
    return reader


def recv_exact(conn: socket.socket, size: int) -> bytes:
    chunks = bytearray()
    while len(chunks) < size:
        chunk = conn.recv(size - len(chunks))
        if not chunk:
            raise ValueError("connection closed before the response was complete")
        chunks.extend(chunk)
    return bytes(chunks)


def find_coordinator(host: str, port: int, group: str) -> tuple[str, int]:
    reader = exchange(host, port, request(FIND_COORDINATOR, 1, encode_string(group)), 1)
    error = reader.int16()
    reader.int32()  # node id
    coordinator_host, coordinator_port = reader.string(), reader.int32()
    if error != 0:
        raise ValueError(f"FindCoordinator error {error}")
    return coordinator_host, coordinator_port


def describe_group(host: str, port: int, group: str) -> list[str]:
    body = struct.pack(">i", 1) + encode_string(group)
    reader = exchange(host, port, request(DESCRIBE_GROUPS, 2, body), 2)
    lines: list[str] = []
    for _ in range(reader.int32()):
        error, group_id, state = reader.int16(), reader.string(), reader.string()
        protocol_type = reader.string()
        reader.string()  # protocol
        lines.append(f"group={group_id} error={error} state={state} protocol_type={protocol_type}")
        for _ in range(reader.int32()):
            reader.string()  # member id
            client_id, client_host = reader.string(), reader.string()
            reader.skip_bytes()  # member metadata
            reader.skip_bytes()  # member assignment
            lines.append(f"member client_id={client_id} host={client_host}")
    return lines


def main(argv: list[str]) -> int:
    global tls
    if len(argv) not in (3, 4):
        print("usage: connect_group_probe.py GROUP_ID BROKER[,BROKER...] [PKI_DIR]", file=sys.stderr)
        return 2
    if len(argv) == 4:
        tls = tls_context(argv[3])
    group, brokers = argv[1], [b for b in argv[2].split(",") if b]
    for broker in brokers:
        host, _, port = broker.rpartition(":")
        try:
            coordinator = find_coordinator(host, int(port), group)
            print("\n".join(describe_group(*coordinator, group)))
            return 0
        except (OSError, ValueError) as exc:
            print(f"ERROR: {broker}: {exc}")
    return 1


if __name__ == "__main__":
    sys.exit(main(sys.argv))
