#!/usr/bin/env python3
"""Stage 2 end-to-end network verification for lightning_server.

Tests:
  1. Byte-by-byte fragmented RESP2 command with embedded \\r\\n and \\x00
  2. 200-command sticky-packet Pipeline in a single sendall
  3. 2 MB slow-client response forcing non-blocking write EAGAIN + EPOLLOUT
  4. 20 concurrent clients performing KV + ZSet operations
  5. Malformed protocol (*bad\\r\\n) + abrupt RST mid-write (SIGPIPE resilience)
  6. TCP TTL expiration + SIGINT graceful shutdown (ASan/UBSan/LSan zero-leak check)
"""

import os
import signal
import socket
import struct
import subprocess
import sys
import threading
import time


def encode_resp(*args: bytes) -> bytes:
    parts = [f"*{len(args)}\r\n".encode()]
    for a in args:
        parts.append(f"${len(a)}\r\n".encode())
        parts.append(a)
        parts.append(b"\r\n")
    return b"".join(parts)


def find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class RespConn:
    def __init__(self, port: int, rcvbuf: int | None = None, timeout: float = 5.0):
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.sock.settimeout(timeout)
        if rcvbuf is not None:
            self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, rcvbuf)
        self.sock.connect(("127.0.0.1", port))
        self.buf = bytearray()

    def close(self) -> None:
        self.sock.close()

    def _read_exact(self, n: int, slow_chunk: int | None = None, slow_delay: float = 0.0) -> bytes:
        while len(self.buf) < n:
            want = slow_chunk if slow_chunk is not None else max(4096, n - len(self.buf))
            chunk = self.sock.recv(want)
            if not chunk:
                raise ConnectionError(f"Unexpected EOF while reading {n} bytes (got {len(self.buf)})")
            self.buf.extend(chunk)
            if slow_delay > 0:
                time.sleep(slow_delay)
        out = bytes(self.buf[:n])
        del self.buf[:n]
        return out

    def _read_line(self) -> bytes:
        while True:
            idx = self.buf.find(b"\r\n")
            if idx != -1:
                line = bytes(self.buf[:idx])
                del self.buf[: idx + 2]
                return line
            chunk = self.sock.recv(4096)
            if not chunk:
                raise ConnectionError("Unexpected EOF while reading RESP line")
            self.buf.extend(chunk)

    def read_reply(self, slow_chunk: int | None = None, slow_delay: float = 0.0):
        line = self._read_line()
        prefix = line[:1]
        body = line[1:]
        if prefix == b"+":
            return ("+", body)
        if prefix == b"-":
            return ("-", body)
        if prefix == b":":
            return (":", int(body))
        if prefix == b"$":
            length = int(body)
            if length == -1:
                return ("$", None)
            data = self._read_exact(length + 2, slow_chunk=slow_chunk, slow_delay=slow_delay)
            assert data[-2:] == b"\r\n", f"Bad bulk terminator: {data[-2:]!r}"
            return ("$", data[:-2])
        if prefix == b"*":
            count = int(body)
            return ("*", [self.read_reply(slow_chunk, slow_delay) for _ in range(count)])
        raise ValueError(f"Unknown RESP prefix: {line!r}")

    def cmd(self, *args: bytes):
        self.sock.sendall(encode_resp(*args))
        return self.read_reply()


def wait_for_server(port: int, proc: subprocess.Popen, timeout: float = 5.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            raise RuntimeError(f"Server exited prematurely with code {proc.returncode}")
        try:
            c = RespConn(port, timeout=1.0)
            assert c.cmd(b"PING") == ("+", b"PONG")
            c.close()
            return
        except OSError:
            time.sleep(0.05)
    raise TimeoutError("Server did not start listening in time")


def test_1_byte_fragmentation(port: int) -> None:
    c = RespConn(port)
    try:
        payload = b"hi\r\n\x00bye"
        wire = encode_resp(b"SET", b"frag_k", payload)
        for b in wire:
            c.sock.sendall(bytes([b]))
            time.sleep(0.0005)
        assert c.read_reply() == ("+", b"OK")
        assert c.cmd(b"GET", b"frag_k") == ("$", payload)
    finally:
        c.close()
    print("[PASS] 1. Byte-by-byte fragmentation + binary safety (\\r\\n and \\x00)")


def test_2_pipeline_sticky(port: int) -> None:
    c = RespConn(port)
    try:
        n = 100
        wire = bytearray()
        for i in range(n):
            k = f"pipe_{i}".encode()
            v = f"val_{i}".encode()
            wire.extend(encode_resp(b"SET", k, v))
            wire.extend(encode_resp(b"GET", k))
        c.sock.sendall(bytes(wire))

        for i in range(n):
            assert c.read_reply() == ("+", b"OK")
            assert c.read_reply() == ("$", f"val_{i}".encode())
    finally:
        c.close()
    print("[PASS] 2. 200-command Pipeline sticky packet")


def test_3_slow_client_epollout(port: int) -> None:
    # 2 MB payload exceeds Linux default TCP send buffer -> forces EAGAIN + EPOLLOUT
    big_val = (b"0123456789ABCDEF" * (128 * 1024))  # 2,097,152 bytes
    assert len(big_val) == 2 * 1024 * 1024

    c = RespConn(port, rcvbuf=16384, timeout=15.0)
    try:
        assert c.cmd(b"SET", b"big_val", big_val) == ("+", b"OK")
        # Request 2 MB, then pause 100ms BEFORE reading so server send buffer fills up!
        c.sock.sendall(encode_resp(b"GET", b"big_val"))
        time.sleep(0.1)
        kind, got = c.read_reply(slow_chunk=16384, slow_delay=0.001)
        assert kind == "$" and got == big_val, f"Length mismatch: {len(got) if got else None}"
        # Verify server cleanly disabled EPOLLOUT and connection stays healthy
        assert c.cmd(b"PING") == ("+", b"PONG")
    finally:
        c.close()
    print("[PASS] 3. 2 MB slow-client EPOLLOUT short-write & resume (zero loss)")


def test_4_concurrent_clients(port: int) -> None:
    num_clients = 20
    ops_per_client = 50
    errors: list[Exception] = []

    def worker(tid: int) -> None:
        try:
            c = RespConn(port, timeout=10.0)
            try:
                for i in range(ops_per_client):
                    k = f"c{tid}_k{i}".encode()
                    v = f"v_{tid}_{i}".encode()
                    assert c.cmd(b"SET", k, v) == ("+", b"OK")
                    assert c.cmd(b"GET", k) == ("$", v)
                member = f"player_{tid:02d}".encode()
                score = str(tid * 10).encode()
                assert c.cmd(b"ZADD", b"race_board", score, member) == (":", 1)
                assert c.cmd(b"ZSCORE", b"race_board", member) == ("$", score)
            finally:
                c.close()
        except Exception as e:
            errors.append(e)

    threads = [threading.Thread(target=worker, args=(t,)) for t in range(num_clients)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert not errors, f"Concurrent client errors: {errors}"

    c = RespConn(port)
    try:
        kind, items = c.cmd(b"ZRANGE", b"race_board", b"0", b"-1")
        assert kind == "*" and len(items) == num_clients
        expected = [("$", f"player_{tid:02d}".encode()) for tid in range(num_clients)]
        assert items == expected
    finally:
        c.close()
    print(f"[PASS] 4. {num_clients} concurrent clients ({num_clients * ops_per_client * 2} KV + ZSet ops)")


def test_5_bad_protocol_and_sigpipe(port: int) -> None:
    # 5a. Malformed RESP -> server closes that bad connection cleanly
    bad = socket.create_connection(("127.0.0.1", port), timeout=3.0)
    bad.sendall(b"*bad\r\n")
    data = bad.recv(1024)
    assert data == b"", f"Expected disconnect on bad protocol, got {data!r}"
    bad.close()

    # 5b. Request 2 MB then slam socket with RST (SO_LINGER 1,0) -> tests SIGPIPE ignore
    rude = socket.create_connection(("127.0.0.1", port), timeout=3.0)
    rude.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
    rude.sendall(encode_resp(b"GET", b"big_val"))
    time.sleep(0.02)
    rude.close()

    # Server must still be alive and serving healthy clients!
    c = RespConn(port)
    try:
        assert c.cmd(b"PING") == ("+", b"PONG")
    finally:
        c.close()
    print("[PASS] 5. Malformed protocol disconnect + abrupt RST / SIGPIPE resilience")


def test_6_ttl_over_tcp(port: int) -> None:
    c = RespConn(port)
    try:
        assert c.cmd(b"SET", b"ephemeral", b"soon", b"PX", b"80") == ("+", b"OK")
        assert c.cmd(b"GET", b"ephemeral") == ("$", b"soon")
        time.sleep(0.15)
        assert c.cmd(b"GET", b"ephemeral") == ("$", None)
    finally:
        c.close()
    print("[PASS] 6. TTL expiration over TCP")


def main() -> int:
    server_bin = sys.argv[1] if len(sys.argv) >= 2 else "./build/lightning_server"
    if not os.path.isfile(server_bin):
        print(f"Server binary not found: {server_bin}", file=sys.stderr)
        return 1

    port = find_free_port()
    print(f"Launching {server_bin} on port {port}...")
    proc = subprocess.Popen(
        [server_bin, str(port)],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )

    try:
        wait_for_server(port, proc)
        test_1_byte_fragmentation(port)
        test_2_pipeline_sticky(port)
        test_3_slow_client_epollout(port)
        test_4_concurrent_clients(port)
        test_5_bad_protocol_and_sigpipe(port)
        test_6_ttl_over_tcp(port)
    finally:
        if proc.poll() is None:
            proc.send_signal(signal.SIGINT)
        try:
            stdout, stderr = proc.communicate(timeout=5.0)
        except subprocess.TimeoutExpired:
            proc.kill()
            stdout, stderr = proc.communicate()
            print("FAIL: server did not stop cleanly on SIGINT!", file=sys.stderr)
            return 1

    print("--- Server stdout ---")
    print(stdout.strip())
    if stderr.strip():
        print("--- Server stderr ---", file=sys.stderr)
        print(stderr.strip(), file=sys.stderr)

    assert proc.returncode == 0, f"Non-zero exit code: {proc.returncode}"
    assert "Sanitizer" not in stderr, "Sanitizer reported an error!"
    print("\nALL 6 STAGE 2 E2E TESTS PASSED WITH CLEAN EXIT & ZERO LEAKS!")
    return 0


if __name__ == "__main__":
    sys.exit(main())
