#!/usr/bin/env python3
"""Stage 3 end-to-end crash recovery test (real SIGKILL / kill -9 + corrupted WAL tail)."""

import os
import signal
import socket
import subprocess
import sys
import tempfile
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
    def __init__(self, port: int, timeout: float = 5.0):
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.sock.settimeout(timeout)
        self.sock.connect(("127.0.0.1", port))
        self.buf = bytearray()

    def close(self) -> None:
        self.sock.close()

    def _read_exact(self, n: int) -> bytes:
        while len(self.buf) < n:
            chunk = self.sock.recv(max(4096, n - len(self.buf)))
            if not chunk:
                raise ConnectionError("Unexpected EOF")
            self.buf.extend(chunk)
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
                raise ConnectionError("Unexpected EOF")
            self.buf.extend(chunk)

    def read_reply(self):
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
            data = self._read_exact(length + 2)
            assert data[-2:] == b"\r\n"
            return ("$", data[:-2])
        if prefix == b"*":
            count = int(body)
            return ("*", [self.read_reply() for _ in range(count)])
        raise ValueError(f"Unknown RESP prefix: {line!r}")

    def cmd(self, *args: bytes):
        self.sock.sendall(encode_resp(*args))
        return self.read_reply()


def start_server(server_bin: str, port: int, wal_path: str) -> subprocess.Popen:
    proc = subprocess.Popen(
        [server_bin, str(port), wal_path],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    deadline = time.monotonic() + 5.0
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            out, err = proc.communicate()
            raise RuntimeError(f"Server exited early ({proc.returncode}):\n{out}\n{err}")
        try:
            c = RespConn(port, timeout=1.0)
            assert c.cmd(b"PING") == ("+", b"PONG")
            c.close()
            return proc
        except OSError:
            time.sleep(0.05)
    proc.kill()
    raise TimeoutError("Server did not start listening in time")


def stop_gracefully(proc: subprocess.Popen) -> tuple[int, str, str]:
    proc.send_signal(signal.SIGINT)
    stdout, stderr = proc.communicate(timeout=5.0)
    return proc.returncode, stdout, stderr


def main() -> int:
    server_bin = sys.argv[1] if len(sys.argv) >= 2 else "./build/lightning_server"
    if not os.path.isfile(server_bin):
        print(f"Server binary not found: {server_bin}", file=sys.stderr)
        return 1

    fd, wal_path = tempfile.mkstemp(prefix="lightning_stage3_", suffix=".wal")
    os.close(fd)
    os.unlink(wal_path)

    bin_val = b"line1\r\n\x00line2"

    try:
        # Phase 1: 启动服务器写入全套 KV / TTL / ZSet，然后直接 kill -9 强杀！
        port1 = find_free_port()
        proc1 = start_server(server_bin, port1, wal_path)
        c = RespConn(port1)
        try:
            assert c.cmd(b"SET", b"perm_k", b"survive_kill9") == ("+", b"OK")
            assert c.cmd(b"SET", b"bin_k", bin_val) == ("+", b"OK")
            assert c.cmd(b"SET", b"del_k", b"bye") == ("+", b"OK")
            assert c.cmd(b"DEL", b"del_k") == (":", 1)

            # 永久转短 TTL 防鬼魂复活
            assert c.cmd(b"SET", b"ghost", b"old_perm") == ("+", b"OK")
            assert c.cmd(b"SET", b"ghost", b"new_short", b"PX", b"60") == ("+", b"OK")

            # PEXPIRE 短 TTL + 长 TTL
            assert c.cmd(b"SET", b"short_exp", b"soon") == ("+", b"OK")
            assert c.cmd(b"PEXPIRE", b"short_exp", b"60") == (":", 1)
            assert c.cmd(b"SET", b"long_ttl", b"still_here", b"PX", b"10000") == ("+", b"OK")

            # ZSet 多操作
            assert c.cmd(b"ZADD", b"rank", b"100", b"alice") == (":", 1)
            assert c.cmd(b"ZADD", b"rank", b"50", b"bob") == (":", 1)
            assert c.cmd(b"ZADD", b"rank", b"250.5", b"bob") == (":", 0)
            assert c.cmd(b"ZADD", b"rank", b"1", b"removed_user") == (":", 1)
            assert c.cmd(b"ZREM", b"rank", b"removed_user") == (":", 1)
        finally:
            c.close()

        # 真实 kill -9（SIGKILL）模拟突然断电！
        os.kill(proc1.pid, signal.SIGKILL)
        proc1.wait(timeout=5.0)
        print(f"[PASS] 1. Wrote dataset and sent SIGKILL (kill -9) to PID {proc1.pid}")

        # 等待 120ms 让 60ms TTL 过期，并往 WAL 末尾强行塞入 13 字节残缺坏尾
        time.sleep(0.12)
        with open(wal_path, "ab") as f:
            f.write(b"\x11\x22\x33\x44\x40\x00\x00\x00HALF!")
        print("[PASS] 2. Appended 13-byte corrupted half-frame to WAL tail")

        # Phase 2: 重启服务器，验证崩溃恢复 + 坏尾截断 + 继续写入
        port2 = find_free_port()
        proc2 = start_server(server_bin, port2, wal_path)
        c2 = RespConn(port2)
        try:
            assert c2.cmd(b"GET", b"perm_k") == ("$", b"survive_kill9")
            assert c2.cmd(b"GET", b"bin_k") == ("$", bin_val)
            assert c2.cmd(b"GET", b"del_k") == ("$", None)
            assert c2.cmd(b"GET", b"ghost") == ("$", None)
            assert c2.cmd(b"GET", b"short_exp") == ("$", None)
            assert c2.cmd(b"GET", b"long_ttl") == ("$", b"still_here")
            assert c2.cmd(b"ZRANGE", b"rank", b"0", b"-1", b"WITHSCORES") == (
                "*",
                [("$", b"alice"), ("$", b"100"), ("$", b"bob"), ("$", b"250.5")],
            )
            assert c2.cmd(b"ZSCORE", b"rank", b"removed_user") == ("$", None)

            # 恢复并截断坏尾后继续追加新写入
            assert c2.cmd(b"SET", b"after_crash", b"works") == ("+", b"OK")
            assert c2.cmd(b"ZADD", b"rank", b"300", b"charlie") == (":", 1)
        finally:
            c2.close()

        rc2, out2, err2 = stop_gracefully(proc2)
        assert rc2 == 0, f"Phase 2 non-zero exit: {rc2}\n{err2}"
        assert "Sanitizer" not in err2, f"Sanitizer error in Phase 2:\n{err2}"
        assert "truncated 13 bytes" in out2, f"Expected truncation log, got:\n{out2}"
        print(f"[PASS] 3. Restart #1 recovered all intact data & truncated 13-byte bad tail cleanly")

        # Phase 3: 二次重启验证崩溃后新增的数据也持久落盘 + 优雅退出零泄漏
        port3 = find_free_port()
        proc3 = start_server(server_bin, port3, wal_path)
        c3 = RespConn(port3)
        try:
            assert c3.cmd(b"GET", b"after_crash") == ("$", b"works")
            assert c3.cmd(b"ZRANGE", b"rank", b"0", b"-1") == (
                "*",
                [("$", b"alice"), ("$", b"bob"), ("$", b"charlie")],
            )
        finally:
            c3.close()

        rc3, out3, err3 = stop_gracefully(proc3)
        assert rc3 == 0, f"Phase 3 non-zero exit: {rc3}\n{err3}"
        assert "Sanitizer" not in err3, f"Sanitizer error in Phase 3:\n{err3}"
        assert "truncated 0 bytes" in out3, f"Expected clean replay, got:\n{out3}"
        print("[PASS] 4. Restart #2 verified post-crash writes & zero leaks on graceful SIGINT")

        print("\nALL STAGE 3 CRASH-RECOVERY E2E TESTS PASSED!")
        return 0
    finally:
        if os.path.exists(wal_path):
            os.unlink(wal_path)


if __name__ == "__main__":
    sys.exit(main())
