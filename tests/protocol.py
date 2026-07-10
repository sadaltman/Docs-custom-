"""
protocol.py – Thin socket-level helpers that mirror the C client/server protocol.

Each helper opens a fresh TCP connection (just like the real C client) and speaks
the exact same line-based protocol defined in client.c / storageserver.c / nameserver.c.

This module is the foundation every stress test imports; it never imports anything
from the test files themselves.
"""

import socket
import time
import re
from typing import Optional, Tuple, List


# ── Protocol keywords (keep in sync with common.h / storageserver.c) ──

KW_RES_OK = "RES_OK"
KW_RES_ERROR = "RES_ERROR"
KW_RES_DATA_START = "RES_DATA_START"
KW_RES_DATA_END = "RES_DATA_END"
KW_RES_LOCATION = "RES_LOCATION"
KW_DATA_STREAM_WORD = "DATA_STREAM_WORD"
KW_DATA_STREAM_END = "DATA_STREAM_END"


# ── Low-level socket helpers ──


def tcp_connect(ip: str, port: int, timeout: float = 5.0) -> socket.socket:
    """Open a TCP connection with a configurable timeout."""
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.settimeout(timeout)
    sock.connect((ip, port))
    return sock


def send_line(sock: socket.socket, line: str) -> None:
    """Send a newline-terminated string (mirrors C ``send_line``)."""
    if not line.endswith("\n"):
        line += "\n"
    sock.sendall(line.encode("utf-8"))


def recv_line(sock: socket.socket, bufsize: int = 4096, timeout: float = 5.0) -> str:
    """
    Read bytes until we get *at least* one ``\\n`` or the socket closes.
    Returns the decoded text (may contain multiple lines).
    """
    sock.settimeout(timeout)
    data = b""
    try:
        while True:
            chunk = sock.recv(bufsize)
            if not chunk:
                break
            data += chunk
            if b"\n" in chunk:
                break
    except socket.timeout:
        pass
    return data.decode("utf-8", errors="replace")


def recv_all(sock: socket.socket, timeout: float = 5.0) -> str:
    """Drain the socket until it closes or times out."""
    sock.settimeout(timeout)
    parts: list[bytes] = []
    try:
        while True:
            chunk = sock.recv(4096)
            if not chunk:
                break
            parts.append(chunk)
    except socket.timeout:
        pass
    return b"".join(parts).decode("utf-8", errors="replace")


def recv_until_end_marker(sock: socket.socket, timeout: float = 5.0) -> str:
    """Read until ``RES_DATA_END`` appears, then stop."""
    sock.settimeout(timeout)
    accumulated = ""
    try:
        while KW_RES_DATA_END not in accumulated:
            chunk = sock.recv(4096)
            if not chunk:
                break
            accumulated += chunk.decode("utf-8", errors="replace")
    except socket.timeout:
        pass
    # Strip protocol frame
    accumulated = accumulated.replace(KW_RES_DATA_START, "")
    accumulated = accumulated.replace(KW_RES_DATA_END, "")
    return accumulated.strip()


def is_error(response: str) -> bool:
    """Return True when the response starts with ``RES_ERROR``."""
    return response.lstrip().startswith(KW_RES_ERROR)


def is_ok(response: str) -> bool:
    """Return True when the response starts with ``RES_OK``."""
    return response.lstrip().startswith(KW_RES_OK)


# ── High-level client protocol actions ──


class DocsClient:
    """
    Programmatic clone of the interactive ``./client`` binary.

    Each instance holds a *persistent* TCP connection to the Name Server
    (just like the real client) and opens ephemeral connections to Storage
    Servers for READ / WRITE / STREAM / UNDO operations.
    """

    def __init__(self, ns_ip: str, ns_port: int, username: str,
                 timeout: float = 5.0):
        self.ns_ip = ns_ip
        self.ns_port = ns_port
        self.username = username
        self.timeout = timeout
        self._ns_sock: Optional[socket.socket] = None

    # ── lifecycle ──

    def connect(self) -> str:
        """Connect to NS and REGISTER.  Returns the server greeting."""
        self._ns_sock = tcp_connect(self.ns_ip, self.ns_port, self.timeout)
        send_line(self._ns_sock, f"REGISTER {self.username}")
        return recv_line(self._ns_sock, timeout=self.timeout)

    def close(self) -> None:
        if self._ns_sock:
            try:
                self._ns_sock.close()
            except OSError:
                pass
            self._ns_sock = None

    # ── NS-mediated commands ──

    def create(self, filename: str) -> str:
        send_line(self._ns_sock, f"REQ_CREATE {self.username} {filename}")
        return recv_line(self._ns_sock, timeout=self.timeout)

    def delete(self, filename: str) -> str:
        send_line(self._ns_sock, f"REQ_DELETE {self.username} {filename}")
        return recv_line(self._ns_sock, timeout=self.timeout)

    def view(self, flags: str = "NULL") -> str:
        send_line(self._ns_sock, f"REQ_VIEW {self.username} {flags}")
        return recv_until_end_marker(self._ns_sock, timeout=self.timeout)

    def info(self, filename: str) -> str:
        send_line(self._ns_sock, f"REQ_INFO {self.username} {filename}")
        return recv_until_end_marker(self._ns_sock, timeout=self.timeout)

    def add_access(self, filename: str, perm: str, target_user: str) -> str:
        """perm should be '-R' or '-W'."""
        send_line(self._ns_sock,
                  f"REQ_ADDACCESS {self.username} {perm} {filename} {target_user}")
        return recv_line(self._ns_sock, timeout=self.timeout)

    def checkpoint(self, filename: str, tag: str) -> str:
        send_line(self._ns_sock,
                  f"REQ_CHECKPOINT {self.username} {filename} {tag}")
        return recv_line(self._ns_sock, timeout=self.timeout)

    def revert(self, filename: str, tag: str) -> str:
        send_line(self._ns_sock,
                  f"REQ_REVERTCHECKPOINT {self.username} {filename} {tag}")
        return recv_line(self._ns_sock, timeout=self.timeout)

    # ── SS location resolution ──

    def _get_ss_location(self, filename: str, op: str) -> Tuple[str, int]:
        """Ask NS for the Storage Server that holds *filename*."""
        send_line(self._ns_sock,
                  f"REQ_LOCATION {self.username} {filename} {op}")
        resp = recv_line(self._ns_sock, timeout=self.timeout)
        if is_error(resp):
            raise RuntimeError(f"REQ_LOCATION failed: {resp.strip()}")
        m = re.search(r"RES_LOCATION\s+(\S+)\s+(\d+)", resp)
        if not m:
            raise RuntimeError(f"Malformed RES_LOCATION: {resp.strip()}")
        return m.group(1), int(m.group(2))

    # ── SS direct operations ──

    def read(self, filename: str) -> str:
        """Read a file via its Storage Server, returning the file contents."""
        ip, port = self._get_ss_location(filename, "READ")
        ss = tcp_connect(ip, port, self.timeout)
        try:
            send_line(ss, f"REQ_READ {self.username} {filename}")
            return recv_until_end_marker(ss, timeout=self.timeout)
        finally:
            ss.close()

    def write(self, filename: str, sentence_num: int,
              updates: List[Tuple[int, str]]) -> str:
        """
        Full WRITE session: lock → updates → release.

        *updates* is a list of ``(word_index, content)`` pairs sent as
        ``DATA_WRITE_UPDATE`` commands.

        Returns the final ACK from the server.
        """
        ip, port = self._get_ss_location(filename, "WRITE")
        ss = tcp_connect(ip, port, self.timeout)
        results: list[str] = []
        try:
            send_line(ss, f"REQ_WRITE_LOCK {self.username} {filename} {sentence_num}")
            lock_resp = recv_line(ss, timeout=self.timeout)
            if is_error(lock_resp):
                return lock_resp.strip()

            for word_idx, content in updates:
                send_line(ss, f"DATA_WRITE_UPDATE {word_idx} {content}")
                ack = recv_line(ss, timeout=self.timeout)
                results.append(ack.strip())

            send_line(ss, "CMD_WRITE_RELEASE")
            final = recv_line(ss, timeout=self.timeout)
            results.append(final.strip())
        finally:
            ss.close()
        return " | ".join(results)

    def write_lock_only(self, filename: str, sentence_num: int) -> Tuple[socket.socket, str]:
        """
        Acquire the sentence lock and return *(ss_socket, lock_response)*.

        The caller is responsible for finishing the session (updates + release)
        and closing the socket.  Used by tests that want to hold locks open.
        """
        ip, port = self._get_ss_location(filename, "WRITE")
        ss = tcp_connect(ip, port, self.timeout)
        send_line(ss, f"REQ_WRITE_LOCK {self.username} {filename} {sentence_num}")
        resp = recv_line(ss, timeout=self.timeout)
        return ss, resp.strip()

    def undo(self, filename: str) -> str:
        ip, port = self._get_ss_location(filename, "READ")
        ss = tcp_connect(ip, port, self.timeout)
        try:
            send_line(ss, f"REQ_UNDO {self.username} {filename}")
            return recv_line(ss, timeout=self.timeout).strip()
        finally:
            ss.close()

    def stream(self, filename: str) -> str:
        """STREAM a file word-by-word, returning all words joined by spaces."""
        ip, port = self._get_ss_location(filename, "READ")
        ss = tcp_connect(ip, port, self.timeout)
        words: list[str] = []
        try:
            send_line(ss, f"REQ_STREAM {self.username} {filename}")
            buf = ""
            while True:
                chunk = ss.recv(4096).decode("utf-8", errors="replace")
                if not chunk:
                    break
                buf += chunk
                while "\n" in buf:
                    line, buf = buf.split("\n", 1)
                    line = line.strip()
                    if line.startswith(KW_DATA_STREAM_END):
                        return " ".join(words)
                    if line.startswith(KW_DATA_STREAM_WORD):
                        words.append(line[len(KW_DATA_STREAM_WORD):].strip())
        except socket.timeout:
            pass
        finally:
            ss.close()
        return " ".join(words)
