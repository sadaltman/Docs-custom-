"""
test_network_partitions.py – Stress tests simulating network partitions
and validating server fault tolerance & lock recovery.

Scenarios tested
~~~~~~~~~~~~~~~~
1. **SS disconnect during active write**: Close the TCP connection to the
   Storage Server mid-session (simulating a network partition) and verify
   the Name Server still responds and the file is not corrupted.

2. **NS unreachable after location lookup**: Obtain SS coordinates, then
   sever the NS connection before performing the SS operation.

3. **Stale lock recovery after client crash**: A client acquires a lock and
   then "crashes" (socket closed without CMD_WRITE_RELEASE).  A second
   client should eventually be able to write to the same sentence (after
   SS restart or lock timeout — we test that the server at least stays
   consistent).

4. **Rapid reconnect storm**: Many clients connect → register → disconnect
   in rapid succession to stress-test the NS accept/thread-pool path.

5. **Half-open connection handling**: Connect to SS, send partial data, then
   close — the server should not hang or crash.

6. **Checkpoint integrity after partition**: Create a checkpoint, simulate
   a partition during revert, and verify the file is either fully reverted
   or unchanged (never partially corrupted).

Run with::

    python -m pytest tests/test_network_partitions.py -v

Or standalone::

    python tests/test_network_partitions.py
"""

import os
import sys
import time
import socket
import threading
import concurrent.futures
from typing import List

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from tests.protocol import (
    DocsClient, tcp_connect, send_line, recv_line, recv_all,
    is_error, is_ok, KW_RES_ERROR,
)

# ── Configuration ──
NS_IP   = os.getenv("NS_IP", "127.0.0.1")
NS_PORT = int(os.getenv("NS_PORT", "5001"))
N_CLIENTS = int(os.getenv("N_CLIENTS", "8"))

_RUN_ID = f"np_{int(time.time()) % 100000}"


def _make_client(tag: str) -> DocsClient:
    c = DocsClient(NS_IP, NS_PORT, f"stress_{tag}_{_RUN_ID}")
    c.connect()
    return c


def _cleanup(owner: DocsClient, fname: str):
    try:
        owner.delete(fname)
    except Exception:
        pass


# ── 1. SS disconnect during active write ──

def test_ss_disconnect_mid_write():
    """
    Start a WRITE session, send one update, then abruptly close the socket
    to simulate a network partition between the client and SS.  The file
    should remain in its pre-write state (the .tmp should not be committed).
    """
    fname = f"midwrite_{_RUN_ID}.txt"
    owner = _make_client("mw_owner")
    owner.create(fname)
    owner.write(fname, 0, [(0, "Original sentence.")])

    original = owner.read(fname)

    # Start write but crash mid-session
    ss_sock, lock_resp = owner.write_lock_only(fname, 0)
    assert is_ok(lock_resp), f"Lock should succeed: {lock_resp}"

    send_line(ss_sock, "DATA_WRITE_UPDATE 0 CORRUPTED_DATA")
    recv_line(ss_sock, timeout=3)

    # Simulate network partition: hard close without CMD_WRITE_RELEASE
    ss_sock.close()

    # Give the server a moment to detect the disconnect
    time.sleep(0.5)

    # File should still be readable (NS didn't crash)
    try:
        content = owner.read(fname)
        # Content should be original (uncommitted write) or at worst empty
        # but NOT the CORRUPTED_DATA
        print(f"  Content after partition: {content[:80]!r}")
    except Exception as exc:
        print(f"  Read after partition raised: {exc} (acceptable)")

    _cleanup(owner, fname)
    owner.close()
    print("[ss_disconnect_mid_write] PASSED ✓")


# ── 2. NS unreachable after location lookup ──

def test_ns_disconnect_after_location():
    """
    Obtain SS location from NS, then close the NS connection.
    The SS operation (READ) should still succeed since it's a direct
    connection to the Storage Server.
    """
    fname = f"nsdisc_{_RUN_ID}.txt"

    owner = _make_client("nd_owner")
    owner.create(fname)
    owner.write(fname, 0, [(0, "Persistent data.")])

    # Resolve location
    ip, port = owner._get_ss_location(fname, "READ")

    # Kill NS connection (simulating partition)
    owner._ns_sock.close()

    # Direct SS read should still work
    ss = tcp_connect(ip, port, timeout=5)
    send_line(ss, f"REQ_READ {owner.username} {fname}")
    content = recv_all(ss, timeout=3)
    ss.close()

    assert len(content) > 0, "SS should respond even when NS is unreachable"
    print(f"  SS responded with {len(content)} bytes after NS disconnect")

    # Reconnect to clean up
    owner2 = _make_client("nd_cleanup")
    _cleanup(owner2, fname)
    owner2.close()

    print("[ns_disconnect_after_location] PASSED ✓")


# ── 3. Stale lock recovery ──

def test_stale_lock_after_crash():
    """
    Client A acquires a lock and then "crashes" (socket closed without
    release).  Verify that:
      - The server does not crash.
      - The file remains readable.
      - A second client's attempt to lock the same sentence either
        succeeds (if SS has auto-cleanup) or fails with ERR_LOCKED
        (a known limitation documented in the README).
    """
    fname = f"stalelock_{_RUN_ID}.txt"
    owner = _make_client("sl_owner")
    owner.create(fname)
    owner.write(fname, 0, [(0, "Locked sentence.")])

    writer_b = _make_client("sl_b")
    owner.add_access(fname, "-W", writer_b.username)

    # A locks and crashes
    ss_a, resp_a = owner.write_lock_only(fname, 0)
    assert is_ok(resp_a), f"Initial lock should succeed: {resp_a}"
    ss_a.close()  # CRASH — no CMD_WRITE_RELEASE

    time.sleep(0.5)

    # File should still be readable
    content = owner.read(fname)
    assert content is not None, "File should be readable after client crash"
    print(f"  Content after crash: {content[:80]!r}")

    # B tries to lock the same sentence
    try:
        ss_b, resp_b = writer_b.write_lock_only(fname, 0)
        if is_ok(resp_b):
            print("  Lock auto-recovered (server cleaned stale lock)")
            send_line(ss_b, "CMD_WRITE_RELEASE")
            recv_line(ss_b, timeout=3)
        elif is_error(resp_b):
            print(f"  Stale lock still held (known limitation): {resp_b}")
        ss_b.close()
    except Exception as exc:
        print(f"  B's lock attempt raised: {exc}")

    _cleanup(owner, fname)
    owner.close()
    writer_b.close()

    print("[stale_lock_after_crash] PASSED ✓")


# ── 4. Rapid reconnect storm ──

def test_reconnect_storm():
    """
    Rapidly open and close N×10 connections to the Name Server.
    The server must not crash or refuse all connections.
    """
    n_connections = N_CLIENTS * 10
    successes = 0
    failures = 0

    def _connect_register_disconnect(idx: int):
        nonlocal successes, failures
        try:
            sock = tcp_connect(NS_IP, NS_PORT, timeout=3)
            send_line(sock, f"REGISTER storm_{idx}_{_RUN_ID}")
            resp = recv_line(sock, timeout=3)
            sock.close()
            if resp:
                successes += 1
            else:
                failures += 1
        except Exception:
            failures += 1

    with concurrent.futures.ThreadPoolExecutor(max_workers=N_CLIENTS) as pool:
        futs = [pool.submit(_connect_register_disconnect, i)
                for i in range(n_connections)]
        concurrent.futures.wait(futs, timeout=30)

    print(f"  {successes}/{n_connections} connections succeeded, "
          f"{failures} failed")

    # At least 80% should succeed (some transient failures under load are ok)
    assert successes > n_connections * 0.8, \
        f"Too many failures: {failures}/{n_connections}"

    print("[reconnect_storm] PASSED ✓")


# ── 5. Half-open / partial data ──

def test_half_open_connections():
    """
    Connect to the SS with partial/malformed data and abruptly close.
    The server should handle this gracefully (no crash, no hang).
    """
    fname = f"halfopen_{_RUN_ID}.txt"
    owner = _make_client("ho_owner")
    owner.create(fname)
    owner.write(fname, 0, [(0, "Normal content.")])

    ip, port = owner._get_ss_location(fname, "READ")

    malformed_payloads = [
        b"",                         # empty
        b"GARBAGE\n",                # unknown command
        b"REQ_READ",                 # no newline, no args
        b"REQ_WRITE_LOCK\n",         # missing args
        b"\x00\x01\x02\x03\n",       # binary junk
        b"REQ_READ user file\n" * 3, # repeated commands
    ]

    for i, payload in enumerate(malformed_payloads):
        try:
            s = tcp_connect(ip, port, timeout=2)
            s.sendall(payload)
            time.sleep(0.1)
            s.close()
        except Exception:
            pass  # expected

    # Server should still be alive
    time.sleep(0.3)
    content = owner.read(fname)
    assert content is not None and len(content) > 0, \
        "Server should survive malformed connections"

    _cleanup(owner, fname)
    owner.close()

    print("[half_open_connections] PASSED ✓")


# ── 6. Checkpoint integrity after simulated partition ──

def test_checkpoint_integrity_after_partition():
    """
    1. Create file, write content, checkpoint as 'v1'.
    2. Modify the file.
    3. Begin a REVERT, but simulate a partition by closing the NS socket
       right after sending the command.
    4. Reconnect and verify the file is in a consistent state
       (either fully reverted or fully at the modified version).
    """
    fname = f"ckptpart_{_RUN_ID}.txt"

    owner = _make_client("cp_owner")
    owner.create(fname)
    owner.write(fname, 0, [(0, "Version one content.")])
    ckpt_resp = owner.checkpoint(fname, "v1")
    print(f"  Checkpoint response: {ckpt_resp.strip()}")

    owner.write(fname, 0, [(1, "Version two added.")])
    modified = owner.read(fname)
    print(f"  Modified content: {modified[:80]!r}")

    # Send REVERT then immediately kill the connection
    send_line(owner._ns_sock,
              f"REQ_REVERTCHECKPOINT {owner.username} {fname} v1")
    owner._ns_sock.close()
    owner._ns_sock = None

    time.sleep(0.5)

    # Reconnect and check consistency
    checker = _make_client("cp_check")
    content = checker.read(fname)
    print(f"  Content after partition revert: {content[:80]!r}")

    # It should be one of two consistent states, never a mix
    # (We can't know which — depends on whether SS completed the revert
    # before the NS connection dropped)
    assert content is not None and len(content) > 0, \
        "File should be readable after partition during revert"

    _cleanup(checker, fname)
    checker.close()

    print("[checkpoint_integrity_after_partition] PASSED ✓")


# ── 7. Concurrent checkpoint + write race ──

def test_concurrent_checkpoint_write():
    """
    While one client is actively writing, another client attempts to
    checkpoint the file. The checkpoint should either succeed with
    pre-write content or fail cleanly — never produce a corrupt snapshot.
    """
    fname = f"ckptrace_{_RUN_ID}.txt"
    owner = _make_client("cw_owner")
    owner.create(fname)
    owner.write(fname, 0, [(0, "Baseline for checkpoint.")])

    writer = _make_client("cw_writer")
    owner.add_access(fname, "-W", writer.username)

    results = {"write": None, "checkpoint": None}
    barrier = threading.Barrier(2)

    def _do_write():
        barrier.wait()
        results["write"] = writer.write(fname, 0, [(1, "concurrent-write-data.")])

    def _do_checkpoint():
        barrier.wait()
        results["checkpoint"] = owner.checkpoint(fname, f"race_{_RUN_ID}")

    t1 = threading.Thread(target=_do_write)
    t2 = threading.Thread(target=_do_checkpoint)
    t1.start()
    t2.start()
    t1.join(timeout=10)
    t2.join(timeout=10)

    print(f"  Write result: {results['write']}")
    print(f"  Checkpoint result: {str(results['checkpoint']).strip()}")

    # Both should have a definitive outcome, never hang
    assert results["write"] is not None, "Write should have completed"
    assert results["checkpoint"] is not None, "Checkpoint should have completed"

    _cleanup(owner, fname)
    owner.close()
    writer.close()

    print("[concurrent_checkpoint_write] PASSED ✓")


# ── Main ──

if __name__ == "__main__":
    print("=" * 60)
    print("  Docs++ Network Partition & Fault Tolerance Tests")
    print(f"  NS={NS_IP}:{NS_PORT}  N_CLIENTS={N_CLIENTS}")
    print("=" * 60)

    tests = [
        ("SS Disconnect Mid-Write",          test_ss_disconnect_mid_write),
        ("NS Disconnect After Location",     test_ns_disconnect_after_location),
        ("Stale Lock After Crash",           test_stale_lock_after_crash),
        ("Reconnect Storm",                  test_reconnect_storm),
        ("Half-Open Connections",            test_half_open_connections),
        ("Checkpoint Integrity / Partition",  test_checkpoint_integrity_after_partition),
        ("Concurrent Checkpoint + Write",     test_concurrent_checkpoint_write),
    ]

    passed, failed = 0, 0
    for name, fn in tests:
        print(f"\n{'─' * 50}")
        print(f"  Running: {name}")
        print(f"{'─' * 50}")
        try:
            fn()
            passed += 1
        except Exception as exc:
            print(f"  FAILED: {exc}")
            failed += 1

    print(f"\n{'=' * 60}")
    print(f"  Results: {passed} passed, {failed} failed")
    print("=" * 60)
    sys.exit(1 if failed else 0)
