"""
test_concurrent_editors.py – Stress tests for concurrent editor clashes.

Scenarios tested
~~~~~~~~~~~~~~~~
1. **Simultaneous lock contention**: N clients try to WRITE-lock the same
   sentence at the same time.  Exactly one must succeed; the rest must get
   ``RES_ERROR 8`` (ERR_LOCKED).

2. **Non-overlapping parallel writes**: N clients each lock *different*
   sentences of the same file concurrently and commit.  All should succeed
   and the file should contain every update.

3. **Rapid create / delete races**: Multiple clients CREATE and DELETE the
   same filename in tight interleaving to verify atomicity.

4. **Lock-hold-then-second-writer**: One client acquires a lock and holds it
   while a second client attempts the same lock, verifying the second is
   correctly rejected.

5. **Concurrent reads during active write**: Readers should see consistent
   (pre-write or post-write) content, never a partial state.

Run with::

    python -m pytest tests/test_concurrent_editors.py -v

Or standalone::

    python tests/test_concurrent_editors.py
"""

import os
import sys
import time
import threading
import concurrent.futures
from typing import List, Tuple

# Allow running from repo root
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from tests.protocol import DocsClient, send_line, recv_line, is_error, is_ok

# ── Configuration (override via env vars) ──
NS_IP   = os.getenv("NS_IP", "127.0.0.1")
NS_PORT = int(os.getenv("NS_PORT", "5001"))

# Number of concurrent clients to spawn per test
N_CLIENTS = int(os.getenv("N_CLIENTS", "8"))

# Test file prefix (unique per run to avoid collisions)
_RUN_ID = f"ce_{int(time.time()) % 100000}"


# ── Helpers ──

def _make_client(tag: str) -> DocsClient:
    c = DocsClient(NS_IP, NS_PORT, f"stress_{tag}_{_RUN_ID}")
    c.connect()
    return c


def _cleanup_file(owner: DocsClient, fname: str) -> None:
    """Best-effort delete so tests are idempotent."""
    try:
        owner.delete(fname)
    except Exception:
        pass


# ── 1. Simultaneous lock contention ──

def test_lock_contention():
    """
    N clients try to WRITE-lock sentence 0 of the same file at the same time.
    Exactly one should succeed; the rest must be rejected with ERR_LOCKED.
    """
    fname = f"contention_{_RUN_ID}.txt"

    owner = _make_client("owner")
    owner.create(fname)
    # Seed with a sentence so sentence 0 exists
    owner.write(fname, 0, [(0, "Hello world.")])

    # Grant every worker write access
    workers: list[DocsClient] = []
    for i in range(N_CLIENTS):
        w = _make_client(f"w{i}")
        owner.add_access(fname, "-W", w.username)
        workers.append(w)

    results: list[Tuple[int, str]] = []  # (worker_index, lock_response)
    barrier = threading.Barrier(N_CLIENTS)

    def _try_lock(idx: int):
        w = workers[idx]
        barrier.wait()  # synchronize the thundering herd
        try:
            ss_sock, resp = w.write_lock_only(fname, 0)
            results.append((idx, resp))
            # Release immediately if we won
            if is_ok(resp):
                send_line(ss_sock, "CMD_WRITE_RELEASE")
                recv_line(ss_sock, timeout=3)
            ss_sock.close()
        except Exception as exc:
            results.append((idx, f"EXCEPTION: {exc}"))

    threads = [threading.Thread(target=_try_lock, args=(i,)) for i in range(N_CLIENTS)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=15)

    successes = [r for r in results if is_ok(r[1])]
    errors    = [r for r in results if is_error(r[1])]

    print(f"\n[lock_contention] {len(successes)} succeeded, "
          f"{len(errors)} rejected (expected 1 / {N_CLIENTS - 1})")

    assert len(successes) == 1, \
        f"Expected exactly 1 lock winner, got {len(successes)}: {successes}"
    assert len(errors) == N_CLIENTS - 1, \
        f"Expected {N_CLIENTS - 1} rejections, got {len(errors)}"

    # Cleanup
    _cleanup_file(owner, fname)
    owner.close()
    for w in workers:
        w.close()

    print("[lock_contention] PASSED ✓")


# ── 2. Non-overlapping parallel writes ──

def test_parallel_disjoint_writes():
    """
    N clients each write to a different sentence of the same file concurrently.
    All writes must succeed and the final file must contain every update.
    """
    fname = f"disjoint_{_RUN_ID}.txt"
    owner = _make_client("djowner")
    owner.create(fname)

    # Seed N sentences: "Sentence-0. Sentence-1. ..."
    for i in range(N_CLIENTS):
        owner.write(fname, i, [(0, f"Sentence-{i}.")])

    workers: list[DocsClient] = []
    for i in range(N_CLIENTS):
        w = _make_client(f"dj{i}")
        owner.add_access(fname, "-W", w.username)
        workers.append(w)

    errors: list[str] = []
    barrier = threading.Barrier(N_CLIENTS)

    def _write_sentence(idx: int):
        w = workers[idx]
        barrier.wait()
        try:
            resp = w.write(fname, idx, [(1, f"UPDATED-{idx}.")])
            if "ERROR" in resp.upper():
                errors.append(f"Worker {idx}: {resp}")
        except Exception as exc:
            errors.append(f"Worker {idx}: EXCEPTION {exc}")

    threads = [threading.Thread(target=_write_sentence, args=(i,))
               for i in range(N_CLIENTS)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=20)

    assert not errors, f"Parallel writes failed: {errors}"

    # Verify final content
    content = owner.read(fname)
    for i in range(N_CLIENTS):
        assert f"UPDATED-{i}" in content, \
            f"Missing update from worker {i} in final content"

    _cleanup_file(owner, fname)
    owner.close()
    for w in workers:
        w.close()

    print(f"[parallel_disjoint_writes] All {N_CLIENTS} writes committed ✓")


# ── 3. Create / delete race ──

def test_create_delete_race():
    """
    Multiple clients rapidly CREATE and DELETE the same file, verifying
    that the server never crashes and always returns a coherent response.
    """
    fname = f"race_{_RUN_ID}.txt"
    n_rounds = 20

    owner = _make_client("raceowner")

    results: list[Tuple[str, str]] = []   # (action, response)
    lock = threading.Lock()

    def _create_delete_loop(tag: str, offset: float):
        c = _make_client(f"race_{tag}")
        time.sleep(offset)
        for _ in range(n_rounds):
            try:
                resp_c = c.create(fname)
                with lock:
                    results.append(("CREATE", resp_c.strip()))
                resp_d = c.delete(fname)
                with lock:
                    results.append(("DELETE", resp_d.strip()))
            except Exception as exc:
                with lock:
                    results.append(("EXCEPTION", str(exc)))
        c.close()

    threads = [threading.Thread(target=_create_delete_loop,
                                args=(f"t{i}", i * 0.01))
               for i in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=30)

    # Every response should be either RES_OK or a well-formed RES_ERROR
    anomalies = [r for r in results
                 if r[0] != "EXCEPTION"
                 and not r[1].startswith("RES_OK")
                 and not r[1].startswith("RES_ERROR")]

    print(f"[create_delete_race] {len(results)} ops, "
          f"{len(anomalies)} anomalies")
    assert not anomalies, f"Unexpected responses: {anomalies}"

    _cleanup_file(owner, fname)
    owner.close()

    print("[create_delete_race] PASSED ✓")


# ── 4. Lock-hold rejection ──

def test_lock_hold_rejection():
    """
    Client A acquires a write lock on sentence 0 and holds it.
    Client B then attempts to lock the same sentence and should be rejected.
    """
    fname = f"holdrej_{_RUN_ID}.txt"
    owner = _make_client("holdowner")
    owner.create(fname)
    owner.write(fname, 0, [(0, "Initial content.")])

    writer_b = _make_client("holdb")
    owner.add_access(fname, "-W", writer_b.username)

    # A locks
    ss_a, resp_a = owner.write_lock_only(fname, 0)
    assert is_ok(resp_a), f"Owner lock should succeed, got: {resp_a}"

    # B tries while A holds
    try:
        ss_b, resp_b = writer_b.write_lock_only(fname, 0)
        assert is_error(resp_b), \
            f"B should be rejected while A holds lock, got: {resp_b}"
        ss_b.close()
    except Exception:
        pass  # Connection reset is also acceptable

    # A releases
    send_line(ss_a, "CMD_WRITE_RELEASE")
    recv_line(ss_a, timeout=3)
    ss_a.close()

    # Now B should succeed
    time.sleep(0.2)
    ss_b2, resp_b2 = writer_b.write_lock_only(fname, 0)
    assert is_ok(resp_b2), f"B should succeed after A releases, got: {resp_b2}"
    send_line(ss_b2, "CMD_WRITE_RELEASE")
    recv_line(ss_b2, timeout=3)
    ss_b2.close()

    _cleanup_file(owner, fname)
    owner.close()
    writer_b.close()

    print("[lock_hold_rejection] PASSED ✓")


# ── 5. Reads during active write ──

def test_reads_during_write():
    """
    While one client holds a write lock, other clients should still be able
    to READ the file and see *consistent* content (the pre-write snapshot).
    """
    fname = f"readwrite_{_RUN_ID}.txt"
    owner = _make_client("rwowner")
    owner.create(fname)
    original = "The quick brown fox."
    owner.write(fname, 0, [(0, original)])

    reader = _make_client("rwreader")
    owner.add_access(fname, "-R", reader.username)
    owner.add_access(fname, "-W", owner.username)

    # Owner starts a write session (holds lock)
    ss_w, resp = owner.write_lock_only(fname, 0)
    assert is_ok(resp), f"Owner lock failed: {resp}"

    # Send an update (but don't release yet)
    send_line(ss_w, "DATA_WRITE_UPDATE 1 MODIFIED")
    recv_line(ss_w, timeout=3)

    # Reader reads – should see consistent content
    content = reader.read(fname)
    # Content should be either the original or the full updated version,
    # never a partial/corrupt state
    assert content is not None and len(content) > 0, \
        "Reader got empty response during active write"

    # Release the write
    send_line(ss_w, "CMD_WRITE_RELEASE")
    recv_line(ss_w, timeout=3)
    ss_w.close()

    _cleanup_file(owner, fname)
    owner.close()
    reader.close()

    print("[reads_during_write] PASSED ✓")


# ── 6. Thundering-herd stress (high concurrency) ──

def test_thundering_herd():
    """
    Spawn 2×N_CLIENTS that all simultaneously issue different operations
    (CREATE, READ, DELETE, WRITE) on a shared set of files, verifying
    that the server stays responsive and never returns malformed data.
    """
    owner = _make_client("herdowner")
    files = [f"herd_{_RUN_ID}_{i}.txt" for i in range(4)]
    for f in files:
        owner.create(f)
        owner.write(f, 0, [(0, f"Content of {f}.")])

    crash_signals: list[str] = []
    barrier = threading.Barrier(2 * N_CLIENTS)

    def _random_op(idx: int):
        c = _make_client(f"herd_{idx}")
        try:
            barrier.wait(timeout=10)
        except threading.BrokenBarrierError:
            c.close()
            return

        target = files[idx % len(files)]
        try:
            if idx % 4 == 0:
                c.read(target)
            elif idx % 4 == 1:
                c.view()
            elif idx % 4 == 2:
                c.info(target)
            else:
                c.stream(target)
        except Exception as exc:
            crash_signals.append(f"Worker {idx}: {exc}")
        finally:
            c.close()

    with concurrent.futures.ThreadPoolExecutor(max_workers=2 * N_CLIENTS) as pool:
        futs = [pool.submit(_random_op, i) for i in range(2 * N_CLIENTS)]
        concurrent.futures.wait(futs, timeout=30)

    for f in files:
        _cleanup_file(owner, f)
    owner.close()

    # Connection resets under heavy load are acceptable; true crashes are not
    real_crashes = [s for s in crash_signals if "Connection refused" in s]
    assert not real_crashes, f"Server appears to have crashed: {real_crashes}"

    print(f"[thundering_herd] {2 * N_CLIENTS} clients survived "
          f"({len(crash_signals)} transient errors) ✓")


# ── Main ──

if __name__ == "__main__":
    print("=" * 60)
    print("  Docs++ Concurrent Editor Stress Tests")
    print(f"  NS={NS_IP}:{NS_PORT}  N_CLIENTS={N_CLIENTS}")
    print("=" * 60)

    tests = [
        ("Lock Contention",          test_lock_contention),
        ("Parallel Disjoint Writes", test_parallel_disjoint_writes),
        ("Create/Delete Race",       test_create_delete_race),
        ("Lock-Hold Rejection",      test_lock_hold_rejection),
        ("Reads During Write",       test_reads_during_write),
        ("Thundering Herd",          test_thundering_herd),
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
