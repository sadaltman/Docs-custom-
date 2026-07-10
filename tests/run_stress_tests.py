#!/usr/bin/env python3
"""
run_stress_tests.py – Orchestrator that runs the full Docs++ stress-test suite.

Usage
~~~~~
Ensure the Name Server and at least one Storage Server are running, then::

    python tests/run_stress_tests.py                          # defaults
    NS_IP=10.0.0.5 NS_PORT=5001 N_CLIENTS=16 python tests/run_stress_tests.py

The script runs both test modules (concurrent editors + network partitions)
and prints a combined summary.
"""

import subprocess
import sys
import os

TESTS_DIR = os.path.dirname(os.path.abspath(__file__))
ROOT_DIR  = os.path.dirname(TESTS_DIR)


def _run_module(module_path: str, label: str) -> int:
    """Run a test module as a subprocess, returning its exit code."""
    print(f"\n{'━' * 64}")
    print(f"  ▶ {label}")
    print(f"{'━' * 64}\n")

    result = subprocess.run(
        [sys.executable, module_path],
        cwd=ROOT_DIR,
        env={**os.environ},  # inherit NS_IP, NS_PORT, N_CLIENTS
    )
    return result.returncode


def main():
    print("╔" + "═" * 62 + "╗")
    print("║  Docs++ Distributed FS – Full Stress Test Suite             ║")
    print("╚" + "═" * 62 + "╝")

    modules = [
        (os.path.join(TESTS_DIR, "test_concurrent_editors.py"),
         "Concurrent Editor Clash Tests"),
        (os.path.join(TESTS_DIR, "test_network_partitions.py"),
         "Network Partition & Fault Tolerance Tests"),
    ]

    results = {}
    for path, label in modules:
        rc = _run_module(path, label)
        results[label] = "PASS" if rc == 0 else "FAIL"

    print(f"\n{'━' * 64}")
    print("  Combined Results:")
    print(f"{'━' * 64}")
    for label, status in results.items():
        icon = "✓" if status == "PASS" else "✗"
        print(f"  {icon} {label}: {status}")

    all_pass = all(s == "PASS" for s in results.values())
    print(f"\n  Overall: {'ALL PASSED' if all_pass else 'SOME FAILED'}")
    print("━" * 64)
    sys.exit(0 if all_pass else 1)


if __name__ == "__main__":
    main()
