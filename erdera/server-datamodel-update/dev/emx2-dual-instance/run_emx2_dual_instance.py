#!/usr/bin/env python3
# /// script
# requires-python = ">=3.10"
# ///
"""Start two EMX2 nix-shell instances, wait until both web apps respond,
then shut everything down gracefully on Ctrl+C or after the wait.

Usage:
    uv run run_emx2_dual_instance.py                  # wait for both, then stop
    uv run run_emx2_dual_instance.py --keep-running   # wait for both, keep them running
    uv run run_emx2_dual_instance.py --timeout 600    # allow up to 10 min to come up
"""

import argparse
import os
import signal
import subprocess
import sys
import time
import urllib.request

# One entry per instance: nix file, web port (must match MOLGENIS_HTTP_PORT
# in that .nix file), and the log file to capture its output.
INSTANCES = [
    {"nix": "molgenis-emx2-13.195.0-all.nix", "port": 8080, "log": "emx2-13.195.0.log"},
    {"nix": "molgenis-emx2-13.243.2-all.nix", "port": 8081, "log": "emx2-13.243.2.log"},
]

# Default max seconds to wait for both instances to come up. The first run
# can take several minutes (nix downloads nixpkgs + JARs, JVM cold start),
# so this is generous by default; override with --timeout.
WAIT_TIMEOUT_S = 600


def start_instance(inst):
    """Start one nix-shell EMX2 instance, logging to its log file."""
    cmd = ["nix-shell", inst["nix"], "--run", "java -jar $EMX2_JAR"]
    log = open(inst["log"], "w")
    print(f"Starting {inst['nix']} (logging to {inst['log']}) ...")
    return subprocess.Popen(
        cmd,
        stdout=log,
        stderr=subprocess.STDOUT,
        text=True,
        # Own process group so we can kill nix-shell + java together
        start_new_session=True,
    )


def is_up(port):
    """True if the EMX2 web app on this port answers HTTP."""
    try:
        with urllib.request.urlopen(f"http://localhost:{port}/", timeout=2) as r:
            return r.status < 500
    except Exception:
        return False


def wait_for_all(instances, procs, timeout_s):
    """Block until every instance responds, or the process died, or timeout."""
    deadline = time.monotonic() + timeout_s
    pending = set(range(len(instances)))
    while pending and time.monotonic() < deadline:
        for i in list(pending):
            inst = instances[i]
            if procs[i].poll() is not None:
                raise RuntimeError(
                    f"{inst['nix']} exited early with code {procs[i].returncode} "
                    f"(see {inst['log']})"
                )
            if is_up(inst["port"]):
                print(f"  [ok] {inst['nix']} is up on http://localhost:{inst['port']}/")
                pending.discard(i)
        if pending:
            time.sleep(1)
    if pending:
        names = ", ".join(instances[i]["nix"] for i in pending)
        raise TimeoutError(f"Timed out after {timeout_s}s waiting for: {names}")


def stop_instance(inst, proc):
    """Stop the JVM and the PostgreSQL cluster owned by this .nix file."""
    if proc.poll() is None:
        try:
            os.killpg(proc.pid, signal.SIGTERM)
            proc.wait(timeout=15)
        except Exception:
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except Exception:
                pass
    # Postgres is detached (pg_ctl start), so stop it explicitly.
    # Single-quoted so $PGDATA expands inside the nix-shell env.
    subprocess.run(
        ["nix-shell", inst["nix"], "--run", "pg_ctl -D '$PGDATA' stop"],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        timeout=30,
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--keep-running", action="store_true",
                        help="leave both instances running after they are up")
    parser.add_argument("--timeout", type=int, default=WAIT_TIMEOUT_S,
                        metavar="SECONDS",
                        help=f"max seconds to wait for both instances "
                             f"(default: {WAIT_TIMEOUT_S})")
    args = parser.parse_args()

    procs = []
    try:
        for inst in INSTANCES:
            procs.append(start_instance(inst))
        wait_for_all(INSTANCES, procs, args.timeout)
        print("\nBoth EMX2 instances are running.")
        if args.keep_running:
            print("Keeping them running. Press Ctrl+C to stop.")
            while all(p.poll() is None for p in procs):
                time.sleep(1)
    except (RuntimeError, TimeoutError) as e:
        print(f"\nERROR: {e}", file=sys.stderr)
        sys.exit(1)
    except KeyboardInterrupt:
        print("\nInterrupted.")
    finally:
        print("Shutting down ...")
        for inst, proc in zip(INSTANCES, procs):
            stop_instance(inst, proc)
        print("Done.")


if __name__ == "__main__":
    main()
