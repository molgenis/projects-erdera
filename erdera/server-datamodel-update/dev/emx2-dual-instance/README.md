# EMX2 Dual Instance Runner

Run **two isolated MOLGENIS EMX2 versions side by side** on one machine — each with its own JVM, its own throwaway PostgreSQL cluster, and its own HTTP port — for comparing versions, testing migrations, or reproducing behaviour differences between releases.

The setup consists of three files:

| File                             | Purpose                                                                                               |
|----------------------------------|-------------------------------------------------------------------------------------------------------|
| `run_emx2_dual_instance.py`      | Orchestrator: starts both instances, waits until both web apps respond, shuts everything down cleanly |
| `molgenis-emx2-13.195.0-all.nix` | Nix shell providing JDK 21 + PostgreSQL and EMX2 **13.195.0**                                         |
| `molgenis-emx2-13.243.2-all.nix` | Nix shell providing JDK 21 + PostgreSQL and EMX2 **13.243.2**                                         |

## What gets started

Each `.nix` file builds a fully pinned environment (nixpkgs `nixos-24.05`, JDK 21, PostgreSQL) and downloads the matching EMX2 JAR from GitHub releases. Nothing is installed globally; everything lives inside the Nix shell.

| Instance | EMX2 version | Web port | PostgreSQL port | Data dir   | Log file          |
|----------|--------------|----------|-----------------|------------|-------------------|
| 1        | 13.195.0     | 8080     | 5432            | .pgdata_0/ | emx2-13.195.0.log |
| 2        | 13.243.2     | 8081     | 5433            | .pgdata_1/ | emx2-13.243.2.log |

On entering the shell, the `shellHook` automatically:

1. Initialises a throwaway PostgreSQL cluster in the project directory (first run only),
2. Starts PostgreSQL via `pg_ctl` (if not already running on its port),
3. Creates the `molgenis` role and database if they don't exist,
4. Waits up to ~30 s for PostgreSQL to accept connections.

So to bring an instance up, the only thing left for you (or the Python script) to do is start the JVM: `java -jar $EMX2_JAR`.

## Prerequisites

**Nix** package manager (with flakes not required) — https://nixos.org/download/
**Python ≥ 3.10** with `uv` (the script carries a PEP 723 header so `uv run` handles the rest), or any plain Python 3.10+

No global Java or PostgreSQL installation is needed — both come from the pinned nixpkgs revision inside each `.nix` file.

> First run only: Nix downloads nixpkgs (~cached afterwards) and the EMX2 JARs, so the initial start can take a few minutes depending on your connection.

## Usage

From the directory containing the script and both `.nix` files:

```
# Start both instances, wait until both respond, then shut down automatically
uv run run_emx2_dual_instance.py

# Start both instances and KEEP them running until you press Ctrl+C
uv run run_emx2_dual_instance.py --keep-running
```

Without `uv`:

```
python3 run_emx2_dual_instance.py [--keep-running]
```

Once you see `Both EMX2 instances are running.`:

- EMX2 13.195.0 → http://localhost:8080/
- EMX2 13.243.2 → http://localhost:8081/

## What the script does

1. Starts both `nix-shell <file>.nix --run "java -jar $EMX2_JAR"` processes, each in its own session/process group, output captured to the instance's log file.
2. Polls `http://localhost:<port>/` on both instances (1 s interval) until both answer HTTP — or fails after the timeout (`WAIT_TIMEOUT_S`, default **600 s**, override with `--timeout`), printing which instance(s) didn't come up.
3. Without `--keep-running`: shuts everything down immediately. With `--keep-running`: keeps both alive and monitors them until Ctrl+C.
4. **Shutdown (always runs, also on error or Ctrl+C):**
    - Sends `SIGTERM` to each instance's process group (kills both `nix-shell` and the JVM; escalates to SIGKILL after 15 s).
    - Explicitly stops each PostgreSQL cluster with `pg_ctl -D '$PGDATA' stop`, because `pg_ctl start` detaches Postgres from the process group.

## Exit codes

- **0** — both instances came up and were shut down cleanly
- **1** — an instance exited early (see its log file) or the startup timeout was hit

## Configuration

Everything interesting is configured in two places:

In `run_emx2_dual_instance.py` — the `INSTANCES` list at the top:

```
INSTANCES = [
    {"nix": "molgenis-emx2-13.195.0-all.nix", "port": 8080, "log": "emx2-13.195.0.log"},
    {"nix": "molgenis-emx2-13.243.2-all.nix",  "port": 8081, "log": "emx2-13.243.2.log"},
]
```

- `nix` — the nix file to launch
- `port` — **must match `MOLGENIS_HTTP_PORT` (i.e. `webPort`) in that `.nix` file**, since the health check polls this port
- `log` — where stdout/stderr of the instance is written

`WAIT_TIMEOUT_S` (default 600) controls how long the script waits for both web apps to answer; override per run with `--timeout <seconds>`. The generous default covers the first run, where Nix downloads nixpkgs and the JARs and the JVM cold-starts.

`In the .nix files` — the port/data settings in the `let` block:

```
pgPort  = "5432";   # PostgreSQL port (instance 1; instance 2 uses 5433)
webPort = "8080";   # MOLGENIS_HTTP_PORT (instance 1; instance 2 uses 8081)
```

Plus `PGDATA` (`.pgdata_0` / `.pgdata_1`), the JDBC URI, and the `molgenis` database credentials (user/pass: molgenis/molgenis).

Because every instance uses distinct ports and its own `PGDATA`, there are no conflicts between them.

## Adding a different EMX2 version

To pin a new EMX2 release (or swap out one of the existing ones), create a copy of one of the `.nix` files and update three things in its top block: the **release URL**, the **sha256**, and the ports/data dir (must not collide with other instances). Then register it in `INSTANCES` in the Python script.

### 1. Copy and adjust the nix file

```
cp molgenis-emx2-13.243.2-all.nix molgenis-emx2-<VERSION>-all.nix
```

Then edit the copied file:

```
let
  nixpkgs = fetchTarball "https://github.com/NixOS/nixpkgs/archive/nixos-24.05.tar.gz";
  pkgs = import nixpkgs { config = {}; overlays = []; };

  emx2 = pkgs.fetchurl {
    url = "https://github.com/molgenis/molgenis-emx2/releases/download/v<VERSION>/molgenis-emx2-<VERSION>-all.jar";
    sha256 = "sha256-<...>";   # see step 2
  };

  pgPort  = "5432";   # pick ports not used by the other instances
  webPort = "8080";   # and update the entry in INSTANCES to match
in
...
```

Also give it its own data directory (e.g. `PGDATA = builtins.toString ./.pgdata_2;`) so the new instance gets a fresh, isolated PostgreSQL cluster. Or alternativly reuse the previous data directory.

### 2. Get the correct sha256 with nix hash convert

`pkgs.fetchurl` verifies the download against the `sha256` attribute and refuses to build if the hash is wrong, so this must be exact. The value Nix expects is the **base64 SRI form**, which looks like:

```
sha256-S9gcWOrztRINE7xzZSmt3Is1Jwvzo2bYyAwBlnBShdc=
```

(the literal prefix `sha256-` followed by the base64-encoded digest, ending in `=`).

1. Download the release JAR once (any location works):

```
curl -LO https://github.com/molgenis/molgenis-emx2/releases/download/v<VERSION>/molgenis-emx2-<VERSION>-all.jar
```

2. Compute its sha256 as hex, then let Nix convert the hash to the format the expression needs:

```
HEX=$(shasum -a 256 molgenis-emx2-<VERSION>-all.jar | awk '{print $1}')   # on macOS; use sha256sum on Linux
nix hash convert --hash-algo sha256 --to sri "$HEX"
```

`--to sri` prints the complete `sha256-<base64>=` string you can paste straight into the file. (Use `--to base64` if you only want the digest part after the `sha256-` prefix.) This is the same conversion used to produce the hashes in the existing `.nix` files, as noted in their comments.

> Tip: even simpler, `nix hash convert` also accepts the bare hash printed by `shasum/sha256sum`, and older Nix versions (< 2.18) use `nix hash to-sri --type sha256 <hex>` instead.

Copy the value into the `sha256` attribute.

### 3. Register the new instance in the Python script

```
INSTANCES = [
    ...,
    {"nix": "molgenis-emx2-<VERSION>-all.nix", "port": 8080, "log": "emx2-<VERSION>.log"},
]
```

Remember: `port` here must be the same `webPort` you set in the `.nix` file, because the script's health check polls that port.

### Verify

```
uv run run_emx2_dual_instance.py
```

Every instance in `INSTANCES` is now started, health-checked, and torn down as usual.

## Files & artefacts created at runtime

| Path	| Meaning |
| ---| ---|
| `.pgdata_0/`, `.pgdata_1`/	| Throwaway PostgreSQL clusters (persist between runs; delete to start from scratch) |
| `emx2-13.195.0.log`, `emx2-13.243.2.log` |	Captured output of each `nix-shell` / JVM run |

Data persists across runs, which makes this convenient for repeated comparison/testing sessions. Remove the `.pgdata_*` directories to reset the databases to a clean state.

## Troubleshooting

- **"exited early with code ..."** — check the instance's log file named in the error message. Common causes: a port (8080/8081 or 5432/5433) already occupied by another service, or a stale lock in `PGDATA` after an unclean shutdown (`pg_ctl -D` .`pgdata_X stop`, then retry).
- **Startup timeout** — the JVM (especially first run) may simply need longer. Rerun with a larger `--timeout` (or increase `WAIT_TIMEOUT_S`), or use `--keep-running` and watch the log files.
- **PostgreSQL failed to start** — the shell hook prints the last 20 lines of `$PGDATA/postgres.log`; read that for the actual error.
- **Leftover PostgreSQL after a crash** — `pg_ctl` starts Postgres detached, so a hard kill of the script can leave it running: `nix-shell molgenis-emx2-13.195.0-all.nix --run "pg_ctl -D '$PGDATA' stop"` (and likewise for the second file), or kill the `postgres` processes listening on 5432/5433.
- **Wrong JAR checksum after updating the version** — regenerate the hash as described under Adding a different EMX2 version, step 2.