# Harbor evaluation

This package runs the native Orchestral CLI in Harbor Docker task environments.
Harbor supplies the instruction, task environment, execution deadline, verifier,
and reward. The adapter does not read solutions or implement its own grader.
It requires Python 3.12+, Docker, and a Linux Orchestral executable matching the
task image architecture. Harbor is pinned to 0.22.0.

## Build and install

From the repository root:

```sh
uv sync --project testing/orchestral-harbor
```

Build a static Linux executable outside the task containers. On macOS, for the
amd64 Terminal-Bench images:

```sh
rustup target add x86_64-unknown-linux-musl
CARGO_PROFILE_DEV_DEBUG=0 CARGO_INCREMENTAL=0 \
  uv run --project testing/orchestral-harbor \
  --with cargo-zigbuild==0.23.4 --with ziglang==0.14.1 \
  cargo zigbuild --locked -p orchestral-cli --target x86_64-unknown-linux-musl
```

The executable is `target/x86_64-unknown-linux-musl/debug/orchestral`.
An ordinary Linux build also works when its libc and architecture match the task
image. A macOS executable is rejected before installation. The adapter records
the executable SHA-256; retain the source revision alongside the run.

## Validate the environment before spending model quota

Run a small official subset with its reference solution first:

```sh
uv run --project testing/orchestral-harbor harbor run \
  -d terminal-bench@2.0 -i log-summary-date-ranges \
  -a oracle -n 1 -k 1 --max-retries 0 \
  --jobs-dir /tmp/orchestral-harbor-jobs --job-name oracle-preflight
```

Inspect the per-trial `result.json`, verifier logs, and reward. A missing reward,
image pull failure, or verifier exception is an environment failure; fix it
before evaluating the agent. `--install-only` provides a separate CLI installation
check without model calls or verification.

## Run Orchestral

After the oracle passes, run the same task selection with a configured model:

```sh
uv run --project testing/orchestral-harbor harbor run \
  -d terminal-bench@2.0 -i log-summary-date-ranges \
  -a orchestral_harbor:Orchestral -m google/gemini-3.1-pro-preview \
  --ak binary_path=/absolute/path/to/orchestral \
  --ak credential_file=/absolute/path/to/google-service-account.json \
  -n 1 -k 1 --max-retries 0 \
  --jobs-dir /tmp/orchestral-harbor-jobs --job-name orchestral-preflight
```

The credential file is used only for Google service-account authentication and
is copied into the disposable container outside the logs. Alternatively, export
the selected provider's API key (`GOOGLE_API_KEY`, `OPENAI_API_KEY`,
`OPENROUTER_API_KEY`, or `DEEPSEEK_API_KEY`) and omit `credential_file`.
Supported model prefixes are `google/`, `openai/`, `openrouter/`, and `deepseek/`.
For container access through a host proxy, pass a reachable container-side URL
using `--ae HTTPS_PROXY=http://host.docker.internal:PORT`; host loopback addresses
do not refer to the host from inside a container. Standard `HTTP_PROXY`,
`HTTPS_PROXY`, `ALL_PROXY`, and `NO_PROXY` variables, including lowercase forms,
are forwarded to the CLI and its commands. This does not configure Harbor's
image downloads or the verifier's environment.

To use a pinned local checkout of official tasks, replace `-d` with
`-p /absolute/path/to/terminal-bench-2` and keep the same `-i` filter. Record its
commit and Harbor's task/image identities. Do not change the task instructions,
tests, or scoring rules between agents.

## Execution and result contract

- Each trial installs the same binary, preserving the task image's working
  directory. No host repository or user configuration is mounted into the task.
- `agent.input_requests_enabled: false` removes the input-request capability
  and tool. Unsolicited input calls fail without opening a pending request.
  Interactive applications retain the default `true` setting.
- `tools.exec.sandboxed_execution_enabled: false` exposes only explicit approved
  command execution; official images do not need a nested bubblewrap sandbox.
  Each command still supplies an escalation request and justification, and the
  native Host checks an exact approval capability before execution. The adapter
  supplies approval inside the disposable Docker container. It explicitly selects
  `--input-mode interactive` for that approval file. The independent
  `input_requests_enabled: false` setting keeps model questions disabled.
  This adapter accepts Docker environments only. Do not expose host workspace
  mounts or the Docker socket to benchmark containers.
- MCP and skills are disabled. Task-provided MCP/skills are rejected, rather
  than silently omitted. This adapter currently supports single-turn tasks;
  native resume, ATIF conversion, and automatic cost calculation are not exposed.
- Default ceilings are 128 model steps and 512 tool calls, with temperature 0 and
  8192 output tokens per model response. `--ak max_model_steps=...`,
  `--ak max_tool_calls=...`, `--ak max_output_tokens=...`, and `--ak temperature=...`
  override these settings. Reasoning models may consume the output allowance
  before producing visible content; record the allowance alongside their results.
  Harbor retains the task's timeout. Declare identical budgets when comparing
  agents, and report any remaining differences.
- `agent/adapter.json` records the binary digest and generated configuration;
  `stdout.txt`, `stderr.txt`, `journal/`, and `artifacts/` retain native evidence.
  A nonzero CLI exit remains an execution error, independent of verifier reward.
  Harbor also preserves logs when the agent times out.
- Usage accounting reads files directly under `journal/` and
  `journal/sessions/<shard>/`. It skips symlinks and deeper directories.
  The adapter counts committed requests and recorded retry attempts once across
  both layouts, even if one request emits several tool calls. Gemini input
  includes server-side tool input and output includes thinking tokens. Cached
  prompt tokens count once. Missing usage and unknown cost remain unknown.
  An interrupted request without a commit or a recorded retry is absent from
  these totals.

Small subsets validate integration; they are not full Terminal-Bench scores.
Separate reference failures, agent execution errors, incorrect solutions, and
successful solutions. Run logs and acceptance records belong outside Git.

## Adapter tests

```sh
uv run --project testing/orchestral-harbor \
  python -m unittest discover -s testing/orchestral-harbor/tests -v
cargo test -p orchestral-runtime --test generic_agent unattended_host_
```

## ARM64 qualification for the eight-task development subset

[The registry](terminal-tasks.json) pins the upstream revision and a SHA-256 digest of the relative paths and file contents in each task. The scripts require Python 3.12+, Harbor 0.22.0 and a disposable Linux ARM64 Docker host. Only run trusted task programs. Their builds and verifiers download dependencies. No model key is required for the oracle.

```bash
harbor datasets download orchestral-terminal@2.0 --registry-path terminal-tasks.json -o downloads
python qualify_terminal.py downloads/orchestral-terminal check-arm --task log-summary-date-ranges
```

Omit `--task` for all eight, or add `--build-only` to check the image build without qualifying any task. Each output directory must be new. The local ARM64 build pins the architecture-specific base image digest in the original Dockerfile. The task copy changes only the image reference. Check the image ID, original and rebuilt task hashes, resource limits and job records before reuse. Images may differ from the prebuilt upstream x86 images. Report this subset separately from upstream leaderboard results. The tool stops a task at the first error or non-unit reward. Three independent maximum rewards with no exceptions are required for qualification. Keep failed attempts alongside any later environment repairs.

For a separate diagnostic variant with dependency drift, select one task and pass a numeric pip constraint such as `--task build-cython-ext --pip-pin planarity==0.6`. The generated image records the constraint and sets `PIP_CONSTRAINT` for the oracle, clients and verifier. This changes dependency resolution. Require fresh controls and a separate result table. A failed original environment remains recorded.


When Docker cannot download the pinned SQL input, download the [exact database revision](https://huggingface.co/datasets/pimpalgaonkar/terminalbench-sqlite-db/resolve/84e42d43436afd2c21b4d3f94c05383fd3a6f78e/oewn.sqlite) on a connected machine. Use `--task query-optimize --cached-oewn /path/to/oewn.sqlite`. The builder verifies the upstream [LFS pointer](https://huggingface.co/datasets/pimpalgaonkar/terminalbench-sqlite-db/raw/84e42d43436afd2c21b4d3f94c05383fd3a6f78e/oewn.sqlite) digest against the supplied bytes, then replaces only the matching download with a local copy. The recorded image metadata includes that digest. Keep the original file permissions, SQL, oracle and verifier.

### Offline client startup

For the ARM64 smoke test, put a static `orchestral` binary in a fresh private directory on the Linux host. In that directory install the pinned clients and Node with `npm install --ignore-scripts --save-exact --no-audit --no-fund @earendil-works/pi-coding-agent@1.11.0 opencode-linux-arm64@1.19.6 node-linux-arm64@24.14.0`. Use the client directory only for these files. Run `python client_smoke.py /path/to/clients IMAGE [IMAGE ...]` with locally built image IDs or tags. This invokes only the version commands, records binary and lockfile digests, and disables external networking, elevated capabilities and filesystem writes outside temporary storage. Use the directory owner's UID to read the private installation. Results describe startup only. Real trials require per-client isolation, a common metered endpoint and separate action logs.

### Offline tool round trip

With the same private client directory on a Linux ARM64 host, run the following from the repository root. The Python image should be an available local CPython 3.13 image with `/usr/local/bin/python`. Supply the images built and inspected above.

```sh
python3 testing/orchestral-harbor/transport_smoke.py "$clients" "$python_image" "$image" > transport.jsonl
```

Each trial uses a fresh temporary workspace and a separate HTTP fixture in a Docker network namespace with only loopback. The fixture issues a file read. It requires the exact random marker from the tool output before sending the final reply. A successful check requires two requests, a normal native process exit and that reply in the client output. No real credential or source of live model responses is used. Only the client launcher and synthetic workspace are tested. The actual Harbor task, official verification and paid metering are separate steps.

### Reconcile the ARM64 reference runs

Run `python qualification_report.py ROOT BUILD_DIRECTORY [LATER_BUILD_DIRECTORY ...]` on the Docker host. Keep the downloaded suite under `ROOT/orchestral-terminal` and supply build directories relative to `ROOT`. The script selects the latest qualifying build in that order and checks the stored trial digests, task and verifier content, budgets, local image ID and three consecutive Oracle results. The first manual preflight has a separate fallback for its two original job directories. Its original base digest is unknown.

The [ARM64 evidence](../orchestral-coding-eval/reports/2026-12-23-arm64-oracles.json) covers seven tasks without a new package constraint and a separate dependency variant. It describes the local rebuilds only. These runs do not validate network-restricted attempts on tasks that require downloads during the agent phase.

### Metered single-agent transport

Use a private Linux ARM64 host directory, accessible only to its owner. Place the clients under `peers/`, the pinned Harbor virtualenv under `.venv/` and copies of the following evaluation code at their repository-relative paths. Include this directory's Python modules, the adapter under `src/`, and the native launcher, meter, session, process tree and peer replay modules from `testing/orchestral-coding-eval/agents/`. Keep credentials, model logs and user documents off the host. The host needs the local CPython 3.13 digest listed in `metered_agent.py`. Run from the local evaluator with an existing SSH host key and socket forwarding enabled.

```sh
python testing/orchestral-harbor/terminal_probe.py "$host" "$remote_dir" "$new_results_dir"
```

The default upstream is a local fixture. An explicit `--live` uses the evaluator's configured key, GPT-6 Luna, medium reasoning, 6 requests per client, 4,096 output tokens per request, 90 seconds of agent time and a shared estimated USD 0.35 ceiling for this synthetic check. No provider key enters the job. Each client must copy a random file using a command, obtain its contents and return the requested marker. Check the local meter, stdout and Harbor reward together. The three trials are independent and cannot be used as benchmark scores.

The adapter checks the single Compose service and read-only client mount, disconnects the task network, and starts an unprivileged relay in that network namespace. Its loopback listener connects only to the private Unix socket forwarded to the local meter. After the agent exits, remove the relay and check for remaining processes before reconnecting for verification. An unresolved process aborts verification. Harbor resources and the external meter control separate limits. Keep the original trial logs private and reconcile request IDs locally. This adapter is specific to trusted, single-service Docker fixtures.

To test the Harbor package allowlist with the same synthetic task, add `--packages`. Use `--no-network` to exercise the shared sidecar in deny-all mode. The default disconnected fixture uses a different Docker network lifecycle. Only a network explicitly disconnected by the adapter is reconnected by it. The adapter inspects the Docker Compose network owner and checks the active Harbor policy before launching a client. This needs the Harbor 0.22 network helper images. The local launcher uses their upstream digests through a registry mirror, without changing the installed Harbor code. Reconcile local receipts with `python terminal_probe.py summarize "$new_results_dir"`. This checks response identities, estimated charges, the copied file, the marker and the instruction digest before export.

For offline failure checks, use the same three binaries and inventory as the timed trials. Each client runs twice against a synthetic upstream with external network access disabled.

```sh
python testing/orchestral-harbor/terminal_failures.py run "$host" "$remote_dir" "$fresh_dir"
python testing/orchestral-harbor/terminal_failures.py summarize "$fresh_dir" "$inventory"
```

The first command copies a file before either waiting past a 12 second deadline or attempting a second model call with a one-request cap. All six file checks must pass and all six deliveries must fail, even on a zero CLI exit. On timeout the adapter records descendant identities before interrupting the CLI. It checks birth times before signalling any remaining tool. A separate container process check blocks verification if cleanup is uncertain. The [control report](../orchestral-coding-eval/reports/2026-12-23-terminal-failures.json) contains result digests and counts only. These probes do not exercise a whole campaign's spending limit.

For the three package-dependent tasks run `python phase_network.py NEW_OUTPUT TASK_PATH [TASK_PATH ...]` on the Docker host against qualified task copies. Each new copy changes only the agent-phase network policy. PyPI, the Git source and Debian are enabled only for the corresponding reference programs. The verifier keeps its original network settings. Use these same copies and policy when comparing agents. Keep a failed or incomplete control out of the main table.

### Restricted reference controls and download failures

For the five remaining tasks, `phase_network.py` sets Harbor's agent phase to `no-network`. Use the exact task copy for subsequent trials. For all eight tasks keep the verifier settings and original timeouts. A positive reference needs three consecutive rewards of 1 and a clean Oracle exit in each trial. Harbor 0.22 records a nonzero script exit in `agent/exit-code.txt` even when the reward is 1. The launcher and receipt checker also require an Oracle log. A modified dependency set is reported separately.

The stock ARM64 git-multibranch build lacks tmux. The Oracle's final command exits 127. To test the impact of adding the missing tool, build an explicitly labeled alternate image.

```sh
python qualify_terminal.py orchestral-terminal arm-git-tmux --task git-multibranch \
  --apt-pin libevent-core-2.1-7t64=2.1.12-stable-9ubuntu2.3 \
  --apt-pin libutempter0=1.2.1-3build1 --apt-pin tmux=3.4-1ubuntu0.3 --build-only
```

On this host the verifier occasionally failed to download the upstream uv or Python release before running any tests. For a separate transport check pass `--verifier-cache PATH` to `phase_network.py`. Place only the following unmodified upstream archives in PATH, keeping the relative paths in `verifier_cache.ARCHIVES`. The fixed SHA-256 values come from the [uv release checksum](https://github.com/astral-sh/uv/releases/download/0.9.5/uv-aarch64-unknown-linux-gnu.tar.gz.sha256) and [Python release checksums](https://github.com/astral-sh/python-build-standalone/releases/download/20251014/SHA256SUMS).

- [uv 0.9.5](https://github.com/astral-sh/uv/releases/download/0.9.5/uv-aarch64-unknown-linux-gnu.tar.gz)
- [CPython 3.13.9](https://github.com/astral-sh/python-build-standalone/releases/download/20251014/cpython-3.13.9%2B20251014-aarch64-unknown-linux-gnu-install_only_stripped.tar.gz)

The verifier adapter uploads these files only after agent exit and sets the upstream installer's download location and uv's Python mirror for that verification. It invokes Harbor's normal verifier with the original tests, reward parsing and deadlines. Other packaging traffic still depends on the network. Match this mode for all compared clients of a given task.

Reconcile the original ARM64 build manifest and the restricted series using the same private workspace on the host that holds the Docker images. Include failed series. Supply metadata for each new build with `--variant`. An interrupted series, a missing lock, a modified package or a changed resource setting cannot establish qualification.

```sh
python phase_report.py orchestral-terminal receipts.json net-1 net-2 net-tmux net-tmux-2 net-cached-2 \
  --variant arm-git-tmux/git-multibranch.image.json > restricted.json
```

### Replacement order for environment failures

Keep the original eight-task registry and every disqualification. The [replacement list](terminal-reserve.json) was generated before any client trial using the same Terminal-Bench 2.0 source revision and the original 89-task registry order. Match exact category, difficulty, agent, verifier and build timeouts, CPU, memory, storage and GPU requirements. Do not choose by model performance. Restrict replacement to the two tasks that failed unmodified controls. Try only the first candidate per slot unless it is disqualified and the reason is recorded. A diagnostic variant cannot fill its own slot.

To reproduce, check out all task.toml files at the registered commit, then the three reserved task trees. Run `python select_replacements.py PATH_TO_CHECKOUT HARBOR_REGISTRY_JSON` and compare the resulting bytes with `terminal-reserve.json`. Only the registry snapshot and source commit identified in the list should be used. Keep reference scripts and tests on the evaluator host.

Build only the next replacements that match the order above. Use a separate destination tree, and pass the same archive cache to all compared clients where the reference used it.

```sh
python qualify_terminal.py RESERVE_SOURCE arm-reserve-1 --reserve --build-only \
  --task sqlite-db-truncate --task nginx-request-logging
python phase_network.py net-reserve-1 arm-reserve-1/tasks/sqlite-db-truncate \
  arm-reserve-1/tasks/nginx-request-logging --verifier-cache package-cache
```

Include `net-reserve-1` among the series passed to `phase_report.py`, add `--reserves RESERVE_SOURCE` and provide both new image JSON files via separate `--variant` arguments. That option supplies image metadata. Only actual additional dependency pins label a build as a dependency variant. The report links each eligible slot to its actual task and requires three matching sets of distinct, successful pytest identities, zero skips and the same counts in both the CTRF report and pytest transcript. Ineligible originals retain their separate records. The selector will not advance past the first replacement without a separate recorded decision.

### Tasks that require a running service

The public instructions for `kv-store-grpc` and `nginx-request-logging` require a server to keep running after the client exits. Qualify them again with the restricted verifier network below. Retain earlier series in the report. Only service-aware controls count for these tasks.

```sh
python phase_network.py net-service-1 arm-qualification-1/tasks/kv-store-grpc \
  arm-reserve-1/tasks/nginx-request-logging --service --verifier-cache package-cache
```

The private meter is disconnected before verification. A surviving process is allowed only on these tasks with a matching instruction, a clean client exit, and Harbor's isolated network. The default policy denies outbound access during phase changes. The verifier can fetch dependencies only from the registered package hosts. Check each service handoff independently before crediting the attempt. For every client, preserve the process count, actual client exit, elapsed milliseconds and independent reward separately. Nonzero exits and interrupted delivery cannot count as success.

### Prepare the terminal matrix

Keep both workspaces private. Install the same locked Harbor version and evaluator sources on both hosts. Use the actual release candidate and pinned native peers in the worker's dedicated `peers/` tree. Rebuild the inventory if any executable, task, verifier, network configuration, image or driver changes. Create a complete restricted report first.

```sh
# Worker root, with all the contributing trial folders
H=testing/orchestral-harbor
.venv/bin/python -B "$H/terminal_trials.py" inventory restricted.json \
  net-1 net-2 net-cached-2 net-reserve-1 net-service-1 net-query-1 \
  --cache package-cache > inventory.json
```

Transfer only the inventory to the metering host. Confirm the qualification report digest, task identities, client versions and hashes against the release record. The planner refuses a partial inventory. Keep the approved shares of the global experiment budget separate for each campaign.

```sh
# Metering host
H=testing/orchestral-harbor
KEY=$("$H/.venv/bin/python" -B "$H/terminal_trials.py" plan inventory.json plan.json \
  --usd "$TERMINAL_USD" --seconds "$TERMINAL_SECONDS")
"$H/.venv/bin/python" -B "$H/terminal_trials.py" run "$HOST" "$REMOTE" "$KEY" \
  plan.json ORIGINAL_TASK_ROOT RESERVED_TASK_ROOT output
```

The command above checks local prompts without opening a provider connection. To execute, copy that exact plan to `$REMOTE/plan-$KEY.json` on the worker and explicitly append `--live` to the run command. Credentials stay on the metering host. Eight tasks × five serial blocks × three rotated clients use the original task and verifier timeouts, with at most 96 upstream requests per client attempt and 4,096 output tokens per request. The worker refuses to reuse an attempt directory. Each trial saves a separate CLI, verifier and billing record. Retain incomplete campaigns for reconciliation. Do not delete failed rows to force a retry. Service behavior, changed files and final claims still need independent review. The driver assigns no automatic overall passes.

### Verifier setup failures

A zero reward can occur before pytest starts. Inspect the original worker in place. Only the private inventory of hashes, phase markers, outcomes and indices should move to the metering host. A partial inventory is diagnostic and cannot authorize replacements.

```bash
.venv/bin/python -B "$H/terminal_incidents.py" "$ORIGINAL" "$KEY" "$PRIVATE_INVENTORY"
```

A completed test report keeps its verdict. An agent timeout remains a client failure. Setup failures require evidence of a failed download or a stalled installer with no evidence of test startup. A timeout ending on the shell activation message also requires the later package installation marker in all three locked Oracle runs. Missing reports with no such evidence remain unresolved. The classifier receives no client scores or responses. Preserve the original ledger, trial directories and time limit.

For a pip installation failure, require both resolver diagnostics for the exact pytest version pinned by the script, followed by a missing pytest command. Check that all three successful reference logs show the same pin before test startup. Keep partial test runs and ambiguous logs under review.

For a completed parallel campaign whose original meter missed a quoted OpenCode argument, check the digest of the complete first user message against the escaped, quoted form built from the locked instruction. The following command runs from the Harbor adapter directory, checks the remote evidence against all local receipts and writes only missing settlement files. Omit `save=True` for a dry run. It never starts a client.

```bash
"$PY" -B - "$RUN" "$KEY" "$TASKS" "$RESERVES" "$PRIVATE_INVENTORY" <<'PY'
import os, sys
from pathlib import Path
from terminal_parallel import settle_existing
os.umask(0o077)
root, key, tasks, reserves, evidence = sys.argv[1:]
print(settle_existing(Path(root), key, Path(tasks), Path(reserves), Path(evidence), save=True))
PY
```

The replacement worker uses the same images, CPU and memory limits, client distribution and task definitions. In a separate private worker root, prepare the two verified release archives described above. From the Harbor adapter directory, add the pinned AArch64 wheels to that cache and compare against the published manifest. The four files retain the selected PyPI digests from the resolved platform locks. No source builds or unpinned downloads are accepted.

```bash
curl -fsSL https://astral.sh/uv/0.9.5/install.sh -o "$CACHE/uv-installer.sh"
echo "8402ab80d2ef54d7044a71ea4e4e1e8db3b20c87c7bffbc30bff59f1e80ebbd5  $CACHE/uv-installer.sh" | sha256sum -c -
"$PY" -B verifier_wheels.py "$CACHE/wheels" \
  --target verifier-releases/base.txt 13 36 \
  --target verifier-releases/http.txt 13 36 \
  --target verifier-releases/process.txt 13 36 \
  --target verifier-releases/http.txt 11 36 \
  --target verifier-releases/process.txt 11 36 \
  --target verifier-releases/data.txt 13 36 \
  --target verifier-releases/data.txt 11 41 > "$WORK/wheel-digests.json"
cmp verifier-wheels.json "$WORK/wheel-digests.json"
"$PY" -B verifier_apt.py "$CACHE"
```

Keep the original release snapshot with the private evidence. The APT manifest pins 10 signed InRelease files, 22 ARM64 package indexes and 46 package archives. The loader accepts existing files only when their digests match. A moving upstream repository may already have replaced those files. In that case restore the saved cache. If a signed release has expired or is unavailable, register a new snapshot and repeat all 24 controls. Keep signature, freshness and package checks enabled.

To refresh a snapshot, fetch the signed metadata and component indexes for the image suites listed by `apt_sources`. Check each index against the corresponding signed InRelease. In disposable copies of the pinned images with networking disabled, point APT at that local mirror and run `apt-get update` and `apt-get --print-uris install -y curl`. Collect the union of archive paths and their SHA-256 values from the authenticated indexes. Fetch and verify those archives. Repeat the installation offline, keeping the image's own archive keyring. Regenerate the sorted JSON path-to-digest mapping relative to `$CACHE/apt` and pin its digest in `verifier_cache.py` before registration. Never install these dependencies into measured client images.

At verification time `APT_CONFIG` selects the private file mirror for package downloads in the current container. The original package manager still updates, selects and installs packages. The client environment, task scripts, resource limits and timeouts stay unchanged.

The installer digest matches the upstream 0.9.5 release asset. After the agent exits, only the verifier receives a private copy and a curl wrapper. The wrapper sends the exact pinned installer URL to that file and preserves curl options and exit status. Every other URL is passed through unchanged. The original test script controls package selection, runs pytest and assigns the reward. No extra directory is mounted for a client. Run the following on the new worker with the original metering sources frozen at the registered revision. The first invocation uses the local Oracle with no model calls. Repeating it without the flag checks the receipts without starting more containers.

```bash
.venv/bin/python -B "$H/terminal_controls.py" "$ORIGINAL/plan-$KEY.json" "$CACHE" "$CONTROLS" "$KEY" --live
.venv/bin/python -B "$H/terminal_controls.py" "$ORIGINAL/plan-$KEY.json" "$CACHE" "$CONTROLS" "$KEY"
```

The interpreter selected inside a worker may use CPython 3.11 or 3.13. Check that every lock resolves from the pinned wheels for both interpreters. The verifier stages a private `uv.toml` with `no-index = true` because uvx 0.9.5 still queries the registry with `UV_NO_INDEX=1`. Fully offline mode can prevent installation from the local Python mirror.

Run at most two Oracle references concurrently. Their pip socket reads use a 90-second timeout within the original task deadline. On the worker, place the separate private reference wheel set in `oracle-wheels/`. Only a reference with both PyPI hosts in its original allowlist gets a copy during setup. The runner checks the filename and SHA-256 manifest against `ORACLE_WHEELS`, records staging and checks the exact pip environment for each receipt. Keep the reference dependency names and locks private. All three measured clients keep their original configuration and receive no reference files.

Require 24 verified Oracle outcomes, including the exact original test identity digests. A control failure blocks use of this transport for the affected panel. Keep the assignment of replacement positions separate from the original and use the original trial indices throughout reconciliation.

### Reconcile the paired sample

After both runs finish, collect a private inventory on the replacement worker using the amended plan digest. The worker only holds the registered replacement positions. The local checker requires every one of those positions and rejects extras.

```bash
.venv/bin/python -B "$H/terminal_incidents.py" "$REMOTE" "$AMENDED_KEY" "$EXTRA" --partial
```

Transfer the inventory privately. From the frozen amended harness directory, run the separate review script with the frozen modules first on the import path. This command does not issue model requests.

```bash
PYTHONPATH="$PWD/src:$PWD" "$PYTHON" -B -c \
  'import runpy,sys; sys.path.append(sys.argv.pop(1)); runpy.run_module("terminal_review",run_name="__main__")' \
  "$REVIEW_CODE" "$ORIGINAL" "$REPLACEMENTS" "$REMOTE" "$INCIDENTS" "$REFERENCES" \
  "$TASKS" "$RESERVES" "$EXTRA" "$NEW_REPORT"
```

The report separates total spend including superseded attempts from the selected trials. An unresolved verifier withholds all three entries in its rotation. A client timeout counts as a failure. Keep the receipts and raw inventories private. Task constraints and answer evidence still require review.

The `metrics` section describes the Spark subset only. Costs in this section include all
attempts in adjudicated rotations, including failed attempts. The top-level selected
cost also includes the withheld rotations. Each pair uses common successes on the same
problem and repetition for latency. The report retains the full planned denominator
for coverage checks even if a rotation was withheld.

For each problem, the endpoints in `mechanical_bounds` assign every unresolved
rotation first a failure and then a success, keeping five slots per client. The report
averages each endpoint across problems. These limits describe uncertainty from
missing verdicts. They provide neither a sampling confidence interval nor credit
for any missing check. A missing receipt, inconsistent charge or duplicated trial
still stops reconciliation.

### Recheck a single terminal triplet

`terminal_sample.py` uses the frozen ARM64 inventory with the qualified verifier
cache. It chooses the lowest SHA-256 of the qualification digest, a colon and
the original slot name. Only the three positions in the first repetition of
that slot run. They keep their original order, per-client limits, task image,
network policy and verifier. The full order in the registration preserves
the original indices. Use the sample driver for this plan. The general matrix
runner would schedule the other positions too.

Use a fresh private directory on each host. On the worker, copy the original
client tree, replace only the Orch executable and retain the existing absolute
task and verifier-cache paths. Check the original tree and images with
`terminal_controls.check_environment` before replacing the executable.
Both hosts need matching Harbor and harness versions. From the worker root,
save the following output as `client.json` in the local sample directory.

```sh
PYTHONPATH=testing/orchestral-harbor .venv/bin/python -B - <<'PY'
import json
from pathlib import Path
from terminal_schedule import fingerprint, sha256
from client_smoke import BINARIES
root = Path("peers")
print(json.dumps({
    "client_tree": fingerprint(root),
    "clients": {k: sha256(root / v) for k, v in BINARIES.items()},
}))
PY
```

On the metering host, use the Harbor virtual environment and the retained
qualified replacement plan as `PARENT`. `BINARY` is the local copy of the
Linux executable. The commands below perform offline startup and plan checks.

```sh
cd testing/orchestral-harbor
.venv/bin/python -B terminal_probe.py "$HOST" "$REMOTE" "$SAMPLE/offline" --no-network
.venv/bin/python -B terminal_sample.py "$SAMPLE" "$PARENT" "$BINARY" "$ORIGINAL_TASK_ROOT"
```

Copy the plan to `$REMOTE/plan-$KEY.json` with the printed SHA-256 as `KEY`.
When authorized for live evaluation, append
`--key "$KEY" --live --host "$HOST" --remote "$REMOTE"` to the last command.
The spending limit applies to the three attempts combined. A verifier failure
or a partial triplet does not authorize a replacement.

For offline review, export `terminal_incidents.inventory(Path.cwd(), key, True)`
from the worker root to `$SAMPLE/proof.json` as JSON. Run the following
commands on the metering host. Use fresh output paths. The review preserves
the independent verifier outcome and the native delivery outcome separately.
Request gaps include client and transport work.

```sh
.venv/bin/python -B terminal_sample.py "$SAMPLE" "$PARENT" "$BINARY" "$ORIGINAL_TASK_ROOT" \
  --key "$KEY" --review "$SAMPLE/receipt.json"
.venv/bin/python -B terminal_sample_timing.py "$SAMPLE" "$SAMPLE/timing.json"
```
