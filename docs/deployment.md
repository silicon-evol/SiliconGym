# Split-Host Deployment Handbook: GPU Training Server + Separate EDA Server

This handbook describes reusable procedures and the tools in `scripts/deployment/` for
split-host deployment. It is meant for trusted single-user deployments; it is not a
multi-tenant platform, a trainer, or a new EDA execution flow. Commands run from the project
root unless stated otherwise. Private data, Instance definitions, tool images, SSH keys and
network credentials are not part of `scripts/deployment/`.

## 1. File responsibilities and machine boundaries

| File in `scripts/deployment/` | Runs on | What it does; what it does not do |
| --- | --- | --- |
| `relay_service.py` | EDA server | Uses the durable process machinery to start/stop `bridge.py serve`, keeping separate logs and an exit receipt; does not schedule a separate EDA flow |
| `ssh_access.py client` | Training server | Generates a private SSH config and a fixed transport argv; does not accept model-generated SSH commands |
| `ssh_access.py authorized-key` | EDA server | Generates a public-key authorization entry restricted by source, restricted to one command, and with an expiry time; only writes a file for review, does not install the key |
| `rpc.py` | Training server | Calls `RemoteGymClient` and saves the request, result/error, digest and timing; does not implement the model loop, retries or scoring |

The communication chain is: a trusted adapter on the training server connects over SSH to
`bridge.py call` on the **EDA server**, which then reaches the long-running `bridge.py serve`
over a Unix socket **inside that EDA server**. The latter calls the Gym Runtime and the
editing/EDA containers. `call` is a short-lived forwarding connection; `serve` holds the
session. An SSH disconnect does not cancel EDA.

`bridge.py call` waits for the owner for up to 900 seconds by default; use
`--timeout-seconds` to set 1–3600 seconds explicitly. This includes the admission check when
a large Dataset is loaded for the first time; it is not a per-candidate EDA timeout.
The client has its own RPC deadline; for cold-start acceptance testing, also give the
client a long enough wait. A timeout at any layer means the result is unknown: query the
original request identity instead of recording a zero score or creating another candidate.

The deployment needs no forwarding process on the operator's workstation; the workstation is
only used for deployment and management. Using a local Agent to stand in for the trained
model, with manual forwarding, is an acceptance-testing method, not a dependency of a
training deployment.

- Training side: the model, optimizer, trusted adapter and a dedicated SSH identity; no EDA
  installation or private oracle is needed.
- EDA side: code, data package, Registry, Configuration, EDA tools,
  Workspace/Record/Feedback.
- The model only receives the public problem, the selected Feedback and the `bash(command)`
  tool. Request IDs, handles, SSH argv and `finish_round` are managed by the adapter; they are
  not tool parameters the model can change.
- Bash runs in that round's editing container on the EDA side, not in the SSH login shell or
  on the host. Self-tests may use the tools in the image; this does not grant access to hidden
  oracles or to the host Docker socket.

For the interface and its identity/recovery semantics, see [Public API](reference/public-api.md#single-user-remote-direct-submissions).

## 2. Inspect each machine before changing networking

Record the OS, disk mounts and free space, CPU/RAM/GPU, Docker, Python and code version for
each machine:

```bash
git rev-parse HEAD
git status --short
uname -a
lsblk -f
findmnt -T /data
df -hT
free -h
python3 --version
docker version
nvidia-smi
ip -brief address
ip rule
sudo iptables -S INPUT
```

A missing `/data`, Docker, GPU or VPN should be recorded as not configured, not as a Gym
error. A directory named `/data` is not necessarily a separate or persistent data disk;
confirm persistent storage before downloading models. Record versions/deployment digests
separately for the training and EDA servers; avoid mixing clients, services and data
definitions from different checkouts.

Before any network change, have a verified fallback management path or console. Record the
original configuration and set up a short automatic rollback; cancel the rollback only after
confirming that you can log in again through both the original management path and the new
link. Do not judge safety by the fact that an existing SSH session has not dropped yet, and do
not resolve conflicts by flushing the firewall or shutting down an existing VPN.

## 3. Private network path

The two hosts need a private network path for SSH, for example a VPN or tailnet. Follow your
network provider's documentation, and check that it coexists with any VPN that already
carries management SSH. Only training host → EDA host on the OpenSSH port is required; do not
open other ports. Keep network credentials in the operator's secret store, never in code,
command-line arguments, shell history, logs or training containers.

If the VPN client runs in userspace and exposes a loopback SOCKS5 proxy, pass its port to
`ssh_access.py client --socks-port` (section 4); do not set a global `ALL_PROXY`. Check
reachability in layers, not just "node online": the private network is up, the EDA SSH port
is reachable from the training host (through the proxy if used), and a real Gym request works
with the dedicated identity, forced command, socket and service.

## 4. Prepare the EDA service and a dedicated access identity

Example paths use `/srv/silicongym` throughout; in practice, choose a directory on a data disk
you have permissions for. All paths and addresses below are illustrative and cannot be used
directly as a real deployment configuration.

On the EDA side, install this checkout in editable mode (which brings the core
dependencies) and prepare a separate, private deployment directory and data package. The
client only needs the standard library and this project's client source; it does not need a
local Registry on the training side:

```bash
python3 -m venv /srv/silicongym/venv
/srv/silicongym/venv/bin/python -m pip install -e .
```

The data package must contain the Dataset, the Instances/Qualifications it references,
shared files and a usable tool deployment. `eda-config.yaml` selects tools on the EDA side;
EDA tools are not installed on the training server. If one deployment serves several
experiment configurations, give each a fixed Dataset alias/configuration so that a request
cannot accidentally use another.

Configure the bridge with a private `/srv/silicongym/profile.json`, for example:

```json
{
  "schema_version": 1,
  "socket": "relay/bridge.sock",
  "workspaces_root": "workspaces",
  "datasets": {
    "training": {"path": "dataset.yaml", "eda_config": "eda-config.yaml"}
  },
  "jobs": 2,
  "agent_jobs": 1,
  "max_pending": 4,
  "max_sessions": 16,
  "upload_bytes": 8388608,
  "gym": {"deployment_path": "environment-deployments.yaml", "eda_timeout_seconds": 180}
}
```

This is a small acceptance-testing configuration, **not a training capacity guarantee**.
`max_sessions` is a cumulative admission cap over all `open` records stored for this
profile, not a count of concurrently live sessions; `upload_bytes` is not a per-RPC frame
limit either. Before training, size these for the actual number of groups, candidates, sizes
and resource budget. The profile and the socket's parent directory are owned by the service
user, with directory mode `700` and profile mode `600`; use a short socket path to stay
within the Unix socket path length limit.

### Stage and postprocessing budgets

- The optional `stage_jobs` defaults to `jobs` and separately bounds the number of in-flight
  owners in the `start + running` stages and in the `post + finish` stages. The two are
  independent caps that cannot borrow from each other, and they are not container counts.
- CPU preparation, start/recovery and finishing each use their own bounded thread pool; the
  optional `prepare_jobs`, `start_jobs` and `finish_jobs` pin these sizes explicitly. With
  `jobs=8` and the other values at their defaults there are `4+4+4` management threads;
  `stage_jobs` does not change thread counts.
- The durable subtasks of the Collector, Evaluator and Scope aggregator, and the host-only
  stages for validation, redaction, publication and retention cleanup, share this relay's
  postprocessing budget, whose slot count is `finish_jobs`. Native Runners use the separate
  `tool_limits`; a parent host stage does not hold a postprocessing slot while it waits for
  its subtasks.
- Postprocessing reuses the original Worker/Scope owner in place; it adds no Worker/finalizer
  process or template.
- The budget is frozen with the private call/owner/dispatch and cannot be changed on
  reconnect; local calls that have not configured this private budget get no global
  postprocessing limit. Inline wait/work timings are appended to the private
  `host-phase-events.jsonl` of that Execution/Scope; they are not a candidate simulation
  timeout, nor a source of truth for recovery.
- The number of physical containers does not change; a new management budget requires a new
  profile/run directory.

### Storage budget

If `gym.storage_limits` is set, it limits the cumulative history of the whole
`workspaces_root`, including all candidates, records, logs and private request metadata, not a
single candidate. Even when the logical data is small and the disk has plenty of free space, a
few normal Records can exhaust an `entries` budget that is too small.
`entries` counts files, directories and links together; it cannot be estimated from the number
of candidate source files.

When choosing budgets, use "maximum number of candidates × measured entries/bytes per
candidate + preflight and retained history + headroom", while keeping `min_free_bytes`. For
example, a short run could explicitly use:

```json
"storage_limits": {
  "workspace_bytes": 53687091200,
  "entries": 10000000,
  "min_free_bytes": 107374182400
}
```

This is an example budget of 50 GiB / 10 million entries, not a core default or a capacity
guarantee, and it does not change per-candidate/Execution resource limits. The cumulative
budget is a soft admission guard: it does not delete history automatically and is not a
filesystem quota. When it triggers, keep the failure and check actual usage and policy; an
admission failure must not masquerade as a zero score for a model run that has completed.
Changing the profile changes the identity bound to existing remote sessions: a new budget
uses a new profile, socket and deployment directory, and old receipts are not rewritten in
place. A successfully saved configuration does not mean the service has reloaded it.

### Agent mode

Agent mode also needs, in the same profile, `agent_policy.commands=true`, whole-round and
per-command budgets, and `agent_sandbox={"provider":"docker","image":"<verified actual image reference>"}`.
The image must already contain the required self-test tools; production deployments pin the
image digest. A connectivity check without a GPU does not need the training environment
installed. Configure CPU, memory, PID and disk budgets with the fields in the
[public API](reference/public-api.md); do not create a resource schema specific to
these deployment tools.

### Restricted SSH access

Generate a dedicated Ed25519 key on the training server; do not copy a personal login private
key or enable SSH agent forwarding. Send the public key to the EDA-side administrator. On the
EDA server, generate the authorization entry with the Python that actually runs the service:

```bash
# All variables are provided by the operator; the UTC expiry format is YYYYMMDDHHMMSSZ.
/srv/silicongym/venv/bin/python scripts/deployment/ssh_access.py authorized-key \
  --public-key /srv/silicongym/trainer.pub \
  --source "$TRAINER_TAILNET_IP" --expires "$SSH_KEY_EXPIRES_UTC" \
  --profile /srv/silicongym/profile.json \
  --output /srv/silicongym/authorized-entry.txt
```

The script only outputs an entry for review. The operator first backs up the existing
`authorized_keys` and, after review, appends only this entry; existing authorizations must
not be overwritten. The restrictions include the exact source IP, an expiry time, no
PTY/forwarding, and a fixed `bridge.py call --profile ...`. These restrictions do not give the
model a host shell, but the dedicated key still represents a trusted Gym caller and must not be
handed to the model. [OpenSSH authorized_keys format](https://man.openbsd.org/sshd.8#AUTHORIZED_KEYS_FILE_FORMAT)

Obtain the EDA server's SSH host key over an existing trusted channel, verify it, and prepare
a dedicated `known_hosts` on the training side. Merely capturing a key with `ssh-keyscan` does
not verify the server's identity. Then generate the access configuration on the training side:

```bash
python3 scripts/deployment/ssh_access.py client \
  --host "$EDA_TAILNET_IP" --user "$EDA_USER" \
  --identity /srv/gym-client/identity --known-hosts /srv/gym-client/known_hosts \
  --socks-port 1055 --output /srv/gym-client/access
```

The private key must be mode `600`, and the output directory must be a new directory. The
command produces `ssh_config` and `command.json`, both mode `600`. `--socks-port` routes SSH
through a loopback SOCKS5 proxy; omit it when the EDA host is reachable directly. The command
is fixed as `ssh -F ... -T gym-eda`; the forced command on the EDA server determines the
remote entry point, and no model-generated remote shell command is passed. SOCKS mode
requires `/usr/bin/nc` on the training side (an OpenBSD netcat that supports `-X 5 -x`).
[ProxyCommand reference](https://man.openbsd.org/ssh_config.5#ProxyCommand)

### Connection reuse and concurrency

For frequent Agent calls, add `--control-persist-seconds 300` to the `client` command to use
OpenSSH's native connection multiplexing. It is off by default; when on, the first call
establishes the connection, later RPCs reuse it, and it closes after 300 idle seconds.
The short-lived SSH client and the remote `bridge.py call` still run once per call; the Gym
protocol and the editing containers are unchanged.
The control socket is `cm` in the new private output directory and is used only by this one
host/identity/profile configuration; it must not be shared across deployments or identities.
It needs a short path (the socket path is at most 80 bytes, leaving room for OpenSSH's
temporary files), directory mode `700`, and must not be mounted into the Agent. Keep all
original SSH restrictions; do not disable host-key checking to gain speed.
[OpenSSH connection multiplexing](https://man.openbsd.org/ssh_config.5#ControlMaster)

```bash
# Sends no Gym request: check/close this deployment's dedicated master. Returns nonzero if there is no master.
ssh -F /srv/gym-client/access/ssh_config -O check gym-eda
# Run after all calls of this deployment have finished; does not affect other deployments' dedicated connections:
ssh -F /srv/gym-client/access/ssh_config -O exit gym-eda
```

A normal Bash call already returns the tool result, so there is no need to query
`edit_status` after every command; `rpc.py` does not add that query automatically. Keep status
queries for diagnosis/recovery. After a disconnect, query by the original identity; do not
automatically replay edits whose results are unknown just to save time. Verify first-call
and subsequent-call latency and the limit on concurrent sessions separately; do not equate a
faster single call with higher training throughput.

Concurrency limits must cover **all client processes that share the same master**. A
semaphore inside one client cannot constrain another process; several processes that each
allow 8 RPCs do not mean the shared connection carries at most 8 session channels. If
incomplete reply frames appear under concurrency, stagger the calls and retrieve the results
by the original identity; channel exhaustion is only a possible explanation, and an unknown
transport fault must not be recorded as an EDA zero score.
When deploying, check the actual SSH server limits and first test a full candidate group and
several consecutive groups. Independent deployments use their own connection configurations;
do not raise server-wide limits to mask client concurrency problems.

## 5. Start, check and stop the service

Run these on the EDA server, always with the Python that has the core dependencies installed:

```bash
/srv/silicongym/venv/bin/python scripts/deployment/relay_service.py start \
  --profile /srv/silicongym/profile.json \
  --job /srv/silicongym/service-001 --seconds 7200
/srv/silicongym/venv/bin/python scripts/deployment/relay_service.py status \
  --job /srv/silicongym/service-001
# Stop only after the work is done and no pending tasks remain:
/srv/silicongym/venv/bin/python scripts/deployment/relay_service.py stop \
  --job /srv/silicongym/service-001
```

Use a new job directory for every start; a restart can use `service-002` while keeping the
same profile/workspaces. Do not change the profile identity or delete old workspaces in order
to restart. The tool reuses the durable supervisor and saves the request, started/heartbeat,
receipt, and separate `stdout.log` and `stderr.log`. There is no additional scheduling
database.

- The readiness check actually connects to the Unix socket and verifies that the listening
  process is this run's supervised child; a `.sock` file alone does not count as success. A
  socket inode may remain after stopping; the bridge checks for and reclaims this user's stale
  sockets on restart, and does not delete sockets of other active services.
- Keep the virtual environment's Python entry path; do not resolve it to the system
  interpreter and lose the dependencies.
- Use the same service user and host PID view to start, stop and query; do not query from a
  restricted sandbox that cannot see host processes and then treat a process identity you
  cannot confirm as the real service having exited.
- stdout/stderr must be two files: the supervisor creates them exclusively, and they cannot be
  given the same file name.
- `--seconds` is the service lifetime; the per-RPC wait, the whole Agent round, a single Agent
  command and the EDA timeout are separate budgets. A short service lifetime truncates long
  runs and should not be used in place of candidate resource limits.
- `stop` is not "gracefully finish all requests", nor does it stop all remote tools. Query and
  settle tasks first, then stop the service; interrupted unfinished requests follow the
  resume/manual-inspection rules.
- This is a persistent process-level run, not a service started at boot. After a machine
  reboot the operator must start it again and verify it; there is no claim that every running
  Agent editing session survives a restart without loss.

## 6. Request transcripts and Agent rounds

Example private `open.json` on the training side:

```json
{
  "method": "open",
  "arguments": {
    "open_id": "smoke-001", "dataset": "training", "split": "train",
    "batch_size": 1, "seed": 42, "max_rounds": 1, "candidates_per_round": 1
  }
}
```

```bash
python3 scripts/deployment/rpc.py \
  --command /srv/gym-client/access/command.json \
  --request /srv/gym-client/open.json --result /srv/gym-client/open-result.json
```

Use a new result file for every call. Before sending, the script creates the result file
exclusively and saves the original request, its SHA-256, start/end times and the result/error.
Reusing a result path is rejected before sending, to avoid accidental replay.
These files contain problems/model output; keep them in a private deployment directory and
never commit them to this repository.

The Agent adapter follows the public API call order; there is no separate training entry
point:

```python
import json
from pathlib import Path
from veriloggym.remote import RemoteGymClient

client = RemoteGymClient(json.loads(Path("/srv/gym-client/access/command.json").read_text()))
opened = client.open(open_id="agent-001", dataset="training", split="train", max_rounds=1)
edit = client.begin_edit(opened["request_id"], submission_id="candidate-001",
    item_index=0, round_index=0, generation_index=1, group_id="round-one")
# opened['items'] provides the public problems; edit is the handle for this round.
# Drive your own model SDK according to the public API.
# The adapter gives each model Bash call a stable action_id:
# client.bash(edit, action_id="action-001", command=model_command)
# Only after the SDK reports its native final/termination event does the adapter call:
# submitted = client.finish_round(edit, finish_id="final-001", response=model_response)
# result = client.wait(submitted, timeout_seconds=600)
```

The return structures of `begin_edit`/`finish_round`, the abnormal termination reasons and a
complete example are defined in the [Agent public API](reference/public-api.md); do
not treat a JSON wrapper script as a model SDK.
Within one round the model can self-test repeatedly in the same editing container; the edits
belong to the same mutable Record, and self-tests are not formal Executions. After the
native final event arrives, the adapter signals the end; the Runtime releases the editing
container, force-seals and validates, and only then starts formal EDA and produces Feedback.
Do not infer that the model has finished by searching its answer for a `FINAL` string, and do
not let passing self-tests replace formal evaluation.

For non-Agent training, use `submit` to upload a complete candidate snapshot, then
`wait/status`. The required fields and complete-snapshot rules are defined by the client and
Runtime; the deployment tools add no other candidate format.

## 7. Disconnects, recovery and acceptance checklist

A disconnect or wait timeout means **the result is unknown**, not that the candidate scored
zero. Save the request, submission, action and finish IDs and the handles. After reconnecting,
first query `status`/`action_result`/`edit_status` for the original identity; do not
automatically generate new IDs and resubmit. When a request must be repeated, use the same
identity and the same content.
After a service restart, unfinished submissions are explicitly `resume`d according to their
status; read-only queries must not trigger new EDA.
Formal terminal-failure zeros are handled by the Task's consumption policy and must not be
confused with communication unknowns.

For every new machine/configuration, verify at least:

- A reference positive case and compile/functional-failure negative cases all return results
  bound to the correct request/record.
- The timeout test case really does not terminate under the **current tool**; do not infer
  this from another EDA tool's behavior.
- If Agent mode is used: several real self-tests in one round, all in the same Record/editing
  container; no formal Execution before final, and exactly the one expected formal evaluation
  after final.
- After a service restart, completed results, the trajectory and public attachments can be
  queried; repeating an identical submission does not rerun it.
  Save hashes of the original results/logs to check that they have not been replaced.
  Recovery of unfinished requests needs separate fault-injection testing.
- The actual disk/memory/PID limits, the original SSH entry and the new link all work; for
  long training runs, additionally test sustained multi-group load and backpressure.

The same timeout negative case can behave differently on different simulators (one times out,
another completes normally); accept each tool separately, and do not record this as "all tools
passed timeout acceptance". Passing Agent self-tests does not imply a formal evaluation score;
when the formal comparison fails, keep the original candidate and do not fix it on the model's
behalf. GPU-less API acceptance cannot replace training acceptance: not having observed an
OOM **does not mean there is enough GPU memory to complete training**. Model generation, score
return, a parameter update with a nonzero learning rate, second-round generation and
checkpoint save/restore must each be verified.

Check dependencies separately for the training-side host adapter and the training image: a
working Python venv does not mean the image's libraries are compatible, and an image with
Torch/vLLM does not mean the host has the data-reading dependencies. Different Docker storage
backends may present different manifest/config identities; keep using the pinned
manifest→config verification, and do not change tags or skip digest checks. The base model,
code bundle, data, images and the actually resolved recipe all need to be pinned.

## 8. Wrap-up and boundaries

Save the Feedback, trajectories, service receipts, necessary logs, and deployment/code/image
identities; stop the service after confirming that no unsettled tasks remain. When revoking or
expiring the dedicated SSH authorization and network access, handle only your own entries and
do not affect shared servers.

`scripts/deployment/` contains only generic source code; this handbook lives in `docs/`.
Generated configurations/requests/receipts, Datasets, reference answers, real addresses, keys
and server logs belong in a private deployment directory. Maintainers can check the release
boundary with `python3 scripts/prepare_public_release.py` (see the
[release guide](maintainers/release.md)); the check does not commit or push anything.

This handbook does not cover resource reclamation or stress testing for long-lived sessions,
cross-process concurrency testing for shared SSH connections, or full GPU updates with
checkpoint restore. A working split-host API with first generations and scores does not mean
these have been verified; test them separately.
