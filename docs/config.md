# Hub execution

Real spawn/work commands now use [durable hub operations](hub-spawn-operations.md). Configure the hub operator credential in the fleet hosts config and provision node spawn/work-root policy. There is no launcher subprocess or SSH launcher fallback. The imported planning and dry-run policy details below still apply.

# Spawn configuration

Panewire reads `~/.config/fleet/hosts.toml`. `FLEET_HOSTS_CONFIG` overrides the file;
otherwise `XDG_CONFIG_HOME/fleet/hosts.toml` is used when XDG_CONFIG_HOME is set.
For one release a config found only at the retired `~/.config/wrk/hosts.toml`
path (or through `WRK_HOSTS_CONFIG`) still loads with a one-line warning naming
the new location. The same applies to retired environment names: `WRK_LANE_STRICT`,
`WRK_COMPLETION_TIMEOUT_S`, `WRK_MOCK_MCP_CONFIG` and `SCOPEFUEL_E6_ARM` fall back
to their `PANEWIRE_*` replacements with a warning; a set `SCOPEFUEL_BIN` is ignored
with a warning. The workspace trust lock stays `.wrk.lock` until old spawner
binaries are drained from every host. An own `.wrk.lock` left group-writable (for
example by umask 002) is narrowed to 0600 through the open fd with a warning; any
other insecure lock is refused naming its path, owner, mode and the failed rule.
A missing file means a local host with standard harnesses. Malformed TOML,
duplicate keys, root assignments, BOMs, invalid safety booleans and contradictory
hub quota settings refuse with exit 70. Existing tables keep their key names.
Credentials belong in the referenced private credential files, never this repo.

```toml
[local]
machine_id = "host-a"
spawn = true
max_load_ratio = 1.5
max_active = 4
shell_ready_timeout_ms = 120000
brief_submit_timeout_ms = 120000
brief_submit_retry_ms = 15000
cmd_dsflash41 = false
clinepass = false
omp_commandcode = false

[hub]
hub_url = "https://hub.example.invalid"
hub_token_env = "~/.config/example/operator.env"
operator_token_env = "~/.config/example/operator.env"
lanes_token_env = "~/.config/example/lanes.env"
hub_cf_env = "~/.config/example/access.env"
machine_id = "host-a"
session_machine_ids = { default = "host-a", workers = "host-a-workers" }

[hosts.host-b]
ssh = "host-b"
via = "ssh"
herdr_session = "workers"
workspace = "workers"
tags = ["linux", "gpu", "unity"]
presence_id = "host-b"
cwd_map = { "/work/project" = "/srv/work/project" }

[placement]
load_threshold = 1.0
wake_after_s = 600

[quota]
url = "https://hk.example.invalid"
presence_ttl_s = 86400
fresh_ttl_s = 300
accounts = { pool-a = "0123456789abcdef" }
pool_max_concurrent = { "openai-api" = 2 }

[artifacts]
drive_folder = "~/Drive"
fpbulk = "~/.local/bin/fpbulk"
exclude = [".env*", "*.pem", "*.key", "*secret*", "*credential*", ".git/**"]
drivefs_log_dir = "~/Library/Application Support/Google/DriveFS/Logs"
scratch_dir = "~/.local/share/fleet-upload/scratch"
local_delete_at = "drive_confirmed"
```

## `[local]`

| Key | Default | Meaning |
| --- | --- | --- |
| `machine_id` | hub identity, then `local` | This execution host's identity in receipts and policy selectors. |
| `spawn` | `true` | Literal boolean; `false` refuses local admission with 80, including explicit local requests. |
| `max_load_ratio` | unset | Nonnegative load5 / CPU threshold for fallback spillover when hub placement is unavailable. |
| `max_active` | unset | Nonnegative active-agent threshold for fallback spillover. |
| `workspace` | unset | Herdr workspace for local spawns, named by label (`workers`), not by id. Herdr deletes a workspace when its last pane closes; spawn recreates a missing label with `herdr workspace create --label` before creating the tab. A configured id is used only while it still exists. |
| `heavy_load_wait` | legacy | Accepted and ignored; the `heavy` command was removed. |
| `shell_ready_timeout_ms` | `120000` | Startup readiness window, integer 30000–300000. Spawn passes `DISABLE_AUTO_UPDATE=true` on tab create, so oh-my-zsh's update question does not hold a pane. A y/n question that still holds the shell fails the launch before any brief is sent, as `SHELL_START_FAULT` (refusal code `shell_start_fault`), naming the pane's last screen lines; panewire never types into or answers that question. |
| `brief_submit_timeout_ms` | `120000` | How long a spawn waits for the brief to start a turn before it refuses with 76, integer 30000–600000. Raise it on a host that runs under sustained load. |
| `brief_submit_retry_ms` | `15000` | How often the submit key repeats during that wait, at least 1000 and below the timeout. It goes only to an idle pane; Claude and Codex panes must also still show the brief in the composer. The brief is never pasted twice. A landing proof is re-checked once after a 3 s settle inside the same window: a brief still in the composer there gets one Return (also while the agent reports working, once per spawn; a blocked pane gets none, because Return would answer its dialog), and the spawn never reports `landed=yes` over a composer that still holds it. Such a spawn prints `brief=late_composer` and records `brief_late_composer`/`brief_late_return` in its `job.spawned` receipt. |
| `cmd_dsflash41` | `false` | Explicit override for the `cmd` harness capability that cmd policy rows require; with no boolean here, the executing node's readiness decides (see [Capability flags](#capability-flags)). Readiness reports only that the harness is installed and logged in; it cannot see that a cmd account has no persisted MCP servers, so set this `true` where you attest that condition. |
| `clinepass` | `false` | Operator-configured capability required by the `cc-*` seats, which route the Claude Code harness through the host's local ClinePass proxy (`CLINEPASS_GATE_URL`, key read at spawn time from `CLINEPASS_GATE_KEY_FILE`; defaults are a loopback URL and `~/.config/cliproxyapi-key.txt`). Unlike a harness flag, the node cannot measure the proxy, so this boolean is the whole answer (see [Capability flags](#capability-flags)). |
| `omp_commandcode` | `false` | Explicit override for the `omp` harness capability required by `omp-dsflash41`, `omp-musespark13`, `omp-musespark13c`, `omp-inkling2s`, `omp-museember`, `omp-argon4`, `omp-mimo26pro`, `omp-cc-opus55`, `omp-cc-sonnet55`, and `omp-cc-sol61`: the host's omp has the Command Code provider configured (`omp models` lists the selected model). With no boolean here, the executing node's readiness decides (see [Capability flags](#capability-flags)). Unrated rows admit only with `PANEWIRE_E6_ARM`; Command Code rules are in [quota](quota.md#command-code-seats). |
| `report_user_idle` | `false` | Literal boolean, read on each heartbeat. `true` makes a macOS node report whole seconds since the last keyboard or pointer input, as `host_activity.user_idle_s`, to a hub that accepts `host_activity`. Linux never sends it. The node reads no app names, window titles, input content or process lists. See [placement telemetry](placement.md#telemetry). |
| `go_trimpath` | `true` | Literal boolean. Every spawned pane gets `-trimpath` in `GOFLAGS` (appended to the spawner's own value, never replacing it), so builds in different worktrees of one commit hit each other's Go build-cache entries. Set `false` on a host whose tests need absolute source paths. See [Go build cache across worktrees](#go-build-cache-across-worktrees). |
| `tags` | unset | Capability tags offered by this host for job placement (`spawn --tags`). Lowercase tag names. `caps` is an alias; both lists merge. |
| `capability_probes` | unset | A table of capability name to shell command, written `[local.capability_probes]` with `unity = "<command>"`. The command proves the capability still works on this node: the node runs each under `/bin/sh -c` at start and every 30 minutes, with a 60 s timeout. Exit status `0` means usable; any other status, or a timeout, means not. The output is never sent off the node. Placement counts a capability whose latest report failed, and is at most 2 hours old, as missing for this host. Read under `[local]` only: a `[hosts.NAME]` table refuses it. See [capability probes](placement.md#capability-probes). |
| `roles`, `grades` | unset | Light-host limits, as for [`[hosts.NAME]`](#hostsname): the spawn roles and task grades this machine accepts. |
| `presence_id` | `machine_id` | Identity this host uses in pacelever host-presence records. |
| `brief_policy` | embedded policy | Path to the versioned brief-policy JSON; leading `~/` expands. |
| `brief_preamble` | selected policy block | Explicit named preamble block for this host. |
| `pool_policy` | embedded pool-order policy | Path to the versioned pool-order JSON used by automatic model selection. A file that differs from the built-in order is reported in `selection.pool_policy` and warned once. A placement the hub makes uses the `[local].pool_policy` of the hub's own config; it is the one `[local]` key a hub placement keeps. See [the hub's pool order](#the-hubs-pool-order). |
| `fleet_usage_alert_gb` | legacy/read-only | Retained config key; standalone disk alerts are not emitted in v0.1. |

### Go build cache across worktrees

Each fleet session works in its own worktree directory, and the go command puts a
package's directory into its action id unless `-trimpath` is set. Two worktrees
of one commit therefore shared no cache entry for the repository's own packages:
measured on one commit checked out at two paths, the second worktree reused 274
of 296 actions (everything outside the module) and recompiled all of its Go
packages; with `-trimpath` it reused 295 of 296, the remaining miss being the
test-binary link. The differing hash input is `modroot <dir>` / `package go
index v2 <dir>/<pkg>` for the main module.

Spawn passes `GOFLAGS=<the spawner's flags> -trimpath` to the pane when
`[local].go_trimpath` is on (the default), so the flag reaches every `go build`,
`go test` and `go vet` run inside it. It changes no build result, only the
recorded source paths (and, for test failures and panics, they name the package
rather than the worktree). On a host whose tests resolve `runtime.Caller` paths
against absolute source paths, set `go_trimpath = false`. The go command trims
cache entries unused for five days itself (`GOCACHE/trim.txt`); this key sets
no bound of its own.

### agy SSH variables

A herdr server started from an SSH session carries `SSH_CONNECTION`, and every
pane inherits it. agy 1.5.5 keeps its login in a file token store when
`SSH_CONNECTION` is set and in the OS keyring otherwise. A pane that inherits the
variable finds no file token and opens on agy's login screen instead of its
prompt, although the keyring login is valid.

For an agy pane, spawn removes `SSH_CONNECTION`, `SSH_CLIENT` and `SSH_TTY` from
the pane's shell before it starts the agent. The removal and the readiness echo
are one submitted line, so the echoed token appears only if the removal ran; a
line that a startup file swallows prints nothing, and the spawn does not start
agy. The line depends on the pane's shell, read from herdr's process info:

- `sh`, `bash`, `dash`, `zsh`, `ksh`, `mksh`: `unset` the three variables, check
  with `${NAME+x}` that none is set, then echo the token.
- `fish`: `set -e` each variable, check each with `set -q`, then echo the token.
- any other shell (`nu`, `pwsh`, `csh`, `tcsh`, `elvish`, `xonsh`, `cmd`) is
  refused for agy before agy starts, with a message that names the shell.

The removal cannot go through `herdr tab create --env`, which only sets
variables, or through an argv prefix, because `herdr agent start` runs agy's own
executable and passes the argv after `--` to it as arguments. The agent inherits
the shell's environment.

Only agy is scoped in, and there is no configuration key. Claude reads the same
variables to detect an SSH session (browser open, multiplexer and login choices),
so its panes keep them. codex, omp and devin do not reference them. Code:
`internal/fleet/agy_ssh_env.go`.

### Capability flags

A seat policy row may require a host capability (`capability` in the policy).
Two kinds exist, and only one is measured by the node:

| Kind | Flags | Where the value comes from |
| --- | --- | --- |
| Harness | `cmd_dsflash41` (the `cmd` harness), `omp_commandcode` (the `omp` harness) | The executing node's readiness report: the flag is true when that node reports the harness installed and its login present (`harnesses.<kind>` in the heartbeat, [placement](placement.md#what-a-node-reports)). Placement, selection and admission read that report where the placing process can reach the hub's fleet state (`[hub] state` not `off` and `hub_url` configured), so no `[hosts.NAME]` copy is needed there. A placing process without fleet state sees no report and the flag comes only from the explicit boolean, as before. |
| Operator-configured | `clinepass`, and any flag a custom seat policy row names | The boolean itself. The node cannot measure a local proxy or a licence. |

In both kinds a boolean under `[local]` (the node itself) or `[hosts.NAME]`
(another host, as the placing host reads it) is an explicit override: `true`
forces the flag on and `false` forces it off, whatever the node reports. Only
a missing key leaves a harness flag to readiness.

An unknown answer keeps today's value, so missing data never grants or filters
a capability: a node with no readiness report yet (an older node, or a report
the hub dropped as stale), one that does not report the flag's harness, or one
that does not measure the harness's login keeps the config answer, and a flag
with no config value is off.

`cmd_dsflash41` reads the `cmd` harness. A cmd seat spends the Command Code
pool, and the node reports that pool's login as `harnesses.cmd.login` (measured
through omp; `unknown` on a node that does not measure that pool).
`omp_commandcode` reads the `omp` harness; omp spans several providers, so a
node that measures no single pool for it reports the login `unknown`, and the
config value decides.

Readiness answers only that the harness is installed and logged in. A cmd
account must also have no persisted MCP servers, which no readiness field
measures: an explicit `true` is the operator's attestation of that condition,
and a node that relies on readiness alone has it unchecked. `true` therefore
means "the harness is usable and its provisioning is mine to vouch for"; write
`false` on a node whose cmd account must not take cmd seats.

Additional boolean capabilities can be named by custom seat policy rows. A
missing or nonboolean capability fails closed. `standard` in seat policy means
no additional host capability beyond local admission and proven harness startup.

The embedded OMP profiles use the `omp` binary with standard host admission:

| Profile | Harness | Model selector | Pool class | Pool |
| --- | --- | --- | --- | --- |
| `omp-opus` | `omp` | `anthropic/claude-opus-5-5` | `credit` | `anthropic-api` |
| `omp-sonnet` | `omp` | `anthropic/claude-sonnet-5-5` | `credit` | `anthropic-api` |
| `omp-sol` | `omp` | `openai/gpt-6.1-sol` | `credit` | `openai-api` |
| `omp-terra61` | `omp` | `openai/gpt-6.1-terra` | `credit` | `openai-api` |
| `omp-haiku` | `omp` | `anthropic/claude-haiku-5-5` | `credit` | `anthropic-api` |
| `omp-luna` | `omp` | `openai/gpt-6-luna` | `credit` | `openai-api` |

OMP launches with `--model <provider/model>:<effort>`. Startup and brief delivery require a visible footer that
matches the model, effort, and working directory. The catalog seed at
[`catalog/omp-credit-seed.json`](catalog/omp-credit-seed.json) mirrors native
grades and gates for each effort. The `omp-haiku` and `omp-luna` rungs are
`unrated`: a graded `-m auto` spawn never picks them, and only a pinned spawn
with `--containment` reaches them until routing-policy measures them. The desk
publishes the seed after merge.

## `[hub]`

| Key | Meaning |
| --- | --- |
| `hub_url` | Panewire hub URL. |
| `hub_token_env` | Operator credential-file path for placement/quota. Configuring it opts into the hub quota gate and requires hub_url. |
| `operator_token_env` | Operator credential file for control operations and the lane-list fallback. |
| `lanes_token_env` | Dedicated machine-bound lane credential; preferred for lane registration/removal. |
| `hub_cf_env` | Optional access-service credential file passed to panewire. |
| `machine_id` | Host identity fallback. |
| `session_machine_ids` | Herdr session → machine identity table used for lane placement. |
| `session_lanes_token_envs` | Herdr session → lane credential-file path. Overrides `lanes_token_env` for that session; pair it with `session_machine_ids` when sessions use separate node identities. |
| `quota_gate` | Only `"local"` is accepted: explicit local-only quota mode. It contradicts hub_token_env; remove one of those keys. |
| `state` | `"on"` (default) reads the hub's fleet state for placement and the quota gate; `"off"` skips it and measures directly as before (the rollback switch). Cooling cannot be checked when hub state is off or unavailable; the selection record reports the condition in `degraded`. See [Fleet state](#fleet-state). |
| `state_publisher_ttl_s` | Seconds a publisher heartbeat stays alive. Default 90. |

A leading `~` in a credential-file path above is expanded before the CLI opens
the file.

Every credential file named here must be a regular mode-0600 file (not a
symlink); anything else is refused, mode 0400 included. A value may be bare or
in double quotes; single quotes are kept as part of the value.

Worker lane credentials use lanes_token_env, then hub_token_env. Lane listing
and lanes of legacy builder jobs use lanes_token_env, then operator_token_env, then hub_token_env.
Panewire owns authentication and relay transport; panewire never prints credentials.
All herdr calls during a spawn use one frozen `HERDR_SESSION` (default `default`).
For example, a node serving session `fleet` can use
`session_machine_ids = { fleet = "host-a", default = "host-a-default" }` and
`session_lanes_token_envs = { fleet = "/config/node.env", default = "/config/node-default.env" }`.
The registration warning includes session, machine, pane and panewire's error text;
it is emitted for workers. A credential explicitly declaring another
machine fails locally with `LANE_SESSION_MACHINE_MISMATCH` (70); configure both session
maps rather than relabeling the route. `job.spawned` and the success line also
record the herdr session, so a pane id is never the only delivery address.
If no machine identity can be read locally, panewire validates the credential
and its error is preserved in the registration warning.

## `[hosts.NAME]`

| Key | Default | Meaning |
| --- | --- | --- |
| `ssh` | `NAME` | SSH config target; BatchMode is used. |
| `via` | `ssh` | `ssh` (default; unchanged when unset) or `hub`: spawn, worktree preparation and quota refresh go through the panewire hub (see [Hub transport](#hub-transport-via--hub)). A `hub` host never falls back to ssh. |
| `herdr_session` | `worker` | Remote HERDR_SESSION; set it to the session served by the target node. |
| `workspace` | target `[local] workspace` | Workspace on this remote host, named by label (`workers`), not by id. Herdr deletes a workspace when its last pane closes; spawn recreates a missing label, but an id cannot be recreated. The caller's `-w` / `--workspace` applies only to local placement. Missing target workspace configuration refuses with `WORKSPACE_UNCONFIGURED` (70). Automatic SSH placement tries the next candidate on this early refusal; forced placement still stops. |
| `cwd_map` | explicit override | Inline table of local prefix → remote prefix; longest prefix wins. Only needed as an exception: the default remote cwd is `$HOME/work/<repo>` on the target, cloned when missing. For a job run from a linked git worktree the default is `<work root>/<worktree dir>`, where the work root is derived from entries that map a checkout directly under the local work root (else `$HOME/work`). |
| `cwd_keys` | legacy | Kept for legacy hub configurations; not used. A hub host's cwd key is the canonical repo name. |
| `hub_wait` | `240` | `via = "hub"` only: seconds (1..300) the hub waits for the node to answer a spawn. It bounds the whole node run, so it must exceed the node's `brief_submit_timeout_ms` plus launch time; a shorter budget cuts the submit window. The node keeps at least a submit window of one `brief_submit_retry_ms` period plus one 5 s wait slice (20 s by default), or `brief_submit_timeout_ms` when that is lower, and a 20 s reserve for the failure capture and pane cleanup: the launch ends where they begin. A budget the fetch, checkout and launch have already spent below that refuses with `SUBMIT_WINDOW_UNAVAILABLE` (70) before the brief is sent, or before any pane is launched. For a submitted spawn (`panewire spawn`) the node budget is not `hub_wait` but the attempt deadline (`deadline_seconds`, capped at `expires_at`): replay the command for a fresh attempt deadline, check `expires_at` and the queue time, and repair a slow checkout or launch on the executing host. Raise `hub_wait` only for a `via = "hub"` host. A first spawn that clones a large repo may need more budget. |
| `brief_doc_prefix` | `briefs/` | `via = "hub"` only: handoffkeep key prefix the brief is uploaded under; it must match the node's own `brief_doc_prefix` (ends in `/`). |
| `tags` | unset | Capability tags offered by this host (`caps` is an alias; both lists merge). A job's required `--tags` must be a subset for the host to be a placement candidate. A capability the host does not declare is unknown and fails closed for this host only: the host is excluded for jobs that need it and stays eligible for every other job. See [Host capabilities and light hosts](#host-capabilities-and-light-hosts). |
| `roles` | unset (all) | Nonempty list of spawn roles (`implementer`, `reviewer`, `consult`) this host accepts. Other roles record `role_not_accepted:<role>`. A list that still names the retired `builder` role is a config error (exit 70) that names the key to edit: delete `"builder"` from `<host>.roles`. |
| `grades` | unset (all) | Nonempty list of task grades (`C`, `B`, `A`, `A+`, `S`, `S+`, `SS`) this host accepts. Other grades record `grade_not_accepted:<grade>`; a consult has no grade and records `grade_not_accepted:none`. |
| `presence_id` | host `NAME` | Identity this host uses in pacelever host-presence records. |
| `heavy` | legacy | Accepted and ignored; the `heavy` command and its host lock were removed. |
| `wake` | off | Retired with `panewire node wake`: a wake attempt now fails with "no waker configured" and starts nothing. Still accepted. |
| `wake_hold` | `10` | Retired with `wake`; still accepted. |
| `wake_wait` | `90` | Retired with `wake`; still accepted. |
| `brief_policy`, `brief_preamble` | host policy default | Optional initiator-side preview settings for this host; deploy matching policy on the execution host. |

When the job cwd is a linked git worktree and placement picks a remote host,
panewire prepares the same worktree there before spawning: it ensures the repo
clone (from the local `origin` URL) under the host's work root, runs
`git fetch origin`, and runs `git worktree add` for the local branch, tracking
`origin/<branch>` when it exists (a PR head) and otherwise creating it from
origin's default branch. An existing remote worktree is reused when it is on
that branch; a different branch, a detached local HEAD, local commits missing
on the target or any failing step refuses the spawn with exit 81 — it never
tries another host or falls back to local. An explicit `cwd_map` entry decides
the worktree path (its clone is the canonical repo name beside it); an
unreachable host is skipped as before. `--dry-run` prepares nothing.

### Host capabilities and light hosts

Declare what each machine can run, and limit small machines to light work.
Capabilities use the `--tags` vocabulary: `macos`, `linux`, `unity`,
`blender`, `xcode`, `gpu`, `heavy-go`. A task needing a capability goes only
to hosts that declare it; the others still get the work they can do.

In `[local]` and `[hosts.NAME]`, `caps` must be a TOML array containing only
the capability strings listed above. An empty array declares no capabilities.
Booleans, numbers, strings, tables, nonstring array entries, and unknown
capability names refuse config loading with exit 70. The error names the host's
`caps` key and the invalid value.

**One declaration, read by the hub.** A `spawn` and its `--dry-run` are placed
by the hub, which reads these lists from its own config file
(`~/.config/fleet/hosts.toml`, or `FLEET_HOSTS_CONFIG` as the `panewire hub`
process sees it; `fleet.New` loads it in `internal/fleet/app.go`). `plan` and
`SubmitHostRefusal` apply it (`internal/fleet/placement.go`,
`internal/fleet/submit_preflight.go`) to `[local]` and every `[hosts.NAME]`,
whichever machine submitted the job. Declare each host once, there. A
submitting host's own copy is not read for placement, so the list is not
copied to each placing host; the node `hello` carries protocol capabilities
(`spawn_v2`, …) and its heartbeat readiness carries runtime facts, not this
list. The separate `panewire plan` diagnostic plans on the machine that runs
it and reads that machine's config.

Capabilities are a configured value only: placement looks for no licence.
Declaring `unity` or `blender` says the host has the tool installed; a lapsed
Unity entitlement is the operator's to handle, and ParkingArcade's job-time
preflight and expiry warning name it (hk 4794).

Recommended declarations by machine class:

| Machine class | `tags` | Limits |
| --- | --- | --- |
| macOS development machines | `["macos", "unity", "xcode"]` | none |
| Linux desktop | `["linux", "unity", "gpu"]` | none |
| Small cloud VM | `["linux"]` | none; no `unity` |
| One-core cloud VM | `["linux"]` | `roles = ["implementer", "reviewer"]`, `grades = ["C", "B", "A"]` (no consult, no heavy grade) |
| Raspberry Pi | `["linux"]` | `roles = ["implementer"]`, `grades = ["C", "B"]` (Python and docs work) |

```toml
[hosts.mac-b]
tags = ["macos", "unity", "xcode"]

[hosts.linux-desk]
tags = ["linux", "unity", "gpu"]

[hosts.cloud-small]
tags = ["linux"]

[hosts.cloud-tiny]
tags = ["linux"]
roles = ["implementer", "reviewer"]
grades = ["C", "B", "A"]

[hosts.pi]
tags = ["linux"]
roles = ["implementer"]
grades = ["C", "B"]
```

For the machines that have Unity 6000.6.5f1 and Blender today (checked
2026-11-15), add the `tags` line to each host's existing section in the hub
process's `hosts.toml`, keeping its `ssh`, `via`, `workspace` and other keys:

```toml
[hosts.mac-personal]
tags = ["macos", "unity", "blender", "xcode"]

[hosts.mac-work]
tags = ["macos", "unity", "blender", "xcode"]

[hosts.mac-dev]
tags = ["macos", "unity", "blender", "xcode"]

[hosts.desktop]
tags = ["linux", "unity", "blender", "gpu"]
```

`oci` has neither tool and declares no such name; the hub machine itself
declares its own in `[local] tags`. All four run the same Unity build; Blender
is 4.5.14 LTS on mac-personal and 5.2.2 LTS on the others, which the one
`blender` name covers (a 5.2-only name would need a new entry in the closed
list). Do not copy these lines to the nodes' own configs: hub placement does
not read them there.

These are recommendations, not code defaults: a host without `tags` declares
no capability. An invalid `roles` or `grades` value refuses the config with
exit 70. Automatic selection applies the limits like `tags`, also under
`--host NAME`. A pinned `-m` with a forced `--host NAME` skips placement, so
neither tags nor limits are checked there; that override needs
`--override-reason`, which is recorded.

Explicit `-m PROFILE` (except `auto`) or `--host NAME` (except `auto` or
`local`) requires `--containment hk:ID` or `--operator-request REF`.
`--exclude-host` is not gated: a standing exclusion (mergewake keeps
reviewers off its own host on every spawn) is policy, not a containment.
`--exclude-pool` is the same kind of standing exclusion for quota pools (below).
`--containment` may still be passed with it and is recorded. The containment ID must match `hk:` followed by a nonzero decimal
task ID of at most nine digits. It is recorded in `job.placement` and does
not replace the existing `--override-reason` requirement.

### Split reason (`--split-reason`, hk 9190)

`panewire spawn` and `panewire work` take `--split-reason TEXT`: why the
spawn's hk task cannot be split. The submitting host writes it before the hub
request, into the hk document `spawn-split-reason/<task id>` (kind `note`, bound
to the task). The document keeps the task's project and expected duration, a
reason each time it differs from the task's latest reason (with the job that
gave it), and one entry per spawn carrying its hub request id. A replay of the
same request adds no entry. The text is cut to 500 runes and never reaches the
hub. Without `--task` nothing is recorded.

An hk error on that write prints one stderr line,
`split-reason not recorded for task <id>: <error>`, and the spawn goes on as it
would without the flag. `--dry-run` writes nothing and prints
`split-reason: would record for task <id>`.

`panewire split-reasons [--since 168h] [--json]` is the weekly count. It reads
hk only, lists per project the spawns inside the window, and for each task
its expected duration and latest reason. A document that does not parse is
listed as `unreadable: <key>`. An hk failure fails the command with the config
exit status. So does a list that fills its 1000-document page: hk has no cursor
here, so the count would be partial.

**A day-sized worker spawn needs a reason (hk 9188, decision 594).** A spawn is
covered when all of these hold: the role is `implementer` (the default counts),
`--task` is given, the task's kind is not `research`, and the task's expected
duration is 24h or more. A covered spawn goes ahead when it gives
`--split-reason` or when the task's document already holds a reason (an entry
whose text is not blank after trimming spaces; a document with only blank
entries holds none); in the second case the spawn is added to the document and
no new reason is. With
neither (no document, or a document without a reason), `panewire spawn` and
`panewire work` exit 2 before the request is saved or sent to the hub, with
this one line:

`refused: hk task <id> expects <expected>, one day or more (decision 594): add --split-reason '<why this ticket cannot be split>' once; later spawns of this task reuse it`

The refusal code is `split_reason_required`. Any other spawn is not checked. A
job that already has a saved submission (`jobs/<job>/submission.json`) is not
refused: it is a replay of an accepted request, which must reach the hub even if
the task changed since. A command that differs from the saved one is still
refused as a duplicate.

The check never refuses on an hk it cannot read:

- the task's document cannot be read (an hk error other than not found) or is
  not a `spawn-split-reason/v1` record: a spawn without `--split-reason` goes
  ahead;
- the task itself cannot be read, or hk answers for another task id: the spawn
  goes ahead, with or without `--split-reason`, and is not recorded.

Both print one stderr line, `split-reason check skipped for task <id>: <error>`.
An hk that does not answer does not change the other task checks of a spawn.

`--dry-run` applies the same rule: it prints the refusal and exits 2, or prints
`split-reason: would record for task <id>`, with ` (stored reason)` when the
spawn would go ahead on the task's stored reason. It writes nothing.

Only the submitting host checks. The spawns the hub builds itself (ladder
steps, successor placement, quota-stop resumes and retries) are not checked.

### Hub transport (`via = "hub"`)

A host with `via = "hub"` is spawned through the panewire hub (`POST /v1/spawn`,
`spawn_v2`) instead of ssh. It needs `[hub] hub_url` and an operator credential
file (`operator_token_env`, else `hub_token_env`; `hub_cf_env` if the hub sits
behind access); the files must be private and are never echoed. For one spawn
panewire:

1. uploads the brief as an hk document `<brief_doc_prefix><job>.md`
   (`PUT /v1/documents/{key}`, kind `brief`, the job) and sends the key as
   `brief.doc`; the hub never sees the text. A brief over 64 KiB is refused
   (exit 2); a retry overwrites the same key.
2. for a job started from a linked worktree, sends a `checkout` spec that the
   node's `worktree.prepare` turns into the same worktree: `mode: branch` for
   a branch whose local HEAD is already contained in `origin/<branch>` (the
   node tracks origin's tip), otherwise `mode: detached` at the exact `sha`
   with `fetch: pull/<n>/head` when a local `origin/pull/<n>/head` ref points
   at HEAD, or `fetch: refs/heads/<branch>` of an origin branch containing it
   (a detached HEAD, or a branch whose commits sit on another origin ref).
   A writing role (any role but `reviewer` and `consult`) whose `branch` has no
   local `refs/remotes/origin/<branch>` is refused (exit 81) before anything is
   uploaded, naming the `git -C <cwd> push -u origin <branch>` command to run.
   The same roles are refused (exit 81) when HEAD is a strict ancestor of that
   ref (the worktree is behind origin), naming the
   `git -C <cwd> fetch && git -C <cwd> merge --ff-only origin/<branch>` command
   to run. HEAD equal to or ahead of the ref keeps today's behaviour. The
   submitter never fetches, so the check sees only the remote-tracking ref as of
   the last fetch.
   Only refs already known locally are read; nothing is fetched. Commits on no
   origin ref, an origin URL without an https form (`git@host:o/r` and
   `ssh://` become `https://host/o/r`), or a subdirectory start refuse with
   exit 81 before anything is uploaded. The worktree directory name is the local
   one. A job from a canonical checkout sends no `checkout` and runs in the
   node's `cwd_map[<repo name>]`.
   A submitter need not hold that checkout at all: `--checkout-origin URL
   --checkout-commit SHA --checkout-ref REF` names the spec directly and the
   submitting host reads no checkout (`-c` is then not accepted; the two are
   exclusive). `--checkout-origin` must be the repository's remote naming
   owner/repo, with no credentials. An `https://` URL is used as named;
   `ssh://`, `git://`, `git@host:owner/repo` and `host:owner/repo` are
   converted to the same userinfo-free https form the `-c` path uploads,
   because the node keeps one clone per repository and its later fetches run
   on that clone's remote. An explicit `ssh`/`git` port is refused by name (it
   cannot survive the conversion), a password or an https userinfo refuses, and
   a one-character host (a Windows drive letter) is not a remote;
   `--checkout-commit` is
   the exact 40-character commit (lowercase hex); `--checkout-ref` is
   `pull/<n>/head` or `refs/heads/<branch>`. The node prepares a detached
   worktree at that commit from that ref, exactly as for a `-c` spawn — except
   for an implementer's `refs/heads/<branch>` ref, which asks for a local
   branch (below) — and
   refuses with `checkout_refused:sha-missing` when the fetched ref does not
   contain the commit. The repository name, the worktree directory
   (`<job>-checkout`) and the `cwd_key` come from the origin, not from a local
   directory. The CLI asks the hub for `checkout_spec_v1` before submitting
   and refuses with exit 2 against a hub that does not advertise it (hk 4738).

   A spec spawn may also ask for a sparse checkout (hk 5098): repeatable
   `--checkout-exclude <pattern>` leaves paths out of the node's worktree and
   repeatable `--checkout-include <path>` keeps changed paths in it, even
   inside an excluded tree. Both are valid only with the three spec flags.
   An entry must be a plain path or pattern: one that starts with `!` or `/`,
   or contains `..`, a NUL or a newline, refuses with the entry's index in the
   sentence; a branch-mode checkout refuses any list. At most 64 excludes and
   500 includes, each at most 4096 bytes, and 128 KiB of pattern text in both
   lists together (the node reads a spawn frame at 512 KiB and would drop the
   connection on more).
   The node builds the gitignore list itself — `/*`, then `!/<exclude>`, then
   `/<include>` with a literal path's glob characters and trailing spaces
   escaped — and runs
   `git worktree add --no-checkout --detach`, `git sparse-checkout set
   --no-cone --stdin` (patterns on stdin, never a command line) and
   `git checkout --detach`; a failure after the add leaves no worktree behind.
   The CLI asks for `checkout_sparse_v1` too, so a hub that would drop the
   lists refuses the flags. A node whose hello does not advertise
   `checkout_sparse_v1` (its git is older than 2.37) gets no lists and
   prepares the full checkout, a superset that is never wrong, and the hub
   answers `checkout_mode: full` itself when that node's older build cannot
   report one. The spawn
   answer and the `job.spawned` record carry `checkout_mode` (`sparse` or
   `full`), so a reader knows the absent paths are absent on purpose.

   An implementer spec spawn whose `--checkout-ref` is `refs/heads/<branch>`
   asks for a local branch instead of a detached HEAD (hk 5118): the node
   checks out `<branch>` at `--checkout-commit`, tracks `origin/<branch>`, and
   the worktree continues that branch, so the seat's first commit pushes with a
   plain `git push`. Reviewers, consults and any `pull/<n>/head` ref keep the
   detached checkout, because a reader never continues the branch. The recipe
   for a successor on any host — no `-c`, no host pin:
   ```
   panewire spawn --checkout-origin <repo> --checkout-ref refs/heads/<branch> \
     --checkout-commit <last pushed sha> --parent-job J --host auto ...
   ```
   Two refusals end it before any pane starts, and neither forces the branch:
   - `successor_stale want=<sha> origin=<sha>` — someone pushed after the brief,
     so `origin/<branch>` is no longer `--checkout-commit`. Start the successor
     at the branch's current tip instead. The request is stale, not replayable.
   - `branch_in_use worktree=<dir>` — another worktree of the node's clone
     already holds `<branch>`, usually the parent job still running there. The
     branch is never forced or stolen; `--host auto` moves to the next host.
   A sparse list is refused with this mode (it belongs to a detached spec), and
   the CLI asks the hub for `checkout_branch_v1` first, so a hub that refuses
   the mode names the cause instead of answering `invalid_request`.
3. sends the flags the hub's allowlist carries (`-m -l --t --job --owner
   --effort --role --lane --parent --task|--parent-job --report-relative -L --urgency
   --author-family --builder-job --review-pass`). The node supplies workspace, host and the
   override reason. A flag the allowlist cannot carry (`--keep`, `--job-dup-ok`,
   `--task-hk-bypass`, `--allow-escalation`, `--operator-request`,
   `--requested-by`, `--purpose`) refuses the spawn (exit 2)
   instead of being dropped. A report is sent as `--report-relative <path>`,
   relative to the jobs root, and the node resolves it under its own jobs root,
   so the two hosts' home directories may differ. This applies to `--report`
   under the caller's jobs root and to a caller-given `--report-relative`
   alike; no absolute `--report` crosses the hub. A report outside the
   jobs root is refused (exit 2), as is an absolute or `..` `--report-relative`
   or a path with characters the hub does not accept. A hub without
   `--report-relative` answers 400 `invalid_request`; panewire then stops with a
   message naming the missing capability instead of retrying with an absolute
   path. Upgrade panewire on the hub to a version whose spawn allowlist carries the
   flag.
   `--author-family` may be sent without `--builder-job` for `--role reviewer`
   only (the author's job is not bound to the task): the reviewer then runs as
   a top-level job, still excludes that family, and neither claims nor links
   the task, so several passes on one task all spawn. `--role consult` may also
   name the author's family alone, with `--task` and no `--builder-job` or
   `--parent-job`: the hub's consult planner sends it that way (hk 4868). The
   consult binds no job. Without `-m`, its seat selection excludes that family
   and the job's consult stamp records it. A pinned `-m` seat is admitted as
   given; the hub's planner pins the seat it selected and carries that
   `consult` stamp on the spawn (`--consult-stamp`), so the record states the
   same asker family, grade and floor an auto-selected consult's does
   (hk 4875). Any other role,
   or any other shape, keeps the "go together" refusal (exit 2). A reviewer holds no task/role reservation
   (hk 4737), so any number of passes on one task spawn side by side; the hub
   still accepts `--review-pass N` (1..9, `--role reviewer` only) and records it
   on the operation ([hub-spawn-operations.md](hub-spawn-operations.md)).
4. the node's `spawn.json` must map the repo name as a `cwd_key` and set
   `work_root`; `spawn_disabled`, `cwd_unmapped`, `panewire_missing` and
   `brief_doc_unavailable` refuse that host (recorded as `hub_<reason>`) and
   `--host auto` moves to the next candidate.

**Per-node spawn concurrency (`spawn.json` `spawn_concurrency`, hk 4578).**
A node runs one hub spawn at a time. Setting `spawn_concurrency` to 2..8 is an
explicit operator opt-in: the node then admits that many checkout spawns into
distinct job dirs at once and advertises `spawn_slots_v1=N` in hello. Unset,
0, 1, or a `spawn.json` that does not load means one; the capability is then
not advertised and the hub keeps one-at-a-time dispatch. A change binds at the
node's next registration (reconnect or restart). The admission rules are in
[hub-spawn-operations.md](hub-spawn-operations.md#acceptance-and-identity).
While a spawn without a checkout waits for such a node, the hub holds back the
checkout spawns queued after it. It reads which spawns wait from two store
columns that are backfilled once, at upgrade, and repaired for the attempts in
flight at every hub start, which covers a rollback in between
([the drain](hub-spawn-operations.md#drain-for-a-spawn-without-a-checkout)).

Two steps are **not proven safe** for N>1, and they are the boundary of this
opt-in (hk 4821):

- herdr workspace create/resolve across processes and versions: a hand-run
  herdr write, or an older launcher with a different state home, does not
  share the workspace lock, so a missing workspace label can be created twice
  ([the host lock](#workspace-create-and-the-host-lock-hk-4821));
- worktree identity between admission and prepare: `work_root` is read again
  for each prepare, so a root changed between spawns moves the next one under
  the new root (the refusal is hk 6403).

At every N, a job dir that is a symlink is refused before the first git write
(`checkout_refused:job_dir_link`, rc 81, retryable; `--host auto` moves to the
next candidate). Prepare records the job directory's identity under the clone
Git operation lock before the first Git write. It rechecks the device and inode
before a reuse fast-forward and before detached reuse applies or disables sparse
checkout. Detached reuse checks again before reporting success. The admission key
stays the request's job dir and job id, so a linked dir no longer makes a
spawn exclusive: two spawns can never share one job dir through a link.

At every N, a `-L` lane (read as a flag, never from another flag's value)
that resolves outside its prepared worktree is refused before launch
(`checkout_refused:lane_outside_worktree`), since an agent keeps working
after its slot is released.

Opt in only on a host where neither can happen: one panewire version, one
state home, a fixed `work_root`, and no symlinked lanes.

대상 계정은 `quota.refresh` 노드 명령으로 갱신합니다. `claude`, `codex`,
`commandcode`, `devin`, `agy`만 native 측정 대상이며, 다른 풀은 측정하지 않습니다.
`measure_timeout_s`가 갱신 제한 시간을 정합니다.

Failures never fall back to ssh (design D4):

| Hub answer | Result |
| --- | --- |
| Hub unreachable, timed out, 5xx | Host refused, reason `hub_unavailable`. `--host auto` continues with the other candidates; with none left the usual refusal applies (80 when local spawning is off, else the job runs locally). `--host NAME` exits 81 `hub unavailable`. A quota refresh meets the same outage the same way. |
| 503 `spawn_capability_required` | Node predates `spawn_v2`: host refused, reason `hub_spawn_capability_required`. |
| 503 `node_unavailable` | Node asleep or not accepting: treated like an unreachable host, so a wakeable host is woken (and waited for through the hub connection, never ssh). |
| 401 / 403 / 400 | Host refused, reasons `hub_auth` / `hub_invalid_request` (exit 70 semantics). |
| `checkout_refused:<outcome>` (rc 81) | `dirty`, `sha-missing`, `branch-elsewhere`, `branch_in_use` or `job_dir_link` with verified cleanup (`retryable`) moves `--host auto` to the next candidate; if all candidates refuse, the operation ends as `admission_refused` with the tried hosts (exit 80 when local spawning is disabled). Without `NextHost`, a checkout refusal exits 81 naming the outcome. Pinned hosts and unverified cleanup keep the refusal as the answer. `busy` is retried once on the same host. |
| `checkout_refused:work_root_changed` (rc 81) | The configured work root changed while another checkout spawn held the previous root. The node refuses before claiming the request, adds a `Fix:` hint to wait for that checkout to finish and retry or restore `work_root`, and records a refused `node_spawn` event. `--host auto` can try the next candidate and a replay checks the root again. This refusal applies to concurrent prepares. At `spawn_concurrency=1`, the node takes the new root on its next idle admission. |
| 504 pending, `lost`, node `timeout` | Exit 75: the node may still run the job, so nothing is spawned elsewhere. |
| Node spawn rc 0 | The `OK pane=… job=…` receipt is printed with `host=NAME`. Other rc values follow the ssh rules (2, 70, 74, 75, 76, 79 and 82 stop the round; others refuse the host). |

`--dry-run` uploads and sends nothing.

`--host auto` runs the local placement policy: required `--tags` must be a
subset of a host's tags (a job with no tags may go anywhere), hosts with fresh
presence evidence for the needed quota account rank before unknown logins
(degraded reads count as unknown, never absent), and awake candidates order by
load5/ncpu with any host at or above `load_threshold` tried only when nothing
else qualifies. The spawn-time quota gate on the chosen host remains the final
admission check; a refusal moves to the next candidate. Asleep `wake` hosts
are only awakened under the documented rules — a capability no awake host
has, every awake candidate over threshold after `wake_after_s`, the needed
account measured only on the sleeper, or an operator request — then panewire
waits for the node and places the job. Explicit `--host NAME` stays a forced
override; an unreachable wakeable target is woken once. Every decision is
recorded as a `job.placement` event in the job record.

`--exclude-host a,b` removes the named hosts from `--host auto` placement: an
excluded host — the local machine included, by its machine id — is never
ordered, gated or woken, and its candidate records `excluded_host`. When no
candidate remains the spawn fails with the usual placement refusal. An explicit
`--host NAME` (or `--host local`) that names an excluded host is refused with
exit 2. The list is initiator-local and is not sent to a delegated host.

`--exclude-pool P[,P]` removes the named quota pools from automatic selection
for this one request (`claude`, `codex`, `devin`, ... as the catalog names
them). `devin-free` is the reserved free-band key, not a catalog pool: it
excludes the SWE-2 and SWE-2.1 free rungs (`devinFreeRungs`, [placement](placement.md#pool-concurrency-cap))
and leaves the paid devin rungs eligible, so a replacement for a
`quota_stop pool=devin-free` never takes another free rung of the same account.
`devin-paid` is the reserved paid-band key: it excludes the devin rungs that
spend the account's paid window and leaves the SWE-2 and SWE-2.1 free rungs eligible, so a
replacement for a `quota_stop pool=devin` stays off the spent window without
losing the free band. The hub takes the band from the stop's own pool in the
`job.lost` payload; a job's record `pool` is its launch pool, which reads
`devin` for both bands.
It is a standing exclusion like `--exclude-host`, not a pin: it needs no
containment and no override reason. Every candidate of an excluded pool drops
with reason `pool_excluded`, visible in `--dry-run` and in the `job.placement`
selection record; when no candidate remains the spawn fails with the usual
placement refusal. It travels with the submission to the hub and on to the node
(`--exclude-pool` is on the hub's operator allowlist beside `--exclude-host`);
`panewire plan` takes it too. The hub adds it itself when it replaces a
quota-stopped job (below).

### A quota-stopped job, by role

When a running pane stops on a quota or rate-limit screen the job is handled by
its role. The wait/hand-over policy is hk `policy/quota-stop`; it is not
restated here. `docs/quota-stop.md` has the mechanics.

| Role | What happens |
| --- | --- |
| reviewer | A limit stop is a hand-over (hk 5690), except a short reset (`reviewer_wait`, hk 5355), which waits and is resumed once after the job's watcher adopted the wait (hk 5749, docs/quota-stop.md "Reviewer on a short reset"; no acknowledgement within 30 s is a hand-over): the manager announces it at once, `job.lost` carries `reason: "quota_stop"` and the hk record stays live. The hub carries the review on to another pool: same task, role, review pass, owner and brief, job id `<old>-q<n>` and `--exclude-pool <pool>`; the old hk record ends `quota_stop pool=<pool> replaced_by=<new job>` (`replaced_by` is the last `key=value` token, mergewake follows it), at most 2 replacements per review pass (`<old>-q1`, then `<old>-q1-q2`), and the watcher ends the job after its grace only when the hub did not (no hub, or an old one). When no other pool can take it the hub ends the record `quota_stop pool=<pool> reset_at=<RFC3339 UTC>` and mergewake respawns the review itself. |
| implementer | The quota-stop manager acts even with `--quota-stop-act` off. It waits and resumes the same pane once at the reset when the reset is at or before the job's start plus the task's expected time (a task that names none is judged on the policy's `default_expected` from now), and at once when the reset has already passed; otherwise (reset later, an unknown reset, an urgent task, or a second stop after one resume) the job is handed over like a reviewer, with `end_reason` `quota_stop pool=<pool> handed_over_to=<new job>`, the same worktree and branch, and one brief line naming the earlier job's report and branch. |

The owner gets one info lane event for a resume or an implementer hand-over; a reviewer's requester hears nothing on a carry-over and one event on a give-up (docs/quota-stop.md, "Carrying a stop on"). `--quota-stop-act` still
gates every other role.

The node also examines an active job after its pane has stayed outside the
working state for `--stall-safety-limit` (default `30m`). A foreground
command other than the agent or shell resets that interval. A session helper,
such as an MCP server, is not a command: a foreground process does not count
when it started no later than 60 seconds after the agent process of the pane
(the earliest-started one). The start times come from one `ps` read for the
pane's processes, bounded at 5 seconds; a start that cannot be read, or a pid
that is gone or was reused, counts as a command. A command that never ends does
not hide a stall for ever: once the same set of counted processes (pid and
start time) has been there for 6h while the pane is not working, it no longer
resets the interval, which then counts from when the set was first seen. A
changed set or a return to work starts that time again. The stored pane status
and the listed one agree when both are `idle` or `done`; any other difference
leaves the pane unexamined. A job with an owner lane whose pane has been listed
outside `working` for the stall limit or longer, and is left before an
examination, logs one INFO `stall safety left pane unexamined` with `job`,
`pane`, `idle_s` and `reason`: `foreground_command` (with up to four process
names in `processes`, never a command line), `process_unreadable`,
`state_mismatch` or `job_unreadable`. It is written once per pane, idle stretch
and reason, and a return to work clears it. The skips this section describes as
meant (READY or findings recorded, an owner wait, a pushed order, a terminal
task, `background_shells`) do not log it. Under decision
559 A, a worker ends its turn after READY and after each findings reply, so an
idle pane after either event is normal. Those events suppress a stall while no
new order has been first delivered to the pane after the event. A replay keeps
the event's original first-delivery time and does not count as a new order. A
relayed `info` lane event asks for nothing and is not a new order either (hk
10932): it leaves the pane's order time (`order_at` in
`relay_pane_first_delivery`) where it was. Every other relay delivery is an
order, one of unknown type included (a hub that sends no type, or a held batch;
[quiet delivery](quiet-delivery.md#the-relayinject-envelope)). A
new order first delivered after READY or a findings reply reopens examination;
an idle pane past the limit can then be raised as a stall. ESC suppresses the
examination for the current attempt. When the candidate is a completed job
with a new order, a linked hk task in a terminal state is left unexamined. An
unreadable hk job or task record defers that examination to the next pass
without caching a verdict. The first failed read starts a 10 minute grace
period once the examination is due; a successful read resets it. After the
grace period, the examination proceeds and its stall notice says `task state
unread`. A readable job with no task, or a task bound to another job, is
examined immediately.
An unreadable hk job or task record also logs one WARN `stall safety completed
task hk read failed` with `read` (`hk_job` or `hk_task`) and `error_kind`:
`config` (no usable svc-panewire credential, or a refused endpoint: raised
before any request), `not_found`, `timeout`, `canceled`, `http_<status>`,
`bad_record` (the task id cannot be read) or `other`. The WARN never carries
the error text, a URL or a body.
When a completed job has a new order and its author pushed since that order,
this also applies after an answer makes the job active again.
the pane is not examined until `stallPushedOrderLimit` (4 hours) after the
order's first delivery. The push test reads only the local worktree at the
agent row's cwd, with `core.fsmonitor=false`: `rev-parse HEAD`, `rev-parse
--verify --quiet @{upstream}` and `log -1 --format=%ct HEAD`. There is no fetch
and no network. The pane counts as pushed when HEAD equals its upstream
tracking ref and HEAD's committer time, at whole seconds, is at or after the order's first
delivery. Any other state, a missing cwd or upstream, or a git read that fails
or takes longer than 5 seconds in all examines the pane as before. The skip
writes one INFO line per order with reason `pushed_since_order`, records no
examination, leaves the episode's start unchanged and does not count as
activity. A newer order starts the rule again with its own delivery time. A
recognised quota stop keeps its quota path whatever was pushed.
The same limit also covers a blocked-head notice for an older commit. A relay
delivery is a blocked-head notice when its text is one line with exactly one
`[mergewake]` marker, `[mergewake] BLOCKED <owner>/<repo>#<n> head=<7 to 40
lowercase hex> |`; the node records the head with the first delivery to the
pane (`blocked_head` in `relay_pane_first_delivery`), every other order records
it empty, and an `info` leaves it. The pane is left alone, when the push test does not hold, only
if all of these hold: the order's first delivery is the pane's newest relay
order and that order is a blocked-head notice; HEAD equals the upstream
tracking ref of the worktree at the agent row's cwd; the named head resolves to
one local commit that is not HEAD and is an ancestor of HEAD; and HEAD's
committer time, at whole seconds, is at or after the newest other delivery to
the pane. The newest other delivery is the largest of `other_at`
(`relay_pane_first_delivery`, the store's record of other deliveries), the job's
own prompts and the proven prompt submissions, so findings delivered after
HEAD's commit and never answered are still examined. The skip writes one INFO
line per order with reason `blocked_notice_for_older_head` and has the same
effects as the pushed-order skip. The git reads are local and read-only, and
they share the pushed check's 5-second budget; any failed or slow read examines
the pane as before.

A stall notice, including one for a completed job, is filed by the hub as an `info` event rather than `blocked` only in the plain case: the receiving lane is inbox-only now, the notice names a job the hub holds on the sender's machine with its agent label equal to the job id, no other route names that job or that machine and pane (sinks included), the job's own route if any is not a sink and points at that machine and pane under an empty or same-job binding, and the newest order in the lane named by the job id is acknowledged. The record must hold the notice's pane, with one exception for a finished job after a hub restart: the hub rebuilds the record of a job whose completion the node replays from its outbox without a pane, so a record that is completed and has no pane, and also a job with no record at all, leave the decision to the job's own route. That route must exist, must not be a sink, must name the sender's machine and the notice's pane, and must be bound to the job (`job` equal to the job id; an empty binding does not count). A record with no pane that is not finished, and a record that names another node, label or pane, keep the notice `blocked`. The author handled that order without a push (for example, answering findings in a PR comment or after a `BLOCKED` notice for a round it had already answered) and ended its turn, so the notice stays readable in the lane's inbox and wakes nobody. The newest order is the first qualifying `lane.event` (not an `info`, `stall:` or `stall-info:` notice) among that lane's 50 newest inbox rows; an acknowledgement older than the order's delivery counts, and a failed read leaves the notice `blocked`. When the newest order is acknowledged and the plain case fails, the notice stays `blocked` and the hub logs one INFO `stall notice kept blocked: plain case failed` with `job`, `condition` (the name of the first failed condition) and `event_id`; no text of the notice is logged. Any other stall notice stays `blocked` and is delivered as before.

Each examination records
bounded, redacted screen and herdr state excerpts in hk. A recognised quota stop uses
the role's quota-stop path. Any other stall goes to the design lane named by
`--stall-design-lane` (default `panewire-design`) as one blocked event naming the
job, pane, owner lane, idle minutes, the examination key (`stall-examination/<key>`)
and the last screen lines; the owner gets one info line instead, unless the owner
is the design lane, which gets only the blocked event. The design lane either
resumes the pane or corrects the classification; if it cannot recover the pane it
closes the job with a reason, and the owner gets the terminal job notice. A worker
whose newest decision, blocked, ready or findings event to its owner is newer than
the last prompt, order or `info` delivered to its pane (an `info` can be the
answer) is waiting on its own lane, not stalled, and nothing is sent. A Claude pane with a running-shells footer is kept
with reason `background_shells` for up to 6h, after which the stall is raised with
the shell count. A background agent segment such as `← 2 agents` may appear between
the shell count and `↓ to manage`. A later return to work starts a new interval.
An account look (hk 10622) comes sooner for a Claude pane whose screen shows the
account choice, or the notice above the composer, after a host's Claude login
changed. Those panes stop there and herdr reports them idle, so the examination
would wait for `--stall-safety-limit`. The scan reads such a pane's screen once,
at the first pass two minutes after the pane left the working state, and this
happens before the skips above, so a pane that is READY, waiting on its lane,
pushed since its order or on a terminal task is read too. Each pass sends
`blocked` events to the design lane, split so that each fits the typed line,
which together name every pane it found: `[stall-account] host <host>: Claude
login changed; … job <job> pane <pane> owner <owner>`. Each other owner lane gets
`info` lines for its own panes, split the same way; a line naming a single job
carries that job's notice (cause `claude_account_changed`, so its owner-notify
mode applies), and a line naming several jobs carries none. A pane is named once
per idle episode, also after a node restart, and a return to work starts a new
episode; a notice that fails is retried at the next pass with the same records. Neither notice holds an
email address or a line of the screen, and nothing is typed or pressed in any
pane. A failed read is tried again at the next pass, at most three reads per
episode. The 30-minute examination is unchanged, except that when its screen
shows the account choice its notice starts with `Claude login changed: `.
A brief return to `working` without a new prompt or order delivery and without a
new worker lane event does not reopen an examination whose stall notice was
raised for the same job attempt. This covers idle harness activity such as
compaction. Signals are compared with the observation time of that examination,
so a delivery or lane event already visible during it is not counted again. A
prompt or order counts at its first delivery time; replaying it does not reopen
the examination. Any later worker lane event, including `info`, or a newly
delivered prompt/order allows the next idle episode to be examined. Only
decision, blocked, ready, and findings events suppress a notice while the worker
is waiting on its own lane. A cancelled examination whose pane changed state
does not suppress the next idle episode. Quota stops are still checked in every
idle episode.
A job whose claim is older than the active-job window
(`PANEWIRE_JOB_ACTIVE_MAX_AGE`, default `72h`) is examined only after hk
confirms it is still the job on that pane: the hk job record is not terminal,
its task (if any) is developing or reviewing, and the record and the pane's
live harness session match the job's own `job.spawned` receipt. A mismatch, an
unreadable hk, or a job whose receipt records no usable harness session leaves
the pane unexamined, with one warning per job, so a stale local journal on a
reused pane is never revived. hk job reads are capped per scan pass and a
verdict is cached per job for the examination interval.

Automatic selection measures an account the same way with or without
`--host NAME` or `--exclude-host`: a stale shared reading is refreshed on any
holder of that account, the local machine first, and a host those flags keep
out of placement may still be that holder. It is never placed or gated. So
`panewire plan` and a restricted spawn judge the same evidence, and a failed
refresh on the only placeable holder (for example over ssh that is down) no
longer refuses an account another holder can measure.

Before trying a remote candidate (including an explicit `--host NAME`), panewire
resolves that host's most recent fresh presence for the launch pool, then asks
panewire's native gate to judge its shared observation using the exact
`POOL:FINGERPRINT` account key. The spawner's `[quota.accounts]` does not pin remote accounts.
Missing, ambiguous, stale or degraded target evidence refuses that host; auto
placement tries the next candidate. A pinned `-m` with a forced remote
`--host NAME` that has no selected account resolves the pool from
the launch lookup (`[quota].launch`, [docs/quota.md](quota.md#launch)) for the seat's effort; when that refuses (an
unplaced rung, for example) the spawn refuses with that cause
(`quota pool for PROFILE@EFFORT unresolved: …`), not as missing presence. Local placement keeps the local gate path.
The selection's `quota_gates` and placement candidate's `quota_gate` record the
host, account key, evidence source, outcome and exit code of each attempt.
On the executing host, login confirmation accepts an observed, readable,
account-matching shared observation even past `fresh_ttl_s`. It still refuses
missing presence, an account mismatch, missing observation and degraded reads.
The account-bound quota gate retains responsibility for freshness and refusal;
an old observation cannot skip that gate.

When the target's shared observation is missing or stale and the spawning host
does not hold that account (no `[quota.accounts]` pin or local presence record
for the key), the gate cannot refresh it on demand. panewire then runs
`panewire quota refresh POOL` on the target over SSH for a pool the target
measures itself, only for one of the five native pools, bounded by `measure_timeout_s`,
re-reads the shared observation and judges it (for a `via = "hub"` host the
refresh is the hub's `quota.refresh` node command, not ssh). A failed, timed-out or
unpublished measurement keeps the refusal; `quota_gates` records
`measured` (`ok` or `failed`) and a `measure_*` reason. A gate that reports its
`gate_basis` is also recorded as `basis`.

실행 호스트는 native gate receipt에서 요청한 `account_key`와 pool을 확인합니다.
선택 계정은 JSON receipt가 필요하며, pane launch는 quota lease를
기록하기 전에 계정 연결을 다시 검사합니다. 대상 호스트도 spawn 전에 마지막
local gate를 수행합니다. 원격 checkout provisioning은 변경하지 않습니다.

Panewire must already be installed on SSH targets. `_spawn-stdin` transports a
structured request and original brief through stdin, uses a private temporary
brief file and deletes it after spawn. The target composes its own preamble.
No host installation or service management is performed by spawn.

## `[placement]`

| Key | Default | Meaning |
| --- | --- | --- |
| `load_threshold` | `1.0` | load5/ncpu value above which a host takes no new job while anything else qualifies. |
| `wake_after_s` | `600` | How long the task must have waited before saturated awake hosts justify waking a sleeper. |

The hub's spawn-queue numbers are `placement.json` keys too, not
`hosts.toml`:

| Key | Default | Meaning |
| --- | --- | --- |
| `spawn_backoff_seconds` | `30` | Base of a request's re-placement back-off (`base × 2^(n-1)`, spread ±20 %). |
| `spawn_backoff_max_seconds` | `600` | Cap of that back-off, re-applied after the spread. |
| `spawn_wake_batch` | `8` | How many parked requests one timer tick wakes on an event. |
| `spawn_park_notice_seconds` | `1800` | How long a request's wait must last while it is parked before an urgent request (its `--urgency` flag, else hk priority 1 or 2) tells its owner lane once, with the reason, since when, the next check and what would unpark it. A P3 wait is never told. |
| `spawn_park_desk_notice_seconds` | `120` | How long a needs-person reason set must persist before the hub sends one `SPAWN_NEEDS_PERSON` line to `operator-desk`. Urgent requests use `blocked`; all others use `info`. |

Every value is unmeasured; 0 or absent keeps the default. See
[hub-spawn-operations.md](hub-spawn-operations.md#parked-notice) for the
notices' one-per-reason rule, durable markers and how a hub restart treats
them.

`[placement.shadow]` and `[placement.capability.<class>]` tune the placement
shadow comparison, which records how other rankings would have ordered the
hosts and never changes a placement. Every key is optional; see
[Shadow comparison](placement.md#shadow-comparison) for what each does and its
default.

| Key | Default | Meaning |
| --- | --- | --- |
| `shadow.enabled` | `true` | `false` stops recording the `placement_shadow` event. |
| `shadow.cpu_busy_over` | `load_threshold` | CPU-busy fraction at or above which a host counts as loaded in the shadow arms. |
| `shadow.hysteresis` | `1.25` | Factor a rival's hub score must reach over the policy-order host's to take the decision. |
| `shadow.free_floor` | `0.05` | Free fraction (0..1) under which a host is not chosen while another is at or above it. `shadow.all_loaded_below` is retired: it still loads and is ignored. |
| `shadow.mem_refuse_below_pct` | `30` | The measured arm refuses a host whose available memory is below this percentage. |
| `shadow.pressure_refuse_level` | `2` | The measured arm refuses a macOS host at or above this pressure level (0 normal, 1 warn, 2 critical). |
| `shadow.pressure_warn_mem` | `0.5` | The memory term of a macOS host at warn pressure. |
| `shadow.mem_floor`, `shadow.mem_span` | `0.20`, `0.20` | The memory term is 0 at `mem_floor` available and 1 at `mem_floor + mem_span`. |
| `shadow.swap_in_half_per_s` | `5000` | Swap-ins per second (pages) that halve the swap term. |
| `shadow.load_knee`, `shadow.load_cap` | `0.75`, `4` | Load per core below the knee costs nothing; a higher reading stops costing more at the cap. |
| `shadow.jobs_half`, `shadow.bridge_cost` | `8`, `10` | Live job count that halves the jobs term; points one claim in the spawn bridge costs a power-100 host (a host of capability `c` pays `bridge_cost * 100 / c`). `shadow.claim_cost` is retired: it still loads and is ignored. |
| `shadow.claim_share` | `0.5` | Share of its own `free * power` (0..1, below 1) that one claim in the spawn bridge removes from a host in the `claim` arm (hk 4841). Every host loses the same fraction per claim, whatever its power. |
| `capability.light.<host>`, `capability.heavy.<host>` | none | The host's capability for light and heavy work, in the unit of the hub's `power`. A host with no entry keeps its `power`. |

**Rollout and rollback of `shadow.free_floor`, `shadow.bridge_cost` and `shadow.claim_share`.** A
binary from before hk 4465 (`free_floor`, `bridge_cost`) or hk 4841 (`claim_share`) validates `[placement.shadow]` strictly and refuses
these keys as unknown, and the fleet commands and the spawn app do not
start on a config it refuses. Set any of these keys in `hosts.toml` only once every
binary that reads that file has the release that knows them, and delete all
of them before rolling a host back. The retired `shadow.all_loaded_below` and
`shadow.claim_cost` load on both sides. The same ordering holds for the hub's
`placement.json` keys of the same names
([Constants](placement.md#constants)).

## `[quota]`

Panewire's pool and profile settings are read from
`~/.config/panewire/config.toml` (or `$XDG_CONFIG_HOME/panewire/config.toml`).
`PANEWIRE_CONFIG` selects an explicit file. During migration, panewire also
checks `~/.config/pacelever/config.toml` and the older scopefuel path when the
panewire file is absent; `PACELEVER_CONFIG` remains a fallback override.
Create the panewire file before removing the legacy file so host behavior
continues unchanged.

Quota cache records use `<XDG cache>/panewire/` (or `~/.cache/panewire/`).
`PANEWIRE_CACHE` is a file path override; records are stored beside it.
`PACELEVER_CACHE` is checked as a legacy fallback. Native writes go to the
panewire location.

Shared-quota read settings for presence-aware placement. The URL and bearer
are panewire's svc-panewire credential
([handoffkeep service credential](#handoffkeep-service-credential)); `url`
below overrides the URL.

| Key | Default | Meaning |
| --- | --- | --- |
| `url` | `HANDOFFKEEP_URL` | Shared quota cache endpoint; HTTPS required outside loopback. |
| `credential_env` | retired | Ignored since hk 3570; the bearer is always `HANDOFFKEEP_TOKEN_SVC_PANEWIRE` from the [service credential](#handoffkeep-service-credential). Still accepted so an old file loads, with a one-line warning that names the key. |
| `presence_ttl_s` | `86400` | How recent a host-presence record must be to count as login evidence. |
| `fresh_ttl_s` | `900` for `claude`, `300` otherwise | How recent a shared observation must be to count as fresh, for every pool without its own `pool_fresh_ttl_s` entry. A reading is valid as of the later of `measured_at` and `confirmed_at`: handoffkeep keeps `measured_at` when a re-measurement publishes the same values and only advances `confirmed_at`. This is pacelever's rule, so `pacelever --json` and the gate agree on a reading. A spawn delegated over ssh with a selected account carries the placing host's window for that account's pool, and the executing host rechecks that account with it (up to 86400). |
| `native_pools` | 폐기 | migration 경고를 출력한 뒤 무시합니다. `claude`, `codex`, `commandcode`, `devin`, `agy`는 항상 native 측정하며 다른 풀은 측정하지 않습니다. |
| `gate` | `"native"` | 폐기 키입니다. 남아 있으면 경고 후 native verdict를 사용합니다. `"native"` 이외의 값은 설정 오류입니다. |
| `launch` | `"native"` | 폐기 키입니다. 남아 있으면 경고 후 native catalog lookup을 사용합니다. `"native"` 이외의 값은 설정 오류입니다. |
| `pool_fresh_ttl_s` | unset | Optional pool → seconds table (`[quota.pool_fresh_ttl_s]`, nonnegative integers) that overrides `fresh_ttl_s` for one pool. |
| `pool_max_concurrent` | unset | Optional pool → positive integer table (`pool_max_concurrent = { "openai-api" = 2 }`; pool name as in the catalog's `pool` column) that caps live spawns on a pool fleet-wide: hub spawns and direct `panewire spawn` jobs on a node both count. A candidate whose pool is at its cap is dropped `pool_at_cap` and selection moves to the next pool; a spawn never waits for a slot. A pool not named has no cap. Read at each placement. A value that is not a positive integer is refused at config load with the key named (`quota.pool_max_concurrent.openai-api must be a positive integer`). When the live count cannot be read from the hub the cap does not apply and the reason is logged. The reserved key `devin-free` caps only the SWE-2 and SWE-2.1 free rungs (`devin-swe2`, `devin-swe2-medium`, `devin-swe2-max`, `devin-swe2-flash`, `devin-swe2-flash-medium`, `devin-swe2-flash-max`, `devin-swe21-medium`, `devin-swe21`, `devin-swe21-max`) by their live spawns: those rungs draw on Devin's free-model quota while paid `devin-ds41` draws on the account's paid window, so capping them must not cap paid devin. `devin` stays a whole-pool cap; when both keys are set a free rung must pass both. How the count is made and the refusal text: [placement](placement.md#pool-concurrency-cap). |
| `free_band_per_account` | `1` | Integer from 1 to 8: the concurrent SWE-2 and SWE-2.1 free-band launches one Devin account holds. The next launch on a full account is dropped `pool_at_cap` (`cap` `devin-free`) and selection moves to another pool. The absent default `1` is the hk 4765 behaviour: a second launch on one account is dropped. Set to `2` to admit a second launch and drop a third (decision 427, the routing policy's test of the free band). A value that is not an integer from 1 to 8 is refused at config load with the key named (`quota.free_band_per_account must be an integer from 1 to 8`). Read at each placement: the next hub placement builds its App from the config file, so a change takes effect with no hub restart. The drops the key causes are counted per day in the daily loops row's `selection_drops` group ([loops](loops.md#daily-row)). Band order and the young-window rule are unchanged. [placement](placement.md#pool-concurrency-cap). |
| `credit_total_usd` | unset | Optional pool → dollars table (`[quota.credit_total_usd]`, positive numbers): each prepaid credit pool's grant total. A shared manual entry records only its used percentage, so panewire derives the dollar balance `total × (100 − used_pct) / 100` for credit ranking, dollars at risk and burn; an entry's own `remaining_usd` still wins. Set it on the hub and every node, and **update it whenever a new grant is bought** — a stale total gives wrong dollars. Keeping the dollars in the shared record needs hk 3418; until it lands this table stays the source. |
| `measure_timeout_s` | `60` | 대상 계정의 native refresh(`panewire quota refresh <pool>`) 제한 시간입니다. 다른 풀은 측정 소스가 없습니다. |
| `accounts` | unset | Optional pool → 16-hex account-fingerprint table for exact account keys. For `agy` it is the account the node measures: agy has no login to derive a key from ([docs/quota.md](quota.md#native-measurement-agy)). |
| `measurable_accounts` | `[]` | `pool:<16-hex>` account keys this host may measure. A host measures agy, announces it and publishes under its key only when `accounts.agy` is set and `agy:<fp>` is listed here; otherwise it does not measure agy and logs one line. Read at each use. |
| `login_probe_interval` | unset (off) | Duration string such as `"30m"`. When set, the node measures each pool in `--state-quota-pools` whose account this host lists in `measurable_accounts` with this host's own credential at most once per interval, even when the shared reading is fresh, and marks the harness login missing on a login failure. Nothing is published. Read at each round. Enable it per host only after checking that a probe does not rotate a token other hosts share. A value that is not a non-negative duration is refused at config load. See [fleet-state.md](fleet-state.md#login-probe). |
| `node_env` | `~/.config/panewire/hub-node.env` | Panewire node env file; `HUB_MACHINE_ID` in it is the host id written to job records. `PANEWIRE_NODE_ENV` overrides the path. |

## `[sweep]`

Node sweep behaviour (see [pane-sweep.md](pane-sweep.md)).

| Key | Default | Meaning |
| --- | --- | --- |
| `remove_worktrees` | `true` | After the sweep closes a job, remove the worktree the node prepared under `work_root` and its local branch: a clean, merged worktree when the task completed; any worktree, after saving its changes, when the end was not a merge (see [pane-sweep.md](pane-sweep.md#worktree)). `false` keeps every worktree. |

## `[reap]`

The job dir TTL (see [job-dir-ttl.md](job-dir-ttl.md)).

Set `[reap] job_dir_ttl` only after every host that reads this hosts config
runs a binary that knows the `[reap]` table. An older binary refuses an
unknown table: the whole config fails to load there, and that node's sweep
and TTL loops stop.

| Key | Default | Meaning |
| --- | --- | --- |
| `job_dir_ttl` | unset | The node's opt-in to deleting job directories: when set (`"72h"`, `"3d"`; at least `24h`), the node runs the job dir TTL with this age on its own hourly loop — whether or not the pane sweep runs — and deletes each directory its gate lets go. The at-end delete uses the same opt-in. Unset, the node deletes nothing. `panewire reap --expire-job-dirs` uses it as its TTL, else 72 h. A value under 24 h or one that does not parse is a config error. |

## handoffkeep service credential

Every panewire hk HTTP path that is not handed an explicit file authenticates
as panewire's own hk client id, `svc-panewire` (hk 3526 §4, hk 3570). That
covers the bench catalog (`panewire catalog`, `aa-sync`, the launch rung), job
records, bench reps, host presence, the shared quota reads, task status and the
placement record producer, and the node's default `handoffkeep_env`. One loader
(`internal/hkcred`) resolves it:

1. `HANDOFFKEEP_URL` and `HANDOFFKEEP_TOKEN_SVC_PANEWIRE` both set in the
   environment win, with the optional `HANDOFFKEEP_CF_ACCESS_CLIENT_ID` /
   `HANDOFFKEEP_CF_ACCESS_CLIENT_SECRET` pair (both or neither).
2. Otherwise the panewire-owned file `~/.config/panewire/hk-svc.env` supplies
   the same keys. It must be a regular mode-0600 file (not a symlink); anything
   else is refused. `PANEWIRE_HK_ENV` names another path.
3. The hk CLI's `~/.config/handoffkeep/config.env` and `HANDOFFKEEP_TOKEN` are
   never read. `HANDOFFKEEP_CONFIG` and `[quota] credential_env` are retired:
   an old `hosts.toml` that sets `credential_env` still loads, the key is
   ignored, and each `panewire` command prints one warning naming the key
   (not its value): `panewire: warning: [quota] credential_env is retired;
   panewire reads HANDOFFKEEP_TOKEN_SVC_PANEWIRE or
   ~/.config/panewire/hk-svc.env`.

```
# ~/.config/panewire/hk-svc.env (mode 0600)
HANDOFFKEEP_URL=https://hk.example.invalid
HANDOFFKEEP_TOKEN_SVC_PANEWIRE=…
# optional, both or neither
HANDOFFKEEP_CF_ACCESS_CLIENT_ID=…
HANDOFFKEEP_CF_ACCESS_CLIENT_SECRET=…
```

`[quota] url` in `hosts.toml` still overrides the URL for the jobs, bench and
quota reads; the token always comes from the loader.

**Spawn path over HTTP (hk 3591).** The spawn path calls hk over HTTP through
hk's public client package (`github.com/mgh3326/handoffkeep/client`) with this
svc-panewire credential, never through the `handoffkeep` CLI or its
`config.env`: the task precheck and the link check (`GET /v1/tasks/{id}`), the
task claim (`POST /v1/tasks/{id}/claim`), the respawn rebind
(`POST /v1/tasks/{id}/rebind`), the owner lookup for an omitted `--owner`
(`GET /v1/tasks/projects/{project}/owner`), the routing policy read
(`GET /v1/documents/policy%2Fmodel-routing`) and the via=hub brief upload
(`PUT /v1/documents/{key}`, kind `brief`, the job id), and the read of a
`-p hk:doc/KEY` brief (`GET /v1/documents/{key}`, see [Brief from
hk](#brief-from-hk--p-hkdockey)). The URL is the loader's
(`[quota] url` does not apply), and the HTTP settings are those of the other hk
clients: 8 s per call, no redirect followed, HTTPS off loopback and the
tailnet, no proxy over plain HTTP; the brief upload alone has 60 s, as the CLI's
`doc put` had no bound of its own. Refusal texts and exit classes are the CLI
path's: hk's error reads as `handoffkeep: <code>[: reason]`, a claim refusal is
still `task claim exited with status 1`, and a routing doc that fails its schema
never replaces the last good cache, which is used with a warning. Task and owner
answers are read as the CLI path read its output (a string id, an unparseable
timestamp), and a 2xx answer that cannot be read at all is never covered by
`--bypass`: the precheck refuses with `unreadable task precheck` (exit 70) and
the claim records `task claim did not confirm claimed_by and refs.job_id`.

**The other hk calls over HTTP (hk 3607).** No panewire command runs the
`handoffkeep` CLI any more; the calls hk 3591 left on it go through the same
client and credential:

| Caller | hk route | Was |
| --- | --- | --- |
| `panewire work TASK_ID` | `GET /v1/tasks/{id}` | `tasks show` |
| Artifact record write (move, upload, sweep) | `PUT /v1/documents/{key}`, kind `evidence`, no job (hk has no `artifact` kind) | `doc put --kind artifact` |
| Artifact sweep task read and recheck | `GET /v1/tasks/{id}` | `tasks show` |
| Artifact sweep listing | `GET /v1/documents?prefix=…&limit=100` | `doc list --prefix` |
| Artifact sweep record read | `GET /v1/documents/{key}` | `doc get` |
| `done` / `escalate` report upload (lifecycle and `panewire job`) | `PUT /v1/documents/reports%2F{job}%2F{file}`, kind `report`, the job | `doc put --kind report --job` |
| `done` / `escalate` task comment | `POST /v1/tasks/{id}/comments` | `tasks comment --body` |
| Quota stop policy read | `GET /v1/documents/policy%2Fquota-stop` | `doc get policy/quota-stop` |
| Quota stop task lookup | `GET /v1/tasks?limit=1000` | `tasks list --limit 1000` |
| Quota stop note | `PUT /v1/documents/quota-stop%2F{sha}`, kind `note`, the job | `doc put --kind note --job` |

Each read keeps hk's answer and parses it as the site parsed the CLI's output,
so the same answer gives the same result; an answer that parser cannot read
takes the branch unparseable output took (for the sweep listing, `invalid
artifact doc listing`, exit 70), never success. `panewire work` reads
`refs.job_id` and `refs.report_path`; its `refs.worktree`, `refs.cwd` and
`refs.brief_path` fallbacks are kept, though hk keeps no such task refs. The
sweep re-checks each listed key against its prefix, which hk matches with SQL
`LIKE`. Failures are handled and worded as before: a failed report upload or
task comment is a warning and the job still completes; a failed artifact
record write or sweep recheck ends the sweep with exit 1 and `handoffkeep:
handoffkeep: <error>` (the CLI's stderr under panewire's prefix); a failed
quota-stop note is retried after a minute; the quota-stop policy keeps its
five-minute memo and its last good copy (`quota-stop-policy-cache.json`).
Report, artifact and brief uploads get 60 s (the CLI's `doc put` had no bound;
the `panewire job` upload had 3 s, and a timed-out upload still warns
`rc=124`); the other calls get 8 s. hk checks a comment's body as the CLI did
before sending it.

**Explicit files.** A file the operator names (the hub's `--handoffkeep-env`, and a node's `spawn.json` `handoffkeep_env`) is read as before, and its bearer is `HANDOFFKEEP_TOKEN_SVC_PANEWIRE`
when present, else `HANDOFFKEEP_TOKEN`, so files written before hk 3570 keep
working. **Node on defaults.** With no `spawn.json`, the node's hk credential
is not an explicit file: it resolves through the same loader, in the same
order — the environment pair of step 1, else the panewire file
(`PANEWIRE_HK_ENV`, else `~/.config/panewire/hk-svc.env`) with
`HANDOFFKEEP_TOKEN_SVC_PANEWIRE` only. A legacy-only file there is refused as
unconfigured. A `spawn.json` `handoffkeep_env` that names the same path is
still an explicit file and keeps the `HANDOFFKEEP_TOKEN` fallback: the node
decides by where the setting came from, never by the path.

**Unconfigured.** Each caller behaves as it did with no hk credential, and the
one-line error names the missing keys or the file, never a value (for example
`hk service credential unconfigured: set HANDOFFKEEP_URL and
HANDOFFKEEP_TOKEN_SVC_PANEWIRE, or create ~/.config/panewire/hk-svc.env`):

| Caller | Outcome when unconfigured |
| --- | --- |
| `panewire catalog …` | Refused with the condition-invalid exit and `catalog: <error>`. |
| `panewire catalog aa-sync` | Refused, `aa-sync: cannot read catalog`. |
| Launch rung (`[quota] launch = "native"`) | The bundled catalog, judged stale: a known rung is refused stale (exit 70). The shadow comparison has no cache to read. |
| Spawn job-record claim | The spawn is refused before launch (exit 70, `job record claim unavailable: …`). |
| Respawn parent check | Refused, `parent job record unavailable`. |
| Job-record updates (`done`, lifecycle, usage, quota stop, sweep) | Skipped, as before. |
| Placement record producer | Records stay spooled (`placement delivery unavailable`). |
| Native admission shared reads, presence, manual quota, task status | Unavailable: the account reads as unknown or degraded. |
| Bench reps (`panewire reps`, merged-PR outcomes) | `panewire reps` is refused (exit 70); the sweep's merged-PR outcome is not recorded. |
| Node brief fetch (default `handoffkeep_env`) | `brief_doc_unavailable` / `brief_doc_fetch`. |
| Spawn task precheck | Refused, `task precheck unavailable: handoffkeep: hk service credential unconfigured: …` (exit 70); a bypassed spawn proceeds. |
| Spawn task claim (after delivery) | `job.task_link` `failed`, `TASK_LINK_FAILED … reason=task claim exited with status 1` to the owner lane. |
| Owner lookup (omitted `--owner`) | Refused with exit 2, naming the error and `--owner LANE`. |
| Routing policy read | The last good cache, with a warning; no cache gives the builtin rules for implementers and refuses consult and verifier. |
| via=hub brief upload | The hub candidate is refused, `brief upload to <key> failed: …`. |
| `panewire work TASK_ID` | Refused, `cannot read task <id>; run handoffkeep tasks show <id> and restore task access` (exit 70). |
| Artifact sweep | Every job's task is unreadable, so nothing is swept; an artifact record write fails with exit 1. |
| `done` / `escalate` report upload and task comment | Warnings (`report upload failed; local report retained`, `task comment failed: … unconfigured …`); the job completes without a report document. An interactive `done` then exits non-zero (`completed; report not in hk; rerun the same command`); the rerun, or the node's local sweep, publishes the report ([Completion receipts](#completion-receipts)). |
| `panewire job` done, escalate and joined report upload | Warning `<unconfigured error>; report document not uploaded (job=<job>)`; no document link. |
| Quota stop manager | No policy (the last good copy, else hand over), no task, and the note is retried each minute. |

**Rollout.** Put `hk-svc.env` (the `svc-panewire` token, Infisical `/panewire`)
on every panewire host before deploying this; otherwise hk reads fail and
spawns that need hk are refused.

## Job records in handoffkeep

Each spawn writes a record to hk `/v1/jobs` on the executing host (the design
is `design/2026-10-30/cross-host-jobs`): the claim `POST {job_id, task_id,
host, at}` runs before the local claim and a taken id refuses with exit 74, like
the ledger's duplicate. `host` is the node's `HUB_MACHINE_ID`. hk unreachable
or unconfigured fails the spawn closed. The task precheck also fails closed before launch.
`task_id` is `null` for a task-less job (a reviewer or consult run); a non-empty
non-numeric task id still refuses before the POST. `at` is the client clock: the
claim sets `claimed_at`; the `spawned`, `completed`, `escalated`, and `lost`
transitions send `at` with `state` and hk stores it as `spawned_at` or `ended_at`
(set once).

### Job ids name one directory (hk 4824)

Before a spawn creates or reuses `jobs/<id>`, it refuses an id that differs only
in letter case from an entry already in the jobs root (exit 2, refusal code
`job_id_case_collision`, the message names both ids). On a case-insensitive
volume (macOS APFS) the two ids would resolve to one directory, where one job's
`brief-delivered.md`, events and report overwrite the other's; the rule is the
same on a case-sensitive volume, so the answer never depends on the filesystem.
An entry named exactly the id is reused as before.

The check is not a race: the jobs root holds one no-clobber identity record per
case-folded id under `jobs/.job-ids/<lower id>` (a private file naming the exact
id that owns it, published with `os.Link` after its bytes are synced). Two
launchers that both find no directory both link their record, and exactly one
wins; the other reads the winner's exact id and refuses. The record outlives the
job dir, so one spelling of a job id stays reserved after a job dir TTL pass.
The same guard runs before the hub submission receipt (`jobs/<id>/submission.json`
on the submitting host), so a refused id writes nothing there either. `.job-ids`
is not a job name: job-dir scans skip it.

Job ids and the directories named after them (jobs-inbox dirs, checkout dirs)
use one portable ASCII grammar at every input: ASCII letters, digits, `.`, `_`
and `-`, starting with a letter or digit, at most 128 bytes — the same shape as
the hub's job id and the launcher's `validID`, so an id spawn accepts is always
one a node command, the legacy CLI and job close accept. A `..` inside one
component is not a path traversal, because separators are excluded.
Non-ASCII is refused rather than normalised, because macOS maps an NFC and an
NFD spelling of one name to a single inode, so the two spellings would share one
directory exactly as two letter cases do. The node commands, the hub checkout
request and `job close` share that rule. The legacy `panewire job` completion
CLI accepts any ASCII single path component instead: the retired spawner minted
ids such as `jw+odd` outside the relay shape and the frozen golden pins that
they still complete, but non-ASCII and separators are refused.

Pane and agent names are not ids: the node commands keep the older pane-name
rule, so punctuation the hub label grammar admits (`:`, for one) stays accepted
by pane close, capture and read. The legacy CLI also compares its spelling with
the real jobs-root entry, and refuses `done Build`, `escalate Build`,
`joined Build` and `close Build` when a directory named `build` exists and no
directory named exactly `Build` does: on a case-insensitive volume the wrong
spelling resolves to `build`'s directory, and the record would be appended to
another job's events. Only directories count, and `close` takes the check only
when a local events directory exists, because a remote close writes nothing
into this host's jobs root.

After the brief lands, panewire merges `{state:"spawned", role, label, family,
profile, model, harness, effort, pool, owner_lane, parent_lane, parent_job,
pane_id, worktree:{origin, branch|null, head}}` — the allowlisted fields only
(hk's `JobUpdate` accepts `harness` and `effort` since handoffkeep v0.0.39;
production runs v0.0.63); brief
text, command lines, pane output and absolute local paths are never written.
The optional `selection` object records why the model and host were chosen.
`chosen.why` is the one-line reason; `chosen.grade`, `tier`, `projected_pct`,
`reset_in_s`, and `waste_urgency` describe the quota choice, and
`chosen.model_id` supplies the model when `model` is absent. `policy.urgency_source`
names the urgency source. `candidates[]` lists other model candidates by `seat`,
`canon`, or `model_id` and their `outcome`; `override_reason` explains an explicit
model or host override. `host.chosen` and `host.source` identify the machine and
placement path, with `host.candidates[]` giving ranked machines and their outcome
or exclusion reason when a ranking exists. `host.chosen` is the execution machine,
including `local` when an automatic request falls back to local execution; an
invalid host id is stored as `unknown` rather than being cut into another id.
Candidate lists are trimmed in rank order to keep `selection` below hk's 32 KiB
limit.
### Implementer checkout check

`panewire done` on an implementer job whose spawn recorded its checkout
(`job.spawned` `cwd`) records no completion unless the checkout passes two
checks:

1. no uncommitted tracked changes (`git diff --name-only HEAD`; untracked files
   do not count);
2. the branch's head is on origin (`git ls-remote --heads origin`) and an open
   or merged PR exists for the branch (`gh pr list --head <branch> --state all`).

A refusal names what is missing and exits 2 (usage). It happens before any
upload or record write, so the worker fixes the checkout and runs `done` again.
Consult, reviewer and other roles are not checked. The completion the watcher
records when a worker's READY or DONE lane event follows its report is not
checked either: only `panewire done` is.

A lookup that cannot be read (git or gh fails, or the recorded checkout is gone)
warns with `done: … skipped` and completion proceeds. A lookup outage never
blocks completion.

`--no-pr --reason TEXT` records a deliberate no-PR outcome. It waives the push
and PR parts; the clean-worktree part still applies. The reason is stored on the
`job.completed` event as `no_pr: true` and `no_pr_reason`: not blank, at most 512
bytes. `--reason` requires `--no-pr`, and both are refused for `escalate` and
`restore`.

A rerun of `done` after its completion is recorded is not judged again. Its
receipts are repaired as [Completion receipts](#completion-receipts) describe; the
branch may have been merged and deleted since.

### Completion receipts

A report's identity is `(job, S)`, `S` the sha256 of its bytes. `panewire done`
publishes it to the content-addressed hk document `reports/<job>/sha256/<S>.md`
(kind `report`, linked to the job's task), so one key names one byte string and
a retry PUTs the same key. `done` then runs four steps in order. Each step has
one authority and one local receipt (an event in the job's ledger), and a step
whose receipt exists is skipped:

| Step | Fact | Authority | Receipt |
| --- | --- | --- | --- |
| 1 publish | hk holds the bytes of `S` | the hk document | `job.report_published {report_sha256, document}` |
| 2 settle | the hk record is terminal, holding the caller's `result` | the hk job record | `job.record_settled {report_sha256, pinned, result_sha256}` |
| 3 pin | the record's `report_doc` and `report_sha256` name the completing report | the hk job record | `job.report_pinned {report_sha256, document, outcome}` |
| 4 notify | the parent was told about `S` | the local ledger, then the relay | `job.completed {report_sha256, document}` |

`done --ready-event <event id>` names the READY this completion concludes. Step
4 records it as `result_id` and relays it with `emit --result-id`, so on an
inbox-only lane the hub keeps the READY and the completion as one inbox item
([quiet delivery](quiet-delivery.md#a-ready-and-its-completion)). A value that is
not a lane event id is refused before any step runs. The flag applies to the
announcement it is given with: a report already announced is a duplicate, and
its READY is not named afterwards.

Step 1 confirms hk holds exactly these bytes, by the sha256 in hk's answer or a
read-back. The key lies under `reports/<job>/sha256/`, which a basename key can
never reach (a file name holds no slash), so a key there only ever holds the
bytes with that sha256; `escalate` and the legacy `panewire job` keep
uploading under the literal file name `reports/<job>/<file name>`.

Step 2 is the only writer of the record, `strictCompletedPutUntil`:
one PUT of `{state:"completed", result?, report_doc?, report_sha256?}` (the pin
only when the report is published and is the completing one), read back when
the answer is ambiguous or the record is already terminal, retried at most twice
more with the same payload within a 30 s budget. The single spawned repair PUT is
also read back after an ambiguous reply but never repeated. Step 3 is the late
write hk accepts once on a terminal record (hk 4354), so a same-id retry whose
record ended before the upload landed still attaches the report. It reads the
record first: a record with no report takes the pair write once, a record
already naming these bytes is a no-op with no write, and a record naming
another report is refused — that pin can never become this report's, so `done`
keeps the local file, logs `report pin kept` and exits 75. A `409` from the
write itself (another writer pinned between the read and the write) is the same
refusal. A refusal is receipted as `held`, so a rerun repeats it without
another write. Step 4 writes
`job.completed` and the relay once per `S`, carrying the exact document key when
step 1 had succeeded by then, and comments on the job's hk task.

The completing report is the one the record's pin belongs to: the sha256 of the
settling receipt (for a job that completed before settlements were receipted,
the first `job.completed`). A later report, other bytes, gets its own document
and its own `job.completed` and relay, and never writes the record.

"Duplicate" is not a branch: it is the case where every step has its receipt,
and it makes no hk call and writes no event (`OK … duplicate=yes`). A repeat that
finishes a step prints the steps it ran (`published=yes pinned=yes`).

A report `done` announced but never published is republished by the node's
local sweep: it PUTs the announced bytes again, writes the publish receipt, and
pins the record when the report is the completing one. It publishes only bytes
that still hash to the announced sha256 — a report whose file changed waits,
since only a new `done` announces those bytes — and it never pins what no
completion named ([pane-sweep.md](pane-sweep.md#report-republish)).

Once the record names the report (step 3 `pinned`, or the settling write carried
it), `done` deletes the local report file: hk holds the bytes, and the file is
only a second copy (hk 3685). It also records the result line in
`<jobs>/<job>/.node-job-done`, the marker a node's `job.done` answers from. The
file stays when the upload failed or the pin is still pending; that copy is what
the republish sweep and the `[reap]` net work from. A path outside the jobs root
stays too. Readers answer from the record after the delete: `job.result` reports
the report present with the completion's sha256 (the byte count and last line
were local facts), `job.done` answers `already-done` from the marker, the stall
detector records the hk document, and the `[report]` relay text ends at the hk
key instead of the deleted path. A rerun of the same `done` after the delete
takes the sha256 from the completion that announced the path, so the file is
never needed again.

Publication and the pin never block completion. The only blocker is the rule
for a strict `--result`: hk takes a `result` only in the spawned-to-completed
write, never later, so the record must be confirmed holding it. For CLI `done
--result` that is a completed record read back with the same result; a refusal
or unresolved state exits non-zero, emits no completion event or relay and
records `job.record_failed` with `op` and a safe `reason` token. Conflicts use
exit 75. A `--result` on a record that is completed without one is
`terminal_without_result` on both paths: the interactive `done` fails, the
watcher warns and continues. Safe reasons are `secret_like_content`
or `secret_like_content:<pattern>` (pattern matches `[a-z0-9_]{1,40}`),
`terminal_without_result`, `result_conflict`, `job_escalated`, `job_lost`,
`no_spawn_evidence` (the hk record is still `claimed` and the job's ledger has neither a `job.spawned` receipt nor a `job.brief_sent` receipt of the current attempt whose brief file still has the recorded digest), a validated hk code matching `[a-z0-9_]{1,64}`,
`http_<status>`, `hk_unreachable` or `hk_unconfigured`.

An interactive `done` that completed but left the report out of hk, or its pin
unwritten, prints its `OK` line and exits 1 with `completed; report not in hk;
rerun the same command` (or `report not pinned in hk`). That is reporting only:
the job completed, and the same command run again finishes the missing step.
The one pin failure a rerun cannot fix is a record that already names another
report: `done` exits 75 with `completed; hk record names another report; local
report kept`. The watcher warns and carries on. `escalate` is not part
of this: it uploads under `reports/<job>/<file name>` and writes
`{state:"escalated", report_doc, report_sha256}`; the watcher writes
`{state:"lost"}` after two missing-pane observations, or when a reviewer pane is
idle on a quota or rate-limit screen with no report (see
`docs/quota-stop.md`; an implementer is the quota-stop manager's). Their
failed record writes remain best effort. The artifact sweep confirms a local
report by hashing it and reading the content-addressed key, then the legacy key
`reports/<job>/<file name>` ([job-dir-ttl.md](job-dir-ttl.md)).

`--parent-job` resolves the local job directory first, then `GET
/v1/jobs/<job>` on any host — waiting up to 30 s for a lagging record before
refusing with exit 75.

`panewire inbox list` reads the owner lane's inbox through the local node daemon, the
route `panewire inbox list` takes by default ([quiet-delivery.md](quiet-delivery.md)),
so a session whose own config carries no usable hub token still sees the
lane's `READY` and `escalate` signals. A session that carries its own lane
credential (`session_lanes_token_envs`) reads with that credential instead, as
lane registration does. Only when no daemon answers does the wait fall back to
reading `inbox list` with the `[hub]` connection this config names.

After the brief lands, a failed task claim leaves the pane running and the spawn
landed. The `job.task_link` event records `status: failed` and a bounded reason;
panewire warns and sends an owner-lane notice so the task can be linked manually.
A successful claim records `status: linked`. A claim that fails while hk's task
record already has `refs.job_id` equal to this job (a design session rebound
the task before the spawn) records `status: already_linked`, with no warning and
no notice: there is nothing to link (hk 3426). A spawn that does not claim the
task — an unlinked reviewer or a consult — records `status: unlinked`; a consult
(`--role consult`) may join a task another job or claimant holds, so a consult
pair can share it. The rule follows the spawn role: an implementer claims the
task even when `panewire resolve` routed it as consult.
Other spawn failures retain their normal cleanup behavior.

An implementer spawn with `--parent-job` replaces its parent job. After the
successor's `job.spawned` event commits, it attempts to move the task's claim
and `refs.job_id` from the parent to the new job through `handoffkeep tasks
rebind`, regardless of the parent's state. When the task is still bound to an
earlier job in the parent's `--parent-job` chain, the successor follows the
chain and rebinds from that ancestor holder; unrelated holders are refused.
If the rebind conflicts, the successor rereads the task: a binding already
moved to the successor is confirmed as success, and a binding moved to another
valid holder in that same chain is retried from the current holder. A conflict
whose current holder is outside the chain remains a refusal.
Only implementer spawns take over; reviewer and consult children do not.
Spawns with `--task`, or neither flag and
no `ARBITER_JOB`, claim as before.

When that implementer successor lands and its `--parent-job` was typed on the
submitter's command line, the hub also closes the parent's pane itself
(`hub_spawn_supersede.go`). Nobody has to close a stopped session that was
continued with another model. The hub flag `--supersede-close` is **on by
default** and is only an off switch (`--supersede-close=false`). It is safe to
leave on because of three rules (hk 5195, consult-5140-d43fccd5):

- **Explicit parents only.** The submission carries `parent_job_explicit`,
  set only when `panewire spawn` was given `--parent-job` on its command line.
  A parent filled from `ARBITER_JOB`, a hub-built successor (a quota
  hand-over, an author ladder step) and a request from an older client (no
  field) never close anything. Only an `--role implementer` successor takes
  over, only when it owns the parent's lane (its `--owner` is the parent's
  owner lane), and never a reviewer or consult child.
- **A durable row.** The hub stores one `pool_actions` row of kind
  `supersede_close` per parent (successor, parent node and epoch) beside the
  quota-stop close rows (docs/node-commands.md, "Hub close protocol"), and the
  pool action reconciler drives it. It survives a hub restart. The hub writes
  no hk record of the parent itself (the hub's credential holds no write grant
  on a job hosted by another node): the node's settlement writes the `lost`
  record, and a settlement not yet proved, or an hk the hub cannot read,
  leaves the row pending and is retried, never consumed. A parent spawned with `--keep`, and a parent this
  hub holds no spawn record for (its `--keep` flag cannot be read), get no
  row.
- **A conditional close.** The close is the close-op path (`pane.close_op`) to
  the parent's node at its epoch. The hub sends it only while the parent's
  pane is `idle` or `done`: a `working` pane is never forced, and a `blocked`
  one may be waiting for an answer, so both leave the row pending and the next
  pass (every 10 seconds) looks again. Inside the same operation the node then
  re-checks that the pane is still the parent's job (the close journal's
  ownership, attempt, pane and label checks) and still in the status the hub
  read, twice around its settle delay. A pane that changed hands, resumed work
  or has text in its composer is refused, never closed. When the node refused
  while the pane was still the parent's, the row moves to a new request id (up
  to five), so a race is not final; a pane that is gone or belongs to
  another job ends the row.

The close never removes the worktree (the successor may be using it) and never
touches the parent's hk task: the successor carries it. The parent's hk record
ends `lost` with `end_reason=superseded_by=<successor>` (written by the node's
settlement, like every hub close); that end reason is the only marker.
The owner lane hears one `info` lane.event, `[panewire] closed <parent> on
<host>: superseded by <successor>`, once the node proves the close settled.
When an explicit implementer successor request is accepted while the switch is
on, the hub arms it in `supersede_landings` (MySQL migration
`0018_supersede_landings.sql`) with the fence generation current at that
moment. The row becomes a pending intent **in the same transaction that makes
the spawn `succeeded`**, only if the fence has not moved: if that write fails,
the outcome is rolled back and recovered through the usual bound-request
reconciliation, so a landing is never committed without it. A request accepted
while the switch is off is never armed, and one armed before an off start never
becomes pending, so replaying an uncommitted outcome under an enabled hub
cannot give an off-period landing a close. The landing loop (its own goroutine, never the pool action
reconciler's) queues the row, retrying every minute, 50 intents per pass,
least recently tried first (the try is recorded before any probe), for 48
hours, until the row exists or the parent is definitively ineligible.

**The off switch is a durable fence** (consult-5195-002ed32a). A hub started
with `--supersede-close=false` advances `supersede_fence.generation` before it
accepts any work, and does not start if it cannot. Every landing intent and
close row carries the generation it was queued under; a later hub, enabled or
not, treats any of an older generation as cancelled for dispatch, without a
sweep having run and whatever the nodes did meanwhile. A cancelled row that
sent nothing ends. A cancelled row whose request was stored is
cancellation-only: its node is asked for status, a request that is `none` or
`registered` is released with the close-release tombstone, and only that
retires it, so an offline node leaves it pending across restarts; a request
the node already began closing is settled as usual. A cancelled row creates no
replacement request. An enabled start only reads the fence; while it is unreadable the hub
withholds supersede work and leaves it unchanged (it neither ends nor
cancels anything), and resumes once a read succeeds. Only an explicit off
start ends pending work. `--supersede-close=false` is refused at startup
whenever the hub would run without its inbox database (`--delivery-policy off`,
which never opens it, or an empty `--inbox-store` with no database URL): such a
start could not record the fence, and a later start on the same store would
resume what it meant to revoke. The fence lives in the hub's inbox database
(the one durable store every hub of this deployment shares), not in a separate
file. A retry of a refused close stays bound to the attempt the refused
request named, and refused and unknown requests share one retry chain: a
request that already has a live successor mints no other, and the chain has
five requests in all. A revoked request whose node reports no attempt at all
(its job directory expired) retires on that proof, since a close op for it can
only answer not-a-job. The one gap: a hub that dies between the node's result and the
spawn's `succeeded` commit commits neither the outcome nor the intent, and is
recovered like any other uncommitted landing.
Parents that an earlier hub
(#678) recorded as superseded in hk are not migrated: their requests carry no
`parent_job_explicit`, so under the explicit-only rule none of them is
eligible; close them by hand.

**Rolling back past this change.** A binary without the supersede fence
dispatches any `pending` `pool_actions` row, whatever its kind. Before such a
rollback, start the hub once with `--supersede-close=false`: that start ends
every `supersede_close` row that sent no close request, in the final `refused`
phase every binary ignores. A row that stored a close request is released by
the node through the new binary's reconciler; roll back only when
`SELECT id FROM pool_actions WHERE phase IN ('pending','guarded','settled') AND
data LIKE '%supersede_close%'` returns no row.

The earlier `job.task_link` event records `status: inherited` and
`takeover: pending`. After landing, `job.task_rebind` records the outcome:
`rebound` on confirmation, otherwise `inherited` with a reason and, when known,
`bound_job`. A confirmed takeover also writes `job.replaced` on the parent's
local ledger, when present. A refused or unconfirmed takeover leaves the spawn
landed and emits an `automation-failed` notice asking for a manual rebind check.
If the process stops after landing but before the takeover, the pending link
has no `job.task_rebind` event and the parent retains the task.

A confirmed rebind also moves the lane route, so the lane the task's findings
are addressed to follows the work instead of staying on the parent's pane. The
successor writes the task's routing lane (its `lane` on the hk task, else the
successor's own label) as a `takeover` of the parent job; the hub moves the one
row the parent's pane holds to the successor's pane, whatever that row is
named, and keeps its name. That is the one cross-machine node lane write: the
row leaves the parent's machine for the successor's. The successor therefore
keeps the predecessor's lane name; when its own label differs, that label gets
no route and direct lane events to it still reach the pane through the hub's
live-job fallback. `job.lane_registered` records the published row and the
`takeover_job`. A lane the parent's pane did not hold — a design task's lane,
for one — is refused; the successor registers its own label instead and
`job.lane_takeover_failed` records the refusal. `job.spawned` precedes both, so
a takeover spawn's receipt carries no `hub_lane`; the later
`job.lane_registered` supplies it, and a spawn that never registers is reported
by `LANE_UNREGISTERED` like any other. The rule is in
[r28-lanes-write.md](r28-lanes-write.md#take-a-predecessors-route-on-a-takeover).
A failed takeover is recorded and warned about, never returned: the spawn has
landed by then.

Automatic model selection (`spawn` with `-m` omitted or `-m auto`) reads the
live bench catalog from handoffkeep and pool status from the quota CLI, then
orders candidates under the versioned pool-order policy (`[local].pool_policy` or
`PANEWIRE_POOL_POLICY`, else the embedded copy): subscription pools at waste
risk first (see below), then other WASTE subscription pools, then the free
pool/model sets and the credit pools **together**, then ranked subscription
pools. A credit pool is a candidate in the free band: an omp credit rung ranks
beside the SWE-2 free rung, after waste and before ranked. Inside that band the
lowest catalog grade that satisfies the task wins, then the pool with the higher waste urgency — the unused projected share
(100 − projected) per hour until its longest account window's reset (7d,
monthly; sub-daily windows such as a 5h rate window never rank an account's
pool, they stay admission gates only). A pool whose longest window's reset can
be paced always ranks ahead of one whose cannot; unpaceable pools keep the
lower projected use at reset (the used percentage when it cannot be paced yet) —
then the smaller effort, then the catalog score. On a full tie inside the free
band a credit rung goes before a free rung: unspent credit is lost at expiry
and the free model is not. Among credit rungs, one with a dollar balance
outranks one without, ordered by dollars at risk per hour; a percent-only entry
keeps the remaining-percent-per-hour rule (below). A pool whose reading has no
account window (agy publishes only group windows) is paced, ranked and put at
waste risk on the group the rung draws from: `gemini` or `3p`, from the catalog
row's `group` or its model id. That group's longest window is used exactly as an
account window is, even when it is sub-daily — the gemini group publishes only a
5h window, and that window's reset is the one point where the rest of it is
lost. So one exhausted group blocks only its own rungs, a group whose window
projects unused quota at reset puts its rungs at waste risk, and a rung with no
group keeps the conservative rule: it is blocked and paced on the strictest
group (highest used share, then highest projection). The selection record names
the group as `waste_group`.

The pool-order policy is version `3`. A version `1` or `2` file supplied
through `[local].pool_policy`, `PANEWIRE_POOL_POLICY`, or `simulate --policy` is
refused with exit 70 and a migration error. To migrate, copy
`internal/fleet/pool-order.json`, retain any custom thresholds and free
model sets, and set `version` to `3`. The order is
`["waste", "free", "ranked"]`, and `credit_pools` includes both
`anthropic-api` and `openai-api`. A credit pool is not a band of its own:
version 3 puts it in the free band, and naming `credit` in `order` is refused.
The selection record keeps `tier: credit` on a credit rung (the pool class
inside that band) and lists the bands in `tiers`. Credit admission is unchanged
from version 2: credit no longer requires a balance observation, but its pool
class must remain readable.

The projection is pacelever's pace: for each account-scope bucket in the
quota status, used percentage ÷ elapsed share of its window, paced at the
status document's `generated_at`. For windows of a day or more, the elapsed
share has a floor of 5%, so 2% used in the first 5% projects to 40%.
A sub-daily bucket under 5% elapsed or any bucket past reset has no projection.
A pool's projection is its highest bucket's. Two policy keys use it, both
defaulting to 100:

| Key | Default | Meaning |
| --- | --- | --- |
| `waste_below_projected_pct` | `100` | A non-credit subscription pool projected (over its windows of a day or more) below this at reset is WASTE: the rest is lost at reset, so it is spent before credit and ranked pools. Without a projection the quota status `verdict.waste` flag decides. An explicit `0` disables projected waste. |
| `exclude_at_projected_pct` | `100` | A waste-risk pool projected at or above this over its windows of a day or more is dropped as `projected_exhaust`. A pool not at waste risk is never dropped on projection: it ranks behind credit instead (credit pacing, below). A free-tier rung is kept for admission instead and survives only when the gate's `gate_basis` is a free bucket (`free-bucket:…`); any other basis drops it as `projected_exhaust`. Must be above 0 and not below `waste_below_projected_pct`. An over-consumed reading (used above 100%) still projects, so it is excluded. |

A paid pool is at **waste risk** when the projected unused share of its
longest window (a day or more) at that window's reset — waste urgency ×
hours to reset, i.e. 100 − its projection — is at least
`waste_risk.min_unused_pct`, however far the reset is. Free seats and
`credit_pools` are never waste-risk: a credit pool is ordered by its balance
and expiry inside the free band (below), and a free seat by the free bucket.
A pool whose longest window cannot be paced is never at waste risk. If any
projecting window of the longest duration is under 5% elapsed, the pool is
also exempt regardless of projection, unless a standing announced reset is
under its line. Waste-risk subscription pools rank ahead of every band,
free and credit included, and
among themselves by waste urgency first (a pool resetting sooner with the
same unused share comes first), then grade fit, effort and score; every
other pool keeps the band order above. For a waste-risk pool sub-daily
windows (e.g. 5h) are used up rather than paced: they never contribute to
its `projected_exhaust` check and refuse it only when exhausted — used at
or above 100% (dropped as `window_exhausted`) or the quota gate's own
exhausted refusal. The same holds for every other subscription pool: only a
window already used up (a sub-daily window or the blocking share at or above
100%) drops it, and sub-daily windows never project. The quota gate itself never refuses on
pace (pacelever: "pace ranks and warns; it never denies"), so no gate flag
is passed.

**A pool at its admission cutoff ranks last (`at_admission_cutoff`).** Admission
refuses a pool once any of its windows reads at or above the pool's cutoff:
`[pools.<name>].cutoff` in the pacelever config, else 90 for `commandcode` and
for a `preserve` pool, else 99 (`admissionPolicy.cutoff`, the one function the
verdict and selection both read). Selection applies the same cutoff to a paid
pool's reading: a pool at or above it ranks behind every pool admission would
accept, before band, waste risk and grade, so a request is not held on a pool it
cannot be admitted to (2026-11-19: codex at 7d 99% ranked first for reviewers
while commandcode, agy and openai-api had room). The rows of such a pool carry
`at_admission_cutoff: true` and `admission_cutoff_pct` in the selection record
(`--explain`), and the rule text names the key. The pool is ranked, not dropped,
so when every candidate is at its cutoff the order is unchanged and no new "no
candidate" outcome appears; the admission gate still makes the final refusal on
fresh evidence. Free-tier rungs and `credit_pools` are not judged by a cutoff.
A commandcode account at its cutoff is still dropped outright as
`window_exhausted cutoff=<n>`. The hub's placement orders hosts for the chosen
account, not pools, so it needs no equivalent rule.

### Announced quota reset

A provider sometimes resets a window early and says so beforehand, and what is
spent before that time comes back. `panewire quota announced-reset set` tells
every host (decision 648); the entries are one handoffkeep document,
`ops/quota-announced-resets` (kind `note`, schema
`panewire.quota-announced-resets.v1`, newest 50 kept), not the quota store.

```sh
panewire quota announced-reset set --pool P --at RFC3339 --source TEXT --operator-message ID --by LANE [--account FP] [--json]
panewire quota announced-reset list [--json]
panewire quota announced-reset clear --pool P --reason TEXT --by LANE [--json]
```

`--by` is `operator-desk` or a design-session lane, and `--at` is in the future,
at most 48h ahead. An entry records, per account that host presence names, the
window, reset and used share of its longest window. `set` leaves out, and
prints, an account without a fresh account-scoped reading whose longest window
is a day or more and resets after `--at`. It refuses free and credit pools, a
pool with a standing entry (clear it first), a document it cannot read, and a
set with no eligible account. Group-scoped readings (`agy`) are not supported.

An entry stands for an account until the first of these:

- it is cleared;
- 4h have passed since `--at` (a reset can reach an account late);
- 48h have passed since it was set;
- the longest window's reset moved more than 1h later than recorded, or its
  used share fell by a point or more: the reset happened.

It does not apply to an account it has no record of, or whose longest window is
no longer the recorded one.

While it stands, ranking treats each window of a day or more that resets after
`--at` as resetting at `--at`, at least 1h from now. The recorded longest window
has a line from its used share at set time to 99% at `--at` (or its starting
share if higher). Above the line it projects to where its use since set time
leads by `--at`, at least 100%. So it ranks behind credit with a balance, is
ordered among the ranked pools by its overrun per hour to `--at`, and stays a
candidate. On or below the line it projects to its used
share and ranks as waste. Within the waste horizon a paid pool then counts as
at waste risk even below `waste_risk.min_unused_pct` left, and skips
`projected_exhaust`. If that window is the shortest it fits the job. Other
daily or longer windows reset early with their used share as projection.
A pool over the line also waits for the second pass of the host walk
([placement.md](placement.md)): on every host, with or without credit, it is
tried only when the first pass admitted nothing anywhere, together with the
pools paced behind credit, so it takes the work when no first-pass pool can. A
free rung of the pool draws on no paid window and stays in the first pass.
This rule only orders work. It never refuses or delays it, and running jobs
keep using the pool. Sub-daily windows and admission still use the measured
readings. A pool at its admission cutoff ranks last and a spent window still
drops it. `quota status` names the announced time beside the measured reset.
It and `plan` show the line and pace (`line_pct` and `pace`, `over` or `under`,
in `announced_reset` in JSON and the selection record). A missing
document changes nothing; one that cannot be read within 3s, or parsed, also
changes nothing and adds `announced_reset_unread` to the record's `degraded`.
A plan reads it once, and a long-lived process keeps a read for 60s.

| Key | Default | Meaning |
| --- | --- | --- |
| `waste_risk.min_unused_pct` | `20` | Minimum projected unused share (percent) of the longest window at its reset for a paid pool to be at waste risk. `0`–`100`. |
| `waste_risk.horizon_hours` | `0` | Optional: when above 0 the longest window must also reset within this many hours. `0` means no horizon limit. |

Both keys live in the pool-order policy under `"waste_risk": {...}`; absent
keys take the defaults, and `panewire simulate --policy`/`--policy-set` try
other values before the policy is changed.

**Ranked band: pools compete by their seat.** In the ranked band each pool
offers one seat for the task's grade: its lowest-grade eligible row that fits
(the lowest grade at or above the task's), unless the policy's `seats` names a
row for that pool and grade. Pools are then ordered by their seat's waste
urgency, the measure the waste, free and credit bands use, so the pool with the
most room goes first. A pool whose reset can be paced ranks ahead of one whose
cannot; ties keep the previous order (lowest grade, then effort and score). A
row above the task's grade is eligible, so a pool's higher-grade row can serve a
lower-grade task. The pool's other rows follow its seat.

`seats` is `{pool: {grade: "profile@effort"}}` (`"profile"` for a rung-less
row); `profile@effort` is the catalog row's profile and effort, the grade is
the task's. In every band, an eligible named row takes its pool's first place
among rows with the same ordering key, including headroom fit and admission
cutoff status. The other rows keep their relative order.
A pool without an eligible named row keeps its ordinary order. The embedded
default selects `omp-dsflash41@high` for Command Code's B and C tasks:

```json
"seats": {"commandcode": {"B": "omp-dsflash41@high", "C": "omp-dsflash41@high"}}
```

Command Code therefore takes a B or C task when its room beats the other ranked
pools', not unconditionally first. A pool whose lowest-fit row already is the
intended one (devin's `devin-ds41`) needs no entry. The `seats` map is edited in
`/etc/panewire/pool-order.json` on the hub like the other keys; a file that
omits it has no policy seats.

**Headroom for a known job length** (`plan --expected DURATION`, or the task's
`--expected` on spawn, e.g. `6h` or `2d`). After the band order and before
waste urgency, a subscription candidate whose shortest in-view window fits the
job ranks ahead of one that does not. Nothing is refused: the key only orders.
A window fits when its remaining share is at least `burn_pct_per_h × hours`,
or when its reset comes within half the job, so a window that resets mid-job
counts as room. Without an expected duration the key is off and the order is
unchanged. An unreadable task `--expected` value turns the key off on spawn
(degraded note `expected_unreadable`); `plan` rejects it with a usage error.

Burn rates come from `"burn": {"short_pct_per_h": 15, "long_pct_per_h": 2}` in
the pool-order policy. Windows of a day or less use the short rate, longer
windows the long rate, and a window of unknown length uses the short rate.
These are defaults: a pool's rate is measured when hk has observation history
for its accounts. The measurement reads `GET /v1/quota/accounts/{key}/observations`
for the pool's accounts over the last six hours and divides the used share's
rise by the hours that rise covers; a drop from one observation to the next is
a window reset, so neither the fall nor the span between those two points
counts. Rates are kept per window label (`5h`, `7d`), and the pool is the unit:
a pool that several harnesses draw on shares its accounts, so every harness
burns it at the one measured rate. A pool with no account, fewer than two
observations, less than an hour of counted coverage, or an unreadable answer
keeps the defaults above.

The selection record's `headroom` object says which rate was used:
`burn_source` is `measured` or `default`. A measured rate also carries
`burn_window`, the window label (`5h`) it came from; a default carries
`burn_reason`: `no_history`, `history_unreadable`, `too_few_points`,
`history_span_short`, `no_window_history` (the pool has rates, but not for this
candidate's window) or `window_unknown` (the candidate's window length is not
known). The measured rates are cached in
`~/.local/state/panewire/burn-history.json` for 15 minutes, so a spawn reads
that file instead of hk history; a failed read is cached the same way. A burn
rate only orders candidates — it never refuses or delays one. Waste-first and
host-first placement are not changed by this key.

Subscription candidates additionally need a readable `ok` nonstale spend
status. The named credit pools, `anthropic-api` and `openai-api`, remain
admissible without a balance observation. An operator pool class of `exclude`
refuses them. Their selection record carries `tier=credit`, with absent
balance values left unset.

An operator pool class of `exclude` on the `devin` pool does not refuse the
SWE-2 and SWE-2.1 free rungs (`devin-swe2`, `devin-swe2-medium`, `devin-swe2-max`,
`devin-swe2-flash`, `devin-swe2-flash-medium`, `devin-swe2-flash-max`,
`devin-swe21-medium`, `devin-swe21`, `devin-swe21-max`). They
draw on Devin's free-model bucket, not the pool, so they are judged on that
bucket exactly as when the pool is not excluded, both for `-m auto` and for a
pin. Every other devin rung, such as the paid `devin-ds41`, stays refused as
`pool excluded by policy`. The bucket cap `devin-free` is set separately, see
[placement](placement.md#pool-concurrency-cap).

A credit pool with a recorded balance and future expiry competes for work
inside the free band. With a dollar balance (`credit.remaining_usd`) its rank
there is the money at risk: the balance less the spend projected before expiry
(the burn rate times the hours to expiry). The burn rate is the fall in dollar
balance between the two latest credit entries of the pool, divided by the hours
between their `measured_at`; it is `0` when fewer than two entries record
dollars or the balance rose. `at_risk_usd = max(0, balance − projected spend)`
and `usd_urgency = at_risk_usd ÷ hours to expiry`. A credit pool is never
waste-risk: the waste band is subscription pools only, and a credit rung stays
in the free band with `tier: credit` and `waste_risk: false`. Among credit
pools a dollar balance outranks one without, ordered by `usd_urgency`. An entry
without dollars keeps the percentage rule (remaining percent per hour until
expiry), ranks after any credit that has dollars, and the plan logs
`credit_usd_missing pool=<pool>` once so it can be recorded:

```sh
panewire manual set --pool <pool> --credit-balance <usd> --credit-total <usd> --expires <YYYY-MM-DD>
```

`panewire manual set|list|clear` writes the same hk shared manual observation
pacelever writes. The command's JSON reply keeps the dollar fields; the shared
wire carries only the used percentage, so `credit_total_usd` supplies the
dollars on read. Keeping `remaining_usd`/`total_usd` in hk itself is hk 3418.
The entry is written under the pool's `[quota].accounts` fingerprint, so that
key is required before a credit can be recorded.

A credit pool is placeable on a host only through that host's presence record
for the pool's account. The node publishes presence once per presence interval
(10 minutes) when all three hold: `omp` is installed on the host, the pool's
class is not `exclude`, and the shared store carries an unexpired manual
`window=credit` entry for the pool's account. The key is the pool's
`[quota].accounts` fingerprint, else pacelever's `[quota.accounts]`, so the key
the pacelever era published still matches. `panewire quota status` shows the
class, the manual entry's state and the presence for each credit pool on a host
that publishes it. See [quota.md](quota.md#credit-pool-presence).

The selection record and the chosen `why` text carry `balance_usd`,
`burn_usd_per_h`, `at_risk_usd` and `usd_urgency`.

Its account-bound gate still decides admission. Credit without a recorded
balance or expiry stays in the free band (`tier: credit`) and the gate decides
it. A credit entry whose expiry has passed is dropped as `credit_expired`; an
entry with no expiry at all is left to the gate. `credit_final_days` is
deprecated, has no effect, and emits a warning when set.
`panewire plan --credit-at TIME` evaluates expiry at the supplied time.

A free-tier rung is dropped as `free_limit` while the devin account's
published free bucket reads `exhausted` with its reset still ahead. The bucket
is the shared reading's `free_bucket` (the hub's fleet state carries it too).
A devin pane that reports "Reached free model rate limit" writes this host's
`devin-free-limit.json` — the same record `panewire quota observe
devin-free-limit` writes — and the stop publishes it to the shared store at
once (`panewire quota refresh devin`): the record is merged over the current
reading, without spending a provider measurement, so every host's selection
drops the free rungs before the next placement rather than after the next
measurement. A SWE-2 free rung's short "Reached request rate limit" stop
writes the same record (hk 4644), with the short reset it shows. An unknown
reset holds for one hour. The rung returns on its own
once the reset passes. The quota gate refuses the same rung on the same
reading; selection drops it before the gate. A `quota_stop pool=devin-free`
replacement also carries `--exclude-pool devin-free`, which excludes the free
rungs (the reserved free-band key, not a catalog pool). A paid Devin weekly stop
(`quota_stop pool=devin`) is the mirror: it cools and excludes the paid band
alone (the reserved `devin-paid` key) until its reset, so the SWE-2 and SWE-2.1 free rungs
stay placeable while only the paid window is spent.

A subscription pool on pace to use its longest window ranks behind the free
band, credit with a recorded positive balance and future expiry included.
Sub-daily windows do not pace a pool, and exhausted windows still refuse it.

If the pool-status query fails, credit candidates are dropped as
`QUOTA_UNKNOWN` with reason `quota_unknown` and the selection records
`credit_pool_status_unavailable` in `degraded`. Healthy subscription candidates
remain eligible. Remote placement and executing-host admission recheck credit
pool classes and the selected login, then use the account-bound gate without
requesting a balance refresh.
The pool comes from the launch response, the selected account key, or the gate
receipt. Every supplied pool must agree; a different pool refuses with exit 70,
regardless of its class. The receipt may omit its pool when the launch or
account key already provides one. If all three omit it, admission refuses.
The resolved pool is passed to hub admission and the quota lease, with credit
class checks before execution. Account-bound receipts still require the exact
account key, v1 schema, approval flag, and exit status. Their `provider_id` is
optional when the account key provides the pool, and must match when present.

Every candidate needs fresh
host-presence evidence for its quota account on a spawn-eligible host and a
passing quota gate. For subscription pools, any unknown,
stale or degraded evidence drops the candidate — selection never guesses and
fails closed. Every catalog row's outcome (grade, gate, policy tier,
presence, quota or seat reason) is recorded on the `job.placement` event;
`--dry-run` prints the full record and emits nothing. Explicit `-m`/`--host`
overrides require `--override-reason`, which is recorded; escalation and
consult-only gates stay excluded unless `--allow-escalation` is given, and
quota admission still applies to overrides.

Selection records urgency. `spawn --urgency normal|urgent` sets it; when the
flag is omitted the bound hk task's `priority` is read from the existing task
precheck (priority 1 or 2 resolves to urgent, anything else or unreadable to
normal), and an explicit flag always wins. Urgency does not change the
order: the waste-risk override, the policy `order` and the grade-fit rule
apply to every task, and urgent work reaches a paid pool that is not at
waste risk when the free rung is refused or excluded. The `job.placement` selection
record carries `urgency`, `urgency_source` (`flag`, `task-priority` or
`default`), the `tiers` bands used (`waste>free>ranked` in version 3), a
one-line `decision`, the ordering
`rule` with both thresholds and the waste-risk rule, `waste_risk` (the
`horizon_hours`/`min_unused_pct` in force), `projected_pct` and `used_pct`
per candidate, `waste_risk` (`true`/`false`) on every candidate and
`unused_at_reset_pct` (its input) whenever the longest window could be
paced,
`waste_urgency`, `reset_hours` and `waste_order` (`usd`, `reset` or
`projected_fallback`) per ranked candidate, `pool_waste_urgency` and, on a ranked
pool's seat, `seat_source` (`lowest_fit` or `policy`),
`waste_group` (`gemini` or `3p`) on a candidate of a pool that publishes only
group windows,
`tier: credit` and the `credit` object (`balance_usd`, `burn_usd_per_h`,
`at_risk_usd`, `usd_urgency`, `days_left`, `balance_pct`, `expires_at`) on a
credit rung,
`free_limit` as the drop reason of a held free rung and `credit_expired` on an
entry past its expiry,
and on `chosen` its `tier`, `grade`, `waste_risk`, `waste_group`,
`projected_pct`, `waste_urgency`, `credit` and a one-line `why`;
`--dry-run` prints `urgency=<v> source=<s> tiers=<a>><b>...` before the full
record.

### The hub's pool order

For a hub-submitted spawn, the hub's own config names the pool-order file:
`[local].pool_policy`, then `PANEWIRE_POOL_POLICY`, then the built-in order, as
`panewire plan` on that host reads it. A named file that cannot be read refuses
the placement. To check which order a hub uses, read the line it logs at start:

| Line | Meaning |
|---|---|
| `hub pool order`, `source`, `differs_from_builtin` | The file's path, or `built-in pool order`, and the top-level keys whose values differ from the built-in order. |
| `hub pool order unusable; placements are refused until it is fixed`, `source`, `error` | The file is unreadable or invalid. The hub still starts. |

The hub reads the file again for every placement, so an edit applies without a
restart; the line shows the order as it was at start.

### Unused raise

When much of a weekly window is about to be lost, a stronger row of the same
account can use it at no extra cost. `unused_raise` names that row. It is off
unless the key is present, and the built-in order does not carry it.

```json
"unused_raise": [
  {"pool": "claude", "grades": ["A", "A+"], "row": "opus@medium",
   "min_unused_pct": 50, "horizon_hours": 24}
]
```

| Point | Rule |
|---|---|
| Entry | All five fields are required. The policy is refused for an invalid `pool` name, an empty `grades` or an unknown grade, a `row` that is not `profile@effort` with a known effort, `min_unused_pct` outside 0–100, `horizon_hours` not above 0, or two entries for one pool and grade. |
| Requests | An automatic (`-m auto`) choice for the `implementer` role whose task grade is in `grades`. A pinned profile or `--effort`, `--allow-escalation`, a ladder step, a work list, another routing role and `panewire resolve` are never raised. |
| Condition, per account | The named row is at waste risk, its unused share at reset is at least `min_unused_pct`, and its reset is at most `horizon_hours` away. An unread or stale reading never raises. |
| Effect | The named row, if it passed every other rule (catalog gate, presence, quota, caps, exclusions), moves to directly ahead of the first row of its own account in its band. No other candidate moves, so the order between accounts and pools stays. |
| Refused at admission | The next candidate is tried as usual, and a job on it is not marked. A raised row's quota exhaustion is not applied to the account's other rows. |
| Mark | Only when the chosen row is the named row and this rule moved it: `chosen.raised_from` holds `row` (the `profile@effort` that would have been first for the account), its `grade`, and the `unused_at_reset_pct` and `reset_hours` read. |
| Grade | The task's grade is unchanged in its title, receipts and result row. |

The mark appears in `plan --json`, `--dry-run`, `simulate` and the job's hk
selection. The placement record of a placed job carries it as its `reason`,
`raised from <profile@effort>: <n> % unused, reset in <h> h`, after the state
reason when there is one (`<state reason>; raised from ...`).

To turn it on, add the key to the pool-order policy file of the host that makes
the choice (the hub, for a hub-submitted spawn: [the hub's pool
order](#the-hubs-pool-order)); to turn it off, remove the key
or set it to `[]`. Try an entry first with
`panewire simulate --selection FILE --policy FILE`. A panewire without this key
warns about it and ignores it. `panewire reps compare` sets raised seats beside
the others (docs/reps.md, "Comparing seats").

### `panewire simulate`

`panewire simulate --selection FILE [--now RFC3339] [--policy FILE]
[--policy-set key=value] ... [--set
pool:used=N,reset=RFC3339|+Nh[,window=D][,projected=N]] ...` replays the
selection ranking on a recorded input and prints the decision record
(`mode: "simulate"`). It is hermetic: no quota reads, no gate calls, no
spawn, no job writes. The input file is a minimal JSON document — or a
`job.placement` event whose `payload.selection` carries the same fields:

```json
{
  "now": "2026-10-31T07:24:00Z",
  "grade": "A",
  "role": "implementer",
  "effort": "",
  "allow_escalation": false,
  "credit_pools": ["anthropic-api"],
  "pools": [
    {"id": "claude", "status": "ok", "class": "spend", "waste": true,
     "used_pct": 31, "projected_pct": 31.8,
     "resets_at": "2026-10-31T16:48:00Z", "window": "7d"},
    {"id": "anthropic-api", "class": "credit", "credit_left_pct": 80}
  ],
  "candidates": [
    {"profile": "sonnet", "seat": "sonnet", "effort": "high", "grade": "A",
     "pool": "claude", "gate": "default", "model_id": "m",
     "free": false, "free_limit": false, "score": 90}
  ]
}
```

`--now` wins over the document's `now`, which wins over the clock. A pool's
projection is `projected_pct` when given, else pacelever's pace over
`used_pct`/`window`/`resets_at` (or `reset_hours` relative to now); waste
urgency is (100 − projected) ÷ hours-to-reset of the longest window of a
day or more (sub-daily windows never rank), and pools without a readable
reset rank by projected order. `credit_left_pct` records a credit pool's
balance left (percent of its total); `resets_at` or `reset_hours` supplies its
expiry for urgency ranking. Without either value the credit rung still ranks in
the free band, with no expiry signal. A pool with `class: credit` is in the
free band, and the record's `tier` for its rung is `credit`. `free` marks a free-tier rung; `free_limit`
records an observed free limit — the only exclusion a free rung honors, so a
shared pool's `used_pct` or projection never drops it. `--set` (repeatable)
overrides or creates a pool and repaces it: `used` and `projected` are
percentages, `reset` an RFC3339 instant or `+Nh`/`+Nd` relative to now, and
`window` a quota duration (the entry's own window, else 7d). Candidates are
the catalog row fields plus `seat`; a recorded `job.placement` selection's
`candidates` decode directly, and when the input is the recorded
`payload.selection` record itself the request comes from its `requested`
(`at` is now), fields beyond the candidate schema are ignored, and the pool
table is rebuilt from the candidate rows' `used_pct`/`projected_pct` — with
no recorded reset those pools rank by the projected fallback until `--set
pool:reset=…` supplies one.

A pool's `resets_at` must be an RFC3339 instant or `+Nh`/`+Nd`, and a
non-empty `window` a quota duration; anything else fails with exit 70
instead of silently ranking by the projected fallback. A sub-daily `window`
is a short window (it gates a waste-risk pool only when `used_pct` reaches
100); any other window is the pool's longest.

`--policy FILE` loads the pool-order policy for this run instead of
`[local].pool_policy`/`PANEWIRE_POOL_POLICY`. `--policy-set key=value`
(repeatable, applied after `--policy`) overrides one threshold:
`waste_risk.horizon_hours`, `waste_risk.min_unused_pct`,
`waste_below_projected_pct` or `exclude_at_projected_pct`. A malformed
term or unknown key exits 2; a value the policy rejects exits 70. The record
carries `policy_file` and `policy_overrides`.

### `panewire plan`

`panewire plan [--grade G] --t T0..T3 [--role R] [--work NAME] [--tags a,b] [--effort E]
[--urgency normal|urgent] [--exclude-host a,b] [--exclude-pool P,P] [--author-family F]
[--allow-escalation] [--json]` answers "right now, which host and which
model would a spawn get" without a task or brief. It is live and read-only:
it runs the spawn's selection core with catalog, account observations,
presence, and account-bound gates. Worker roles use `--grade` instead of a
task title. Consult takes an optional `--grade` that sets its floor (see
[Consult](#consult)); absent, the floor is `S+`. Selection then walks the same placement plan for the chosen seat — the local launch
resolution, seat check and gate for this host, the shared-account quota
gate for each remote host — and stops at the first host that admits it. It
never spawns, wakes a host, claims a local job, writes an hk task or job
record or emits a job event; a stale remote account is measured on its
host with `panewire quota refresh` when its pool has a native source. Other
pools are unmeasurable. Remote-only spawn
checks (repository mapping, the remote seat check) are not run.

The text output is `plan …` (request), `chosen host=… seat=…@… model=…
pool=… grade=… tier=… waste_risk=…`, one `runner-up …` line per other ranked
rung in rank order, one `dropped …@… pool=… reason=…` line per filtered
rung, one `host NAME outcome=…` line per placement candidate (`would_spawn`,
`quota_refused`, `missing_tags:…`, `probe_failed:…`, `not_tried`, …), `would_wake [...]` when
only a host a spawn would wake remains, and `result refused exit=N: …` on
failure. `--json` prints `{"mode": "plan", "selection": {...},
"placement": {...}, "chosen": {"host", "seat", "model_id", "effort",
"pool", "tier", "grade", "waste_risk"}}` (plus `error`), where `selection`
is the spawn selection record with `mode: "plan"` and `placement` the
placement record.

| Exit | Meaning |
| --- | --- |
| 0 | A host and model were found. |
| 2 | Usage: missing or invalid `--grade`/`--t`/`--role`/`--urgency`/tags, or `--author-family` without `--role reviewer` (or the reverse; consult takes it optionally). |
| 70 | Configuration, unreadable catalog or policy. |
| 77 | No catalog rung was admitted. |
| 80 | Local spawning is disabled and no remote host admitted the seat. |
| 81 | No host admitted the seat; hosts a spawn would wake are listed. |
| 86 / 87 | `QUOTA_EXHAUSTED`: all eligible accounts are measured exhausted (`wait` / `escalate`); see "Role routing". |
| 88 | `AUTH_UNAVAILABLE`: no usable account binding. |
| 89 | `QUOTA_UNKNOWN`: unknown quota after a bounded refresh. |

A local launch or gate refusal keeps its own code, as in `spawn`. Plan
applies role routing like `spawn`; its text output adds a `routing role=…
version=… policy_source=…` line.

## Role routing

`policy/model-routing` supplies the v1 role allowlists. Selection filters
profiles by role, retirement, gate, seat, family, and launch effort before
applying the `policy/quota-stop` order. `spawn`, `plan`, and `resolve` enforce
this boundary. An explicit `-m PROFILE` requires `--override-reason`, but
that reason overrides placement only. A retired or role-ineligible profile
is refused before placement.

A catalog row that names no effort is the profile's default rung, and
admission resolves its effort from the profile's lowest ordinary named rung.
When the profile has no live named rung admission keeps eligible — an unrated
rung counts only for `consult` or `builder`, or when the request arms it with
E6 — there is nothing to resolve, so selection drops the row as
`no_launch_effort` and tries the next candidate instead of failing the whole
plan on it (hk 4605). A profile named explicitly (`spawn -m`) still takes the
catalog's own refusal, `catalog row has no launch effort`.

### Work seats

For automatic implementer selection, put `(work drawing)` anywhere in the
task title alongside `(grade A, T1)`. Each automatic spawn, replacement or
respawn reads the title. The markers can appear in either order and match
case-insensitively. Names normalize to lowercase and must match
`[a-z][a-z0-9-]{1,31}`. Malformed marks are ignored. Different names in one
title cancel the mark and add `work_marker_ambiguous` to the degraded notes.
Reviewers, consults, explicit model choices, resolve and ladder steps ignore
the mark. Use `panewire plan --grade A --t T1 --work drawing` to preview it.
Only the implementer role accepts `--work`, and only on `plan`.

The optional `work` object in the v1 JSON block of `policy/model-routing`
maps each lowercase name to an object with `seats` and `on_unavailable`.
Change a list only on a recorded operator decision. The usual routing cache
includes these entries. Each seat must be a unique `profile@effort` with a
canonical catalog profile and a known effort. Invalid names, malformed or
repeated seats and unknown `on_unavailable` values invalidate the document.
`on_unavailable` is `wait`, `grade` or the name of another entry of `work`.
`wait` and `grade` are always those two words, so no entry may be named either.
A named entry must exist, have at least one seat and have an `on_unavailable`
that is empty, `wait` or `grade`: one hop, with no chain or self reference.
A binary that predates named entries rejects a document whose `on_unavailable`
names one, so enter such a value only after every host runs a version that
accepts it.
Selection checks profiles against the seat policy and permits one seat per
harness (`Kind`). An unknown profile, launch alias or repeated harness
discards the whole list with a warning and `work_seats_invalid`. Missing,
empty and discarded lists use ordinary grade selection.

A valid nonempty list filters catalog rows after role and grade checks and
before gate and effort checks (`not_work_seat`). Task grade stays a floor.
While a list is active, a listed rung whose catalog gate is `escalation` passes
the gate check without `--allow-escalation`; a seat with its own gate name or
of kind `agy` stays `gate_class`, because the launch check refuses it, and
`consult_only` and unknown gates stay closed.
Host order, readiness, the other gates, effort, quota, cooling, caps and
admission cutoffs still apply. Within a host, tier, waste risk, credit pacing, headroom
and quota room decide among seats regardless of their grades or list order.

If no listed seat is admitted, `wait` (the default) returns the normal
selection refusal and exit code. `grade` retries once using ordinary grade
selection, where an escalation rung is closed again. An entry name runs
selection once more with that entry's seats and the same request, exclusions
included, and then follows that entry's own `wait` or `grade`. If the named
entry's seats are discarded, the first list's refusal stands as with `wait`,
with `work_seats_invalid`. A pending quota refresh waits under every setting.
The selection record's `work` object and the plan's work line show the name,
seats, policy and whether the list was used. When a named entry gave the seats,
they add `next` with its name, and the seats and policy shown are that entry's.
The record adds `fallback: true` on a grade retry.

### Role names

A role has one name on every surface — `spawn --role`, the routing table, the
host `roles` list, the job claim, the `job.spawned` receipt and the reservation
key `<task>:<role>`: `implementer`, `reviewer` and `consult` (consult is
operator-only through the hub). `builder` stays the claim role of a job that
reports to a parent lane. `verifier` and `judge` are resolve-only roles.
`worker`, `tester`, `counsel` and `captain` are not roles, and no flag, config
value or record maps them: `spawn --role worker` exits 2, a host `roles` list
that names one is a config error, and `--builder-family` and `--routing-role`
are unknown flags (`--author-family` replaces the first; a spawn's `--role` is
its routing role). The hub, every node and every sender move to the new names
in one rollout: a job claimed or reserved under an old name is not matched by
new code, and a node or hub on the other side of the rename refuses or blanks
the new or old role. Roll out with no live job, no held reservation and no
pending spawn: drain first, then upgrade the hub and every node together.
There is no mixed-version window (decision 208).

### Consult

`--role consult` routes as routing role `consult`. It admits only `opus` and `fable` through `claude`, or
`codex-sol` and `codex-astra` through `codex`. OMP also admits the exact model
selectors `anthropic/claude-opus-5-5`, `anthropic/claude-fable-5-2`,
`openai/gpt-6.1-sol`, and `openai/gpt-6-astra`. The Fable 5.1 selector
`anthropic/claude-fable-5-1` is still accepted as the rollback path.
The shipped `omp-opus` and `omp-sol` profiles qualify. `omp-sonnet` and
`omp-terra61`, `omp-haiku`, and `omp-luna` cannot consult. An `agy` or `pi` seat running an
Anthropic model is ineligible. These constraints also apply to a wildcard
in the v1 table and to explicit profiles.

The routing table's profile allowlist still applies. OMP profiles must be
listed by name or covered by `"*"`. Catalog and launch model IDs are checked,
so a top-profile name cannot admit a non-top OMP model.

Consult grade is a floor on the rung, not the seat grade. The floor is one grade above the asker's task grade, capped at `SS`. A consult without a task grade takes `S+`. `plan --role consult`, `resolve --role consult`, and `spawn --role consult` accept `--grade C|B|A|A+|S|S+|SS` as the asker grade; an empty or unknown value exits 2 and names the accepted grades.

Within the floor:

- A rung graded `unrated` is never chosen and never asks its quota gate (`grade_unrated`).
- A row is dropped (`grade_insufficient`) when the rung it launches at is below the floor. That rung is the row's own effort; a rung-less row launches at its profile's default effort.
- `--author-family F` on `plan` or `resolve` names the asker's family. A known family is excluded from consult selection regardless of `roles.consult.family_rule`; pool order and quota gates choose among other families. If no other-family seat at the floor is admitted, consult selection retries with family `F` and stamps `fallback=same_family_no_other_admitted`. An explicit `--exclude-family` remains a hard exclusion. With no `--author-family`, `resolve` and `spawn` (without `--parent-job`) take the family of the job the caller runs in (`ARBITER_JOB`), the same family `--parent-job` would give. A job that cannot be read refuses rather than selecting with no family. With no family at all, nothing is excluded and the stamp records `unknown`.
- If no rung passes at the floor but a below-floor rung passes every other rule, consult retries once at the asker's own grade and stamps `fallback: no_rung_at_floor`. A below-floor rung on a cooling pool counts as such a rung. Unrated, absent-rung, and family-excluded rungs never trigger the retry. A session without a task grade never retries.

The selection record carries a `consult` object with `asker_grade`, `asker_family`, `grade_source` (`flag`, `task`, or `without_task`), `floor`, `used_floor`, and `fallback`. `resolve --role consult` prints `floor=<G>` on its text line.

A hub-planned consult pins the seat its planner selected, so selection never
runs where that job's record is written. The planner sends the stamp it
selected with as `--consult-stamp`, accepted only with a pinned `--role
consult`; the job and the hub's placement trace state it as the same `consult`
object an auto-selected consult records (hk 4875). A node that predates the
flag gets the spawn without it (`consult_stamp_v1`, see
[hub-spawn-operations.md](hub-spawn-operations.md#time-limit)). A stamp value
the wire rule cannot carry (an asker family longer than 64 bytes or one with a
control character) is not sent: the consult still runs and its record lacks the
stamp.

`resolve` defaults non-consult roles other than reviewer and judge to grade `C`.
Reviewer and judge require an explicit grade. Other `plan` roles require a grade.

### Role effort for consult

A consult never runs above its role's `effort` (`high` in the
current table) unless the request passes `--allow-escalation`. This rule
applies the same way to `spawn -m auto`, `plan`, and `resolve`.
It does not use task grade. Other roles keep grade-driven selection and
today's ordering.

- A catalog rung above the role effort is not a candidate. Its row records
  `above_role_effort`.
- Suppose the family's role-effort rung is not placed. The seat rules drop
  it, its gate refuses it, or the catalog has no such rung. For example,
  `codex-sol@high` is an unplaced E6 seat and its gate refuses
  `e6_arm_required`. Then panewire skips that family's higher rungs with
  `role_effort_unplaced`. Selection falls through to the next family at the
  role effort, for example `opus@high`. It does not climb to
  `codex-sol@max`. The `routing.skipped` list names each skipped family,
  the role effort, and the cause.
- With `--allow-escalation`, a higher rung is a candidate again and ranks
  by the usual pool order. If one is chosen, `routing.escalation` records
  the profile, `role_effort`, `chosen_effort`, `by: allow_escalation`, and
  the cause from the family's role-effort rung. `resolve` then prints
  `effort=<chosen rung>` instead of the role effort.
- An explicit `--effort` above the role effort also needs
  `--allow-escalation`.

#### Per-family role effort (`family_effort`)

`roles.consult.family_effort` maps a
profile name to the role effort that family leads at, in place of the
role's `effort`. The current table carries `{"codex-sol": "xhigh"}`.

- For a mapped family, the mapped rung is the role-effort rung. Every rule
  above applies to it: rungs above it are `above_role_effort`, and if it is
  unplaced the family is skipped `role_effort_unplaced` with
  `role_effort` set to the mapped effort.
- The entry is the operator's explicit opt-in for that exact rung. panewire
  admits it even when its catalog gate is `escalation`. Without `--allow-escalation`, other escalation rungs stay
  `gate_class`, and rungs above the mapped one stay excluded.
  With `family_effort` `codex-sol=xhigh`, a consult admits `codex-sol@xhigh`
  (gate `escalation`). It still drops `codex-sol@max` as
  `above_role_effort`.
- The floor applies to the mapped rung too. If the catalog grades that rung
  below the asker's floor (for example `codex-sol@xhigh` graded `S` for an
  `S+` asker), it is dropped `grade_insufficient`, and its family's `max`
  rung is `role_effort_unplaced` with that cause. The choice is then
  `role_no_candidate` (exit 77) unless `--allow-escalation` admits
  `codex-sol@max`. panewire does not move the cap above `family_effort`
  for the floor.
- Family rule: a key matches a catalog row whose profile is the key. A key
  that names a top profile also matches an OMP row whose catalog model is
  that profile's top model. `omp-sol` runs `openai/gpt-6.1-sol`, so a
  `codex-sol` entry also sets the `omp-sol` role effort. Likewise, an
  `opus` entry covers `omp-opus`. If the map
  names both the profile and its top profile, the profile's own entry wins.
  An `omp-sol` key applies to `omp-sol` only, never to `codex-sol`.
  The role's `allowed` list still decides whether `omp-sol` is a
  candidate at all.
- The selection record's `routing.family_effort` carries the policy map.
  When the chosen rung's role effort came from it,
  `routing.family_effort_chosen` records `profile`, `key`, `effort` and
  `gate`, and text `plan` prints
  `family_effort <key>=<effort> chosen=<profile>@<effort> gate=<gate>`.
  Such a rung is not an escalation, so `routing.escalation` is absent.
  `resolve` prints `effort=<mapped rung>`.

The document remains v1. panewire reads no `lead` entry: a `consult` entry
is required, and a `lead` entry left in the table is ignored. Consult always
waits on exhaustion and never downgrades. The seat role cannot override its
routing role to obtain weaker eligibility.

### The v1 table

panewire reads the first fenced `json` block of `policy/model-routing`.
`version` must be `1`. `roles.R.allowed` lists catalog profile names, or
`"*"`. The table also supplies `effort`, `on_exhaustion`, `downgrade_to`,
`family_rule`, `fixed`, and, on consult, `family_effort`. A role may also set
`min_effort` (one of the effort ranks): selection drops a rung below it as
`below_role_min_effort`, and the routing stamp records it. Unknown
fields are ignored. Duplicate keys, invalid exhaustion modes, and role maps
naming absent roles are refused. A `family_effort` entry is refused with
`family_effort_invalid` in three cases: it sits on a role other than
consult, its key is neither a top profile nor a profile the role
allows (any profile ID when the role allows `"*"`), or its effort is not
one of `low`, `medium`, `high`, `xhigh`, `max`, or `ultra`.
This PR does not parse the proposed v2 schema.

`roles.reviewer.family_rule` sets how a reviewer relates to the author's
family (operator decision 462, hk 5897). `roles.consult.family_rule` takes
the same values with the same semantics for a consult and the asker's family
(decision 467, hk 5917): unset means `prefer_other`, so a consult seat of the
asker's own family is chosen when it has the most room, `not_author` is the
rollback drop, and one helper (`routing.sameFamilyOK`) serves both roles. An
explicit `--exclude-family` stays a hard drop under either rule, and judge
keeps its hard drop. Unset and `"prefer_other"` mean the
same: a seat of the author's family stays a candidate, and family is only a
tie-break key in the selection comparator (`compareCands`), after band and
quota room, so an equal-room pair picks the other family and a same-family
seat with more room still wins. An author family that cannot be read is "no
preference": the seat is not dropped and the record's `degraded` list names
`author_family_unreadable`. `"not_author"` is the hard drop kept for
rollback: a same-family seat drops as `family_excluded`, and an unreadable
author family drops every seat as `author_family_unreadable`. Any other
value on the reviewer role is refused as a config error naming
`family_rule`; other roles' values (`judge`: `not_parent`) are not read. The
same refusal applies to an unknown `roles.consult.family_rule`.
A spawn applies the same rule when it checks the seat. The launch receipt
still records the seat's `family` on every pass, so a same-family review stays
visible to whatever compares it with the author's family.

A spawn role is its routing role: `--role implementer`, `reviewer` and
`consult` route as `implementer`, `reviewer` and `consult`. The table's
`panewire_role_map` (and its pre-#155 name `runtug_role_map`) is not read, so
a table that still publishes one parses and the map changes nothing.
`verifier` and `judge` are resolve-only: `panewire resolve --role verifier|judge`
selects them, and no spawn takes them. A spawn takes no `--routing-role`.

A valid document is cached atomically at
`$XDG_STATE_HOME/panewire/model-routing.json`, or
`~/.local/state/panewire/model-routing.json`. If hk is unreachable or
unreadable, a usable cache supplies `policy_source=cache@v<N>`.
Without either source, consult and verifier return
`POLICY_UNAVAILABLE`. The existing v1 fallback for other roles uses
`builtin_default`.

### Accounts and placement

Selection enumerates each eligible profile and effort's current account
bindings on eligible hosts. It groups the same opaque account key across
hosts before applying quota policy. Two logins to one account supply one
quota. Provider-level status never exhausts an unrelated account.

Each account's shared observation supplies its projection, waste risk, and
quota ranking. Unknown observations receive one bounded refresh per account
for the selection round. A transport or host-tool failure can move that
refresh to another holder within the same deadline. A completed measurement
ends the refresh operation. Local preference only reorders holders already
eligible for that binding; it never adds an excluded, disabled, pinned-away,
or capability-ineligible host. If the observation remains unknown, selection
cannot call it exhausted. The exact profile's account-bound gate remains
the final check, including model and free buckets. A host-scoped gate failure
tries the next holder of that account. An account-scoped quota refusal ends
that account attempt without retrying the same quota on another host. Local
judgments retain `source=local` and the selected account key.

Admission is host-first. Hosts that fit the work — required `--tags`
declared, role and grade accepted, not excluded, awake or wakeable — are
ranked: awake hosts under the load threshold, then awake hosts without a load
reading, then awake hosts at or over it (the local `max_load_ratio` guard or
`placement.load_threshold`), then sleepers; inside a bucket by the hub score
(free capacity weighted by host power) when every ranked host has one, else
by load, then configuration order. On each ranked host the ranked account
candidates present there are judged in the pool order above, through the
unchanged quota gate, and the first admitted (host, account) pair wins. An
account-scoped refusal holds on every host, so that candidate is not judged
again; a host-scoped failure only skips the host, and a host a refresh could
not reach is skipped for the round. A host whose present accounts are all
refused is skipped, not fatal. The selection record's `hosts` list explains
each host: `caps`, `caps_match`, `missing_caps`, `load_ratio`, `score`,
`over_threshold`, `rank`, each `tried` account and rung with its `result`
(`admitted`, `refused`, `skipped`) and `reason`, and the host `outcome`
(`chosen`, `all_refused`, `no_candidate_present`, `not_tried`, or why the
host does not fit: `missing_caps:…`, `probe_failed:…` (a declared capability whose [capability probe](placement.md#capability-probes) failed), `role_not_accepted:…`,
`grade_not_accepted:…`, `excluded`, `disconnected`). When no host declares a
required capability, the `NO_ELIGIBLE_HOST` refusal names it (`no host
declares cap unity`).

After choosing an account, placement considers only hosts holding it, and
tries the host selection admitted it on first among hosts in the same load
bucket. The
executing host checks the current binding again before launch. An explicit
`--host` limits the eligible accounts. A refusal names that restriction and
does not claim fleet exhaustion. Exhausted Claude accounts do not prevent
selection of an eligible Codex consult, and exhausted Codex accounts do not
prevent selection of an eligible Claude consult.

### Fleet state

Nodes publish the quota readings they measure and their host load to the
panewire hub (panewire `docs/fleet-state.md`). Placement and the quota gate
read the hub's snapshot (`GET /v1/state`, with the `[hub]` operator
credential) once per run, and read it again once it is older than 15 seconds.
With a fresh hub value panewire does not measure on the spawn path.

A hub quota reading is used when both of these hold:

1. **Its publisher is alive.** The publisher's latest heartbeat says
   connected and is at most `state_publisher_ttl_s` (90 s) older than the
   snapshot.
2. **The reading is fresh.** Its `measured_at` is within `[quota]`
   `fresh_ttl_s` of now, the same rule as the shared cache.

When several hosts publish the same account key, the freshest alive reading
wins. The hub host list replaces `panewire place` only when every placement
host is connected with an alive publisher. A sleeping host sends placement back
to `panewire place`, because that call also triggers the hub's wake-on-spill.

Otherwise panewire falls back to the direct path: `panewire place`, the shared
quota cache, and the on-target native quota refresh when that reading is stale.
It never falls back silently. The placement record, and the selection record
inside it, carry a `state` object:

```json
"state": {
  "hosts": {"source": "hub"},
  "quota": {"claude:0123456789abcdef": {"source": "direct", "reason": "publisher_dead"}}
}
```

Each `quota_gate` judgment also carries its own `state`. The reasons are
`hub_state_off`, `hub_unavailable`, `hub_absent` (no value for the key),
`publisher_dead`, `hub_stale` (alive, but past the TTL) and `hub_incomplete`.

Rollout order is hub, then nodes, then panewire. To roll back panewire alone, set
`[hub] state = "off"`.

### Outcomes

Every selection returns an `outcome_code`. Success is `ADMITTED`.
When no candidate is admitted, the codes are distinct:

| Outcome | Exit | Meaning |
| --- | --- | --- |
| `QUOTA_EXHAUSTED` | 86 or 87 | Every eligible account is measured exhausted. Exit 86 retains wait semantics; exit 87 retains escalation semantics. |
| `QUOTA_UNKNOWN` | 89 | At least one eligible account remains unknown after a bounded refresh. |
| `AUTH_UNAVAILABLE` | 88 | Eligible hosts have no usable current account binding. |
| `NO_ELIGIBLE_HOST` | 81 | Host, tag, capability, connectivity, exclusion, or transport constraints leave no eligible host. |
| `POLICY_UNAVAILABLE` | 70 | Required policy, catalog evidence, or gate-tool configuration is unavailable. |
| `NO_ROLE_CANDIDATE` | 77 | No active profile passes the role and static admission constraints. |

Exhaustion ranges over actual eligible account bindings. If every bound
account is measured exhausted, another profile with no login or capable
host does not mask QUOTA_EXHAUSTED. Unknown quota or an authentication,
transport, or policy failure on a bound account still prevents that claim.
If no account is bound, missing-login or missing-host outcomes apply. An exhausted v1 role with `on_exhaustion=downgrade_to` retries
once using only its listed profiles and records `downgraded_from`.
Consult never takes this path. Exit 86 reports a refusal, not a
scheduled retry.

Account-bound gate refusals validate the same schema, account, pool, and
process/receipt result as successful gates. Recognized `outcome_code`,
`reason_code`, or machine refusal flags determine their category. Diagnostic
prose never determines exhaustion. An ambiguous or unreadable exit-3 receipt
remains `QUOTA_UNKNOWN`, even when `used_pct` is present. This includes prose,
invalid JSON, missing or inconsistent identity/result fields, unsupported
schemas, and conflicting refusal codes. Selection refreshes that account once
within its bounded deadline, then reports `QUOTA_UNKNOWN` if evidence remains
unknown. An invalid success receipt or an actual non-3 configuration failure
remains `POLICY_UNAVAILABLE`. Publishing stable typed reason codes from
pacelever is tracked separately as hk 2477.

Legacy `QuotaGate` adapters can use raw gate exit 3 for quota-blocked
compatibility. That interpretation is attached only at the gate boundary;
a refresh process returning 3 is an infrastructure error, not measured
exhaustion. Adapters with broader exit-3 meanings must provide a typed
refusal.

### Record and resolve

`plan --json`, `resolve --json`, and the durable
`job.placement.selection` record carry `routing_role`, `account_key`,
`host`, and `outcome_code`. `account_key` contains only the opaque quota
key. Account candidates and gate attempts retain their individual evidence.
The nested `routing` object carries `routing_version`, `policy_source`,
the allowlist, and the exhaustion rule. The hk job metadata schema is
unchanged.

`panewire resolve --role consult|implementer|verifier|reviewer|judge
[--grade G] [--t T0..T3] [--author-family F] [--harness KIND] [--allow-escalation] [--json]` runs the same
selection core without a launch or job write. `--t` defaults to `T0`.
Reviewer and judge require `--author-family`; a reviewer excludes that family only under `family_rule` `not_author`, and otherwise ranks it last on a tie (see the v1 table above).
Reviewer and judge also require `--grade`: resolve is called by the session
that makes the subagent call, so that caller supplies the work's grade instead
of silently selecting a reviewer at the generic `C` default. Text output names
`grade_source` and `t_source` as `default` or `flag`; a consult without a task
grade reports `grade_source=without_task`.
The result names the account and host selected now; it is not a reservation.
The text answer ends with `profile=<profile> effort=<effort>`.
`effort` is the role's starting effort, or the selected rung's when absent.
For a consult rung chosen above the role effort with
`--allow-escalation`, `effort` is the chosen rung's.

`--harness omp` restricts selection to OMP seats before quota ordering. For
`--role implementer`, an OMP choice also returns
`omp_agent` when a user agent's frontmatter `model:` exactly matches the
selected `model_id`. Panewire reads only the frontmatter of regular Markdown
files in `~/.omp/agent/agents/`, in filename order. The first matching agent's
`name:` supplies the hint. Missing or malformed frontmatter leaves the JSON
field absent. Text output appends `omp_agent=<name>` when available.

`plan` also prints the remote-spawn preflight (below) of every remote host it
evaluated, as `preflight host=NAME ok=… reasons=…` lines and, with `--json`, a
`preflight` array. It is informational and never changes the plan's exit status.

### `panewire preflight`

`panewire preflight [--host NAME] [--pool P] [--json]` answers "would a remote
spawn to this host work" before one is tried. Six remote-spawn failures each
needed their own fix; the preflight reports all of them per host, each with a
named reason. It is read-only: it reads the hub host list, hk presence and the
shared observation, and makes one SSH probe per host that tests two paths,
reads one boolean from the remote `hosts.toml` and asks `panewire` and `panewire`
for their versions. It never prints a URL or a file's contents, and writes no
task, job or event. The whole run is bounded by a 90-second budget; a probe
that does not answer in time reports its checks failed (`probe_failed_rcN`)
rather than holding the command.

| Check | Fails with | Meaning |
| --- | --- | --- |
| `hub_acceptance` | `hub_unavailable`, `not_listed`, `not_accepting`, `disconnected` | The hub lists the host, it is connected and not `not_accepting`; the detail carries the hub's reason string. |
| `quota_observation` | `POOL:no_usable_presence`, `POOL:degraded`, `POOL:not_observed`, `POOL:stale`, `presence_unavailable` | Per pool the host's presence names (or `--pool`), the shared observation of its account exists and is no older than `fresh_ttl_s`; the detail shows `age=` against `fresh_ttl=`. |
| `quota_transport` | `hk_url_unset`, `hk_url_invalid`, `plaintext_non_tailnet`, `plaintext_tailnet_not_allowed`, `remote_config_missing` | With an `https` hk URL nothing is needed. A plain-`http` tailnet URL needs `[quota] allow_plaintext_tailnet = true` in the remote `hosts.toml`. |
| `hub_load` | `load_unknown`, `memory_pressure`, `load_over_threshold` | The hub has a load reading for the host (its metrics source lists it), reports no memory, swap or pressure reason, and the load is under `placement.load_threshold`. The memory match is on the hub's reason string and is a heuristic. |
| `review_config` | `absent` | `~/.config/mergewake/config.yaml` exists on the host (existence only; the file is not read). |
| `version_skew` | `panewire_skew`, `panewire_skew`, `panewire_missing`, `panewire_missing`, `*_local_unknown` | `panewire --version` and `panewire --version` on the host equal this machine's. |

A host that cannot run the probe (`unreachable`, `via_hub_unsupported`,
`invalid_ssh_target`, `probe_failed_rcN`) fails the checks that need it
(`quota_transport` when the URL is plain http, `review_config`,
`version_skew`).

The text output is one `preflight host=NAME ok=… [reasons=check:reason,…]`
line and one indented `check NAME ok|refused reason=… detail=…` line per check.
`--json` prints `{"mode": "preflight", "ok", "hosts": [{"host", "ok",
"checks": [{"name", "ok", "reason", "detail"}]}]}`. Exit 0 when every checked
host passes, 78 when any fails, 2 for usage or an unknown `--host`, 70 when no
remote host is configured.

`--host auto` runs the same preflight for each remote candidate it refused and
records it on that candidate's row of the `job.placement` record as
`preflight: {ok, reasons, failed}`. A host the quota gate refused was never
contacted, so its SSH-probe checks are `skipped` and only the hub and hk
checks report. When no host accepts, the reasons are also appended to the
placement error, because a failed spawn writes no placement record.

## `[artifacts]`

| Key | Default | Meaning |
| --- | --- | --- |
| `drive_folder` | required for move | Absolute or HOME-relative Drive root; destination must be beneath it as host/name. |
| `fpbulk` | required for apply | Executable accepting `status`/`evict` with newline-separated paths on stdin. |
| `exclude` | required for move | Glob array; built-in credential/.git exclusions also always apply. |
| `batch_bytes` | 3 GiB | Maximum bytes per batch, except one oversized file may occupy its own batch. |
| `batch_files` | 2000 | Maximum files per batch. |
| `poll_seconds` | 30 | Positive upload-status polling interval. |
| `confirm_timeout_seconds` | 21600 | Total batch-confirmation window; must be at least confirm_gap_seconds. |
| `confirm_gap_seconds` | 120 | Two successful fresh reads must be separated by at least this duration; values below 120 refuse. |
| `stale_minutes` | 10 | Newest DriveFS log must be within this freshness window. |
| `drivefs_log_dir` | required for apply | DriveFS log directory. |
| `app_check` | `pgrep -x 'Google Drive'` | Operator-owned shell predicate proving the Drive client runs. This is the only configured shell predicate. |
| `scratch_dir` | `~/.local/share/fleet-upload/scratch` | Temporary per-batch remote staging; removed after the batch or on error. |
| `free_floor_bytes` | 20 GiB | Space that must remain after remote batch staging. |
| `local_delete_at` | `drive_confirmed` | Sweep hatch: `drive_confirmed`, or `uploaded` for uploaded nonevidence rows without a mirror requirement. |
| `state_dir` | legacy | Retired uploader state is left untouched. Panewire uses handoffkeep records. |
| `alert_lane` | legacy | Existing value is retained; panewire returns explicit confirmation failure instead of sending uploader alerts. |

Artifact policy is the embedded
[artifact-policy.json](../internal/fleet/artifact-policy.json), or `sweep --policy`.
Its compatible schema names relative work roots and ordered classification rows
(`class`, `root`, `glob`, optional `host`, `job`, `keep_newest`, `mirror_required`).
Only evidence/final-build classes are sweep candidates; all other classes and
unmatched files are retained. `keep_newest` is accepted for policy compatibility
and cannot widen sweep eligibility. This version limits deletion to the selected
job's own inbox subtree even if a wider root is configured.

### Node install executor

Rstack is the first artifact managed by the node install executor. The
panewire binary is next (hk 7676).

On each node selected for the rollout, use a dedicated, existing clone of
`https://github.com/mgh3326/rstack` with `origin` set to that repository.

```toml
[local.artifacts.rstack]
dir = "~/.agents/rstack"
ref = "refs/heads/main"
post_install = "sh install.sh"
timeout = 300
```

`dir` is required and accepts an absolute path or a path beginning with
`~/`. The other values shown are defaults. `timeout` is the per-run
post-install budget in seconds (1–3600). The node reads the declarations
at startup and checks the configured origin ref at most once every ten
minutes. It reports the installed and remote heads in its heartbeat.
`panewire hub-status` shows installed heads by artifact in the
`ARTIFACTS` column.

The first install order adopts a clean plain clone on the configured
branch. It verifies that the ordered head is a descendant of the clone's
head, then renames the clone to `<dir>.legacy-<attempt>`. The executor
keeps that directory intact. A dirty clone, another branch, local commits,
or registered linked worktrees must be reconciled before adoption. An absent path, a file, an
unowned symlink, or a checkout with a Git metadata file returns
`refused:unsupported_config`. The hub can retry the same release after
the node reports its checkout again. Move repository-local transport
settings to the node user's applicable global Git or SSH configuration
before retrying. The bare repository uses that configuration for fetching.
Scope migrated HTTP credentials and headers to the artifact origin URL,
using the narrowest matching scheme, host, and repository path. When
adding an authorization header, replace the example URL and token in
this global Git configuration section.

```gitconfig
[http "https://git.example.invalid/team/artifact.git"]
    extraHeader = Authorization: Bearer <artifact-token>
```

The executor keeps a bare repository, read-only exports, and per-attempt
hook output under `$XDG_STATE_HOME/panewire/artifacts/<artifact>`, which
defaults to `~/.local/state/panewire/artifacts/<artifact>`. Files in this
store belong to the executor. The configured `dir` becomes a symlink to
`versions/<head>`. The node keeps the current head, its predecessor from
the last successful install, and up to two older exports. Commands that
need a Git checkout, including `panewire fleet checkout-pull rstack`,
should use a separate clone.

On macOS and Linux, the executor reserves `<dir>.prev` as a second symlink and
exchanges it with `<dir>`. It keeps the displaced link and its export.
If the sibling already points to the requested version, an exchange can
proceed immediately. Before replacing the sibling to stage a different
version, the executor waits for a later order at least ten seconds after
the last exchange. The install returns a retryable busy result during that
interval. If the filesystem cannot exchange links, the executor returns a
retryable busy result and logs the affected path. The companion `.switch`
journal records the last exchange and uses the public link to recover an
interrupted exchange. If the exchange time was lost, the ten-second interval
starts when recovery observes it.
This interval protects lookups that finish within ten seconds of displacement.

Release binary staging keeps its own store at `release/candidates/<digest>`
and `release/predecessor/<digest>` beneath that executor directory, with one
typed record beside each file rather than the Git head, checkout or ancestry
records above. It is dark: the release origin comes from configuration and
defaults to empty, which refuses every staging request, and nothing calls the
stager yet. Its rules are hk 7869.

An update exports the target, durably records the intent, switches the
symlink, and runs `post_install` from the new version. The hook gets the
stable configured path in `PANEWIRE_ARTIFACT_DIR` and a writable
per-phase directory in `PANEWIRE_ARTIFACT_OUTPUT_DIR`. A failed or timed-out
hook switches the link back and runs the same command at the previous
version. The report records both exit codes. If the node exits, a
supervisor enforces the hook deadline and keeps the install lock until the
foreground hook stops. The hook must be safe to retry
and must use the stable path for links it creates. Configure rstack
on a host after both the symlink-aware rstack hook and this executor are
installed.

The journal lives under `panewire/artifact-intents` in the state directory.
On restart, the journal and the raw link target determine whether to
resume adoption, run an interrupted hook, finish rollback, or replay a
recorded result. The node clears an intent if the switch never happened.
An unrecognized link target returns `refused:unexpected_head`. The node
keeps an interrupted adoption's legacy clone and restores the configured
link if the first rename already happened. To return to a legacy executor,
stop the node and move the managed link aside before renaming
`<dir>.legacy-<attempt>` back to `<dir>`.

The first installed or recovered report for a head starts a rollout
notice for registered design lanes, unless the install is already more than
24 hours old. The notice remains owed for up to 24 hours from the hub's first
report of the head for enrolling recipients, including when no
lanes are registered. A lane that registers during this window while
delivery is pending remains eligible for retries after the deadline. Once all
recipients have been settled, later registrations do not reopen the
rollout. Each lane gets one notice per head and skips heads older than
its newest delivered notice. Successful reports include recent Git
ancestors so the hub can order notices across skipped installs. If the
available history cannot establish the order, the notice stays owed
within its window.

The hub stores this state in its database (`artifact_rollouts`,
`artifact_lane_heads`), so a restart continues where it stopped: a finished
rollout stays finished, only the lanes still owed are told, the 24 hours still
count from the first report, and a lane is not told of a head older than the
last one it got, or was getting when the hub stopped. A settled or expired head
is deleted 48 hours after its first report. A lane's last head is deleted 48
hours after the hub last filed it or tried to, and stops holding back later
heads then. Before each attempt the hub stores, in one transaction, that head as
the lane's last head and a filing mark for the lane. If that write fails nothing
is filed and a later pass tries again. While that head stays the lane's last
head, a lane that still has the mark is filed again under the same event id, so
a notice still in its inbox is not repeated. The hub reads the state before
nodes report; while that read fails it sends no rollout notice and writes
nothing over the stored rows, and the artifact pass reads again. A lane that
registers meanwhile is kept for every rollout still owed that was first reported
at or before the registration; a later head takes its lanes from the routes. A
head whose 24 hours end before a read works is announced only to lanes that
registered for it in time. A rollout whose recipients were all told is settled,
even when the hub stopped before storing that. A lane registration that was not
yet written when the hub crashed is lost. Which head is ordered onto which node
is not stored.

On the hub's hosts.toml, pause new orders without pausing reports:

```toml
[artifacts.rstack]
hold = true
```

The hub reads the hold before ordering. Change it to `false` to resume.

## Policy files and environment

`PANEWIRE_POLICY` selects the seat-policy JSON. Each profile requires `canon`,
`kind`, `family`, `capability` and nonempty `roles`. Optional `effort` and `pin`
fix an alias to a rung; `e6` requires an exact marker. A nonempty `rungs` map is
closed: unlisted efforts are refused. A rung has `roles` and optional `e6`.
Roles are implementer, reviewer and consult. Model IDs and grades
are read from the quota tool, never this file.

`PANEWIRE_BRIEF_POLICY` overrides `[local].brief_policy`. Brief policy schema:

```json
{
  "version": 1,
  "default": "fleet-v1",
  "blocks": { "fleet-v1": "Short host safety instructions", "host-strict": "Host-specific safety instructions" },
  "hosts": { "host-a": "host-strict" },
  "profiles": { "example-profile": "fleet-v1" }
}
```

Use the complete shipped block when creating a custom policy; a custom file
does not pick up later bullets, such as the test-host rule (one rule on
every host since hk 4496). Selection order
is default → host → profile → local.brief_preamble. Missing block names refuse.
The policy version and selected block appear in every brief and dry-run output.

| Environment | Meaning |
| --- | --- |
| `PANEWIRE_POOL_POLICY` | Overrides the pool-order policy used by `spawn` automatic model selection; `[local].pool_policy` takes precedence. |
| `HERDR_BIN`, `PANEWIRE_BIN` | CLI executable overrides. |
| `HANDOFFKEEP_BIN` | Must resolve to the canonical current-user ~/.local/bin executable in production (the spawn trust check); panewire no longer runs it. |
| `XDG_DATA_HOME` | Data home of the local ledger (`$XDG_DATA_HOME/arbiter/state.db`); production guard requires the canonical `~/.local/share`. |
| `XDG_STATE_HOME` | State home of the role routing cache (`$XDG_STATE_HOME/panewire/model-routing.json`); default `~/.local/state`. |
| `PANEWIRE_QUOTA_BIN` | 폐기된 환경 변수입니다. 설정되어 있어도 무시하며 한 번 migration 경고를 출력합니다. |
| `HANDOFFKEEP_URL`, `HANDOFFKEEP_TOKEN_SVC_PANEWIRE` | panewire's svc-panewire hk credential; both must be set to win over the file ([handoffkeep service credential](#handoffkeep-service-credential)). `HANDOFFKEEP_TOKEN` and `HANDOFFKEEP_CONFIG` are not read. |
| `PANEWIRE_HK_ENV` | The svc-panewire credential file; default `~/.config/panewire/hk-svc.env` (regular, mode 0600, read through a descriptor opened without following a leaf symlink). A node with no `spawn.json` reads it too, after the environment pair and with the svc key only. |
| `XDG_CACHE_HOME` | Cache home of the bench catalog read (`$XDG_CACHE_HOME/panewire/bench`); default `~/.cache`. |
| `ARTIFICIAL_ANALYSIS_API_KEY` | Free Artificial Analysis Data API key for `panewire catalog aa-sync`; else the mode-0600 `$XDG_CONFIG_HOME/panewire/aa.env`. |
| `PANEWIRE_NODE_ENV` | Panewire node env file for `HUB_MACHINE_ID` (job record host id); default `~/.config/panewire/hub-node.env`, or `[quota].node_env`. |
| `PANEWIRE_HUB_DATABASE_URL` | The hub's database. Unset: the SQLite file at `--inbox-store`. A `mysql://` URL selects MySQL, `mysql://user:password@host:port/database?tls-ca=/path/to/ca.pem` ([hub store on MySQL](hub-mysql.md)). Any other value is refused and the hub does not start ([hub store](hub-store.md)). The scheme chooses; there is no second key. The URL is a credential, read from the environment only. |
| `ARBITER_INBOX_ROOT` | Jobs root; production guard requires the canonical inbox. |
| `HERDR_SESSION` | Herdr session passed through or selected for remote execution. |
| `PANEWIRE_E6_ARM` | Exact experiment marker when policy requires one: `<canon>@<effort>`, or `<canon>@` (nothing after the `@`) for a rung whose catalog effort is empty, such as `devin-ds41-max@`. The marker names the rung the spawn resolves to: the seat gate refuses `<canon>@` for a rung with an effort and `<canon>@<effort>` for an effortless rung. A hub spawn carries it to the hub and node, so it applies to `--host auto|local|NAME` alike; a marker whose canon differs from `-m` is refused at submit (exit 2). |
| `ARBITER_JOB`, `HK_TASK_ID` | Calling job/task inheritance; populated in spawned panes. |
| `PANEWIRE_LANE_STRICT=1` | A committed spawn whose hub lane registration failed returns 82 (see [Lane registration failure](#lane-registration-failure)). |
| `PANEWIRE_COMPLETION_TIMEOUT_S` | Positive watcher lifetime; duration or bare seconds, default 1h. Expiry retains the job. The watcher completes a job only on a [terminal signal](r21-lane-event.md#job-completion-signal), never on a stable report alone. |
| `MOCK_MCP_PROFILE`, `PANEWIRE_MOCK_MCP_CONFIG` | Required reviewed mock profile name and exclusive stdio mcpServers JSON. |
| `CLAUDE_CONFIG_DIR`, `CODEX_HOME` | Harness config homes for selected-workspace trust; mock Codex uses its private job home. |

Legacy periodic prune environment switches are not read. Panewire never
silently enables automatic pruning.

## Hub CI runner seats

`panewire hub --ci-runner-seats FILE` names a JSON file of self-hosted CI runner
seats that the hub decides once a minute, dry run only: it writes no label and
makes no GitHub call. Without the flag, or with an empty value, the feature is
off. The file is read at start, and a refused one logs one ERROR and leaves the
feature off. The settings, the rule and the record are in
[runner-seats.md](runner-seats.md).

## Delivery policy relay keys

The hub's delivery policy (`--delivery-policy`, `PANEWIRE_DELIVERY_POLICY`,
embedded `delivery-policy.yaml`) carries the lane classes under `relay:`. See
[inbox-only lanes](quiet-delivery.md#inbox-only-lanes) for the behaviour.

| Key | Default | Meaning |
| --- | --- | --- |
| `relay.design_lanes` | `["*-design"]` | Design lanes: inbox-only, quieted worker results, no idle-wake or digest. |
| `relay.desk_lanes` | `["operator-desk", "*-operator-desk"]` | Desk lanes: inbox-only. A desk lane is never a design lane. |
| `relay.inbox_wake_window` | `5m` | Coalescing window of the one-line wake, `10s` to `1h`. |
| `relay.inbox_rewake_interval` | `30m` | Least gap between an inbox-only lane's wake lines while its unread set stays unannounced and its pane idle, `5m` to `24h`. See [the re-wake](quiet-delivery.md#the-re-wake). |
| `relay.inbox_rewake_max` | `3` | Re-wake lines sent for one unread set, `1` to `20`. A new unread item starts a new set. |
| `relay.worker_inbox_trial` | `[]` | Worker lane patterns that are inbox-only with the wake during the trial. |
| `relay.worker_inbox_trial_until` | none | RFC3339 end of the trial. It is required with a trial list, and the trial is off from this instant. |
| `relay.drain_wake_interval` | `1h` | Least gap between two drain lines for one design lane, `10m` to `24h`. |
| `relay.drain_wake_threshold` | `0` | A design lane counts as drained at or below this many in-flight jobs, `0` to `10`. |

The wake line is
`[inbox] <lane>: N unread (most urgent: <kind>) | panewire inbox list --lane <lane> --unread`.
Policy changes need a hub restart. The trial's end needs none.

## Local job ledger

Since RT-arb the host-local ledger lives in panewire (`internal/arbiter`); panewire
no longer executes the agent-skills `arbiter` script, and `ARBITER_BIN` is not
read. hk job records hold the cross-host job state; the ledger keeps what they
do not replace:

| Part | What it holds |
| --- | --- |
| Jobs | One row per job claimed on this host (`claimed → leased → released`), written with its `job.claim`/`job.reclaim` event. The duplicate arbiter on this host; cross-host duplicates are refused by the hk claim first. |
| quota_pool records | One execution record per job and pool, written at admission and deleted at `done`, `reap` or a failed spawn. No TTL. |
| path, linear_permit leases | Exclusive leases with a TTL (90 and 30 minutes by default), a monotonic fencing token and archived history. Library only: panewire itself takes no such lease today. |
| Job events | `job.*`, `lease.*` and `quota_pool.*` events, one artifact each. |

State is read and written in place; no migration or import is needed:

| What | Path |
| --- | --- |
| Database (SQLite, schema version 2) | `$XDG_DATA_HOME/arbiter/state.db`, default `~/.local/share/arbiter/state.db` |
| Event artifacts | `<jobs root>/<job>/events/NNNNN-<kind>.json`, jobs root `~/work/herdr-inbox/jobs` or `ARBITER_INBOX_ROOT` |
| Events lock | `<jobs root>/<job>/.wrk-events.lock` |

The script and panewire may share one database: both write with `BEGIN
IMMEDIATE`, a 10 s busy timeout and the same events lock, and artifact numbers
continue after the highest existing prefix. A schema version other than 2 is
refused (exit 6 from the ledger, no migration). The script stays installed for
its remaining readers (for example the quota CLI's `arbiter status --json`).

Behaviour differences from the script:

- **No local claim is needed to record an event.** A job placed on another host
  has no jobs row here; its `job.placement` event is recorded anyway, which ends
  the `placement decision record failed: arbiter: job not registered` warning on
  a remote spawn. Claim event kinds are still refused, and the first event
  creates `state.db` if it does not exist (the script created it only on a claim).
- **The pool comes from the gate output panewire just received.** The profile
  named there must match and conflicting audit tokens are refused, as before,
  but the second cross-check of the pool against the quota tool's provider
  list (`scopefuel --json`) is not repeated. The gate output is passed in
  memory, not through a temporary file.
- Event artifacts are the same JSON objects with sorted keys; the separators are
  compact (`,` and `:`) where the script wrote `, ` and `: `.
- A read of the quota records of a ledger that does not exist yet answers none
  (the script failed with exit 6), so `done` and `reap` on a job that never ran
  here do not fail.
- **A job is released only when it holds nothing.** Releasing one quota_pool
  record or lease leaves the job `leased` while it still has another record or
  an unexpired lease (the script marked it released at once), so it cannot be
  reclaimed while a pool is still consumed. An expired lease holds nothing.
- **A quota record carries the epoch that acquired it** (hk 5294). The
  schema stays version 2 and `quota_pool_records` is unchanged; the epoch lives
  in the side table `quota_pool_epochs (job_id, pool, epoch, started_at)`,
  created with `CREATE TABLE IF NOT EXISTS` on panewire's first write. The
  script and older binaries check only `meta.schema_version` and name the
  columns they read, so they open the file as before and never see the table.
  A side row counts only while its `started_at` equals the quota row's, so a
  row the script or an older binary deleted and recorded again has no epoch.
  An attempt's release removes the row of its own epoch and no other, whatever
  grant the job holds by then; a later epoch's record of the same pool takes
  over the row of a lower one (the hub revoked that attempt). A row with no
  epoch (one written before this, or by the script) is released only when the job
  ends here with no hub revocation standing, and `gc` stale cleanup still
  removes it.
- **A new ledger is owner-only** (state directory 0700, `state.db` and its
  `-wal`/`-shm` 0600) because the database holds the full fencing tokens. A
  ledger that already exists keeps its modes; tighten it with `chmod 700` on
  `~/.local/share/arbiter` if it was created with the script's default.
- Failures keep the script's exit statuses (3 denied, 4 duplicate, 5 fencing,
  6 storage, 7 not found) and surface as `arbiter <operation>: ...`.
- The trust guard no longer checks an `arbiter` binary (there is none to run);
  `HOME`, `ARBITER_INBOX_ROOT` and `XDG_DATA_HOME` must still select the
  canonical paths. `ARBITER_TEST_NOW` is not read; tests inject a clock.
- Not ported: the script's own command line. Operators keep using the script for
  `status`, `job-get`, `lease`, `release` and `event` by hand.

## Fleet events

panewire appends one fleet-event v1 line (JSON: `ts, host, tool, kind, job,
outcome, reason, detail`) to `$XDG_STATE_HOME/panewire/events/fleet-events.jsonl`
(default `~/.local/state/panewire/events/fleet-events.jsonl`) for:

| `kind` | `outcome` | `reason` | When |
| --- | --- | --- | --- |
| `spawn`, `plan` | `refused` or `failed` | the exit status name (`config`, `seat_refused`, `placement`, ...) | the command exits non-zero; `detail` is `exit=N <message>` |
| `spawn` (hub) | `stuck` | the request's status, `reconciling` or `deadline_exceeded` | a hub spawn request is still pending 30 minutes past its deadline; written once per attempt with `request_id`, and `detail` is `host=<node> past_deadline_s=N`. See [hub-spawn-operations.md](hub-spawn-operations.md#stranded-requests) |
| `placement` | `placed` | ranking metric: `score`, `raw_load` (some host had no hub score), `single_candidate`, `wake`, `forced` | a non-dry-run spawn chose a host; `detail` names `chosen=`, `candidates=`, `pool=` and the hosts that `refused=` first |
| `placement` | `refused` | automatic selection's outcome code, such as `quota_exhausted` or `quota_unknown` | selection refused before execution placement; `selection` retains the ordered host and rung attempts |
| `quota_observation` | `stale` or `unusable` | the shared-observation reason (`stale`, `not_observed`, `measure_failed`, ...) | a target account's quota observation refused a host; `detail` carries `target=`, `pool=` and `age_min=` |
| `relay` | `delivered`, `dropped:<reason>` or `unconfirmed:<reason>` | the drop code, or the first token of the report | the hub saw one worker or design lane row's outcome |
| `spawn_held` | the held branch (`succeeded_pane_held`, `failed_pane_held`, ...) | the pane-probe reason | a refused reclaim kept a role reservation |
| `job_result` | `conflict` or `missing` | `different_result` or `no_result` | a `done` conflicted with, or lacked, a result |
| `inbox_wake` | `sent` or `skipped` | the lane class (`design`, `desk`, `trial`), `startup` for the line a hub start owes, or `rewake` for a re-wake, when sent; `count_failed` or `unrouted` when skipped | the hub typed, or could not type, an inbox-only lane's one-line wake; `job` is the lane and `detail` names `unread=`, `most_urgent=`, `machine=` and `pane=`, and a re-wake adds `rewake=` with its line number in the unread set. See [inbox-only lanes](quiet-delivery.md#inbox-only-lanes) |

The relay, held-reservation and job-result kinds and their Sentry fingerprints
are in [observability](observability.md).

Every field is redacted (tokens, URL credentials) and bounded (`detail` at
1 KiB); the file rotates to `.1` at 4 MiB. Writing an event never changes the
command's result. Grafana Alloy ships the file to Loki; the shipping, dashboard
and alerts live in panewire `deploy/alloy` and `deploy/grafana`.

Automatic `placement` lines also carry the bounded host and rung `selection`
trace described in [Automatic selection](placement.md#automatic-selection).

## Placement record producer

Every real spawn decision produces one immutable handoffkeep record through
`POST /v1/placements`. This includes automatic and forced placement, local and
remote sessions, and refusals or failures before launch.
Dry runs produce no record. See handoffkeep's
[Linear work board contract](https://github.com/mgh3326/handoffkeep/blob/main/docs/linear-work-board.md).

The record contains `job_id`, a local per-job `attempt`, numeric `task_id` when
known, `decided_at`, `tool_version`, `source` (`auto` or `forced`), `ranking`,
`state_source`, `chosen_host`, `outcome` (`placed`, `refused`, or `failed`), and
a reason code. Candidates include scores, available hub signals, and skip
reasons. Missing signals stay absent. Forced placements can have an empty
candidate list. The server derives `decided_on` from the node token's host grant.

Execution metadata includes `family`, the admitted `model`, `role` (`worker`, `review`, or `consult`), `profile`, `pool`, `pane_id`, the repository
name, and an opaque `account_key`. The `role` is hk's work class, not the spawn
role: every producer maps the role it holds through `fleet.PlacementWorkClass`,
so `implementer` records as `worker`, `reviewer` (and the `judge` routing role)
as `review`, and `consult` as `consult`. hk accepts only that set and rejects a
record that names another role. Account fingerprints remain fingerprints.
Other account aliases become hashes. Briefs, local paths, login identities,
credentials, and terminal output do not enter the record. Mergewake passes the
owning task with `--task` and `--role reviewer`; the producer records that task
and `role=review`.

The initiating panewire owns delivery. SSH executors are marked delegated, and
panewire hub executors use the node-owned `hub-directed` override reason. These
executors return final launch metadata in the `placement=` part of their `OK`
receipt. They do not create a second decision. For an older executor, panewire
resolves the shared hk job record before posting and freezes that payload for
retries. A successful placement stays `placed` if a later step of the spawn fails.

Hub queue-core spawns are the one exception: placement and dispatch are
separated, so the placing App is gone before the bound node answers. At bind
the hub persists a placement snapshot — the candidate trace plus the chosen
host, pool and account — in the `spawn_placement_snapshots` table of its
durable store, keyed by request id and attempt. When `finishPlacement`
completes a record, its final emission also carries that finished record, and
the snapshot keeps it whole — the flat trace fields are only a projection, so
the outbox posts the record itself rather than re-deriving it. When the
attempt reaches a terminal result without a finished record (the placing App
died or restarted first) the hub builds the record from the trace and the
node's execution metadata and enqueues it under its deterministic
`job.attempt.json` name in the same placement spool, so one record per
attempt is retried across hub restarts, a duplicate delivery is an hk 409
no-op, and permanent refusals are quarantined as below. The dispatch
scheduler reads the snapshot back by request id and attempt
(`spawnPlacementSnapshot`). The hub retries each spooled attempt with that
attempt's saved delivery settings, even when attempts share a spool directory.

Contacting a remote host does not count as starting a launch. An executor that
fails after attempting its launch returns `FAILED placement=` metadata; only
that evidence or a success receipt marks the host as chosen. A refusal keeps
the contacted host in the candidate trace. Placement clears launch state when
it moves to another candidate. Older executors without failure receipts are
conservatively recorded as refusals when no acceptance evidence is available.
If another candidate needs a quota refresh after a host has been contacted,
the hub keeps the request accepted and saves the candidate trace without
posting a placement record. Any other non-terminal wait does the same. When
the attempt reaches its terminal result, the hub posts its one immutable
record with the full durable trace, including hosts refused earlier in that
attempt.

For a legacy deferred trace without a saved base or a spooled record, the hub
first looks up the existing hk record by job and attempt. An absent record
allows the hub to merge the candidate traces and post once the attempt is
terminal; an equal final record seals the local snapshot without another
POST. A flat legacy trace has no producer version, so the existing hk version
is authoritative when all reconstructible fields agree. A finished local
record is compared in full, including version. A different record holds the
attempt and the deferred trace and sends the owner a
`legacy_placement_record_conflict` notice. Lookup errors leave the attempt
held until its existing record can be checked.

Delivery uses the existing hk client and `[quota]` URL and credentials. Each
delivery pass has a two-second budget and cannot change the spawn result.

The hub's delivery App writes its own warnings nowhere, so the hub reports each
undelivered record itself, with the request id, job, attempt and a reason.
A record that is still pending logs `placement record not delivered; snapshot
stays pending` once per attempt and reason, however often the two-second flush
retries it; a changed reason logs again. A record hk refuses for good (HTTP 400,
404, 410 or 422) logs `placement record refused by hk and quarantined` once and
moves to `placements-rejected/` in the hub's state directory beside a
`.reason` sidecar; its snapshot is sealed and never retried. The reason is one
of:

| Reason | Meaning |
|---|---|
| `hk HTTP <status> <code>: <reason>` | hk answered the post. A 403 or 401 is a credential without the placement grant (hk derives `decided_on` from the token's host grant); 5xx is an outage. The record stays spooled and is retried. |
| `hk_unreachable`, `delivery_budget_exhausted` | The post failed on the network, or the two-second pass ran out first. |
| `hk_credential_unavailable: …` | The hub process has no usable svc-panewire credential ([hk service credential](#handoffkeep-service-credential)). |
| `spool_path_refused`, `spool_unreadable`, `spool_entry_unreadable`, `spool_entry_unwritable`, `spool_entry_remains` | The placement spool under the hub's state directory is behind a symlink, unreadable, or its entry cannot be read or written. |
| `job_store_unavailable`, `job_metadata_unavailable` | A `placed` record with no family waits for the shared job record. |
| `trace_lock_timeout`, `deferred_trace_pending`, `delivery_app_unavailable`, `operation_unreadable` | The hub could not take the attempt's trace lock, holds a deferred trace save for it, could not build its delivery App, or could not read its operation row. |
| `superseded_attempt_has_no_finished_record` | A newer attempt overwrote this attempt's outcome before a record could be built. |

A landed attempt with no placement snapshot logs `placement record not built`.
A snapshot whose record cannot be rebuilt is sealed with `placement record
dropped`.

After a fix or a credential change, pending snapshots deliver on their own: the
flush retries every attempt whose snapshot is not sealed, from its spooled file
or by rebuilding the record from the snapshot and the operation's outcome.
Nothing needs a manual replay. Quarantined records are the exception: their
snapshots are sealed and they are never retried. The file in
`placements-rejected/` keeps the record, and its `.reason` sidecar keeps hk's
answer. An operator replays the quarantine with one command:

```sh
panewire placement-requeue            # panewire's own state directory
panewire placement-requeue --state-dir DIR
```

It re-posts every record under `placements-rejected/` with its role mapped to
hk's work class and with the record written exactly as this release posts one,
using the ambient handoffkeep credential and `[quota]` URL. A record hk takes,
or already holds (a 409 no-op), leaves the quarantine with its sidecar; a
record hk refuses again, or cannot be posted because hk is unavailable, stays
there for the next run and the command exits non-zero. The hub never runs it.

Records first enter owner-only JSON files under
`$XDG_STATE_HOME/panewire/placements` (default
`~/.local/state/panewire/placements`). Each subsequent panewire invocation retries
up to 32 pending records within the same budget; unrelated files do not count.
A saved delivery cursor rotates attempts across invocations so unresolved
legacy jobs cannot starve later records. A failed delivery warns and
keeps the file. An identical `(job_id, attempt)` payload replays as HTTP 200.
HTTP 409 warns and drops the conflicting file. Local attempt markers under
`placement-attempts` survive delivery so later decisions do not reuse keys.

## Exit statuses

| Code | Meaning |
| --- | --- |
| 0 | Success or preview. |
| 1 | Generic failure: no, ambiguous or multiple `find` matches; restore receipt failure after reclaim. |
| 2 | Usage/task/policy target refusal. |
| 3 / 4 | Quota-tool refusal, unchanged; artifacts use 3 for upload confirmation timeout and 4 for unconfirmed Drive eviction. |
| 5 / 6 | Hub quota denial / authentication refusal. |
| 70 | Configuration or trust refusal, including `POLICY_UNAVAILABLE`. |
| 74 | Active job duplicate, including an hk `job_id_taken` claim refusal. |
| 75 | Unreadable duplicate state (the ledger's record of a duplicate job has no state or an unreadable `job.spawned` receipt; a released job has no receipt and is reclaimed), changed artifact, or a `--parent-job` that resolves neither locally nor in hk within the bound. Also a hub request in `deadline_exceeded`: its ownership is unresolved. |
| 76 | `BRIEF_SUBMISSION_UNCONFIRMED`: no working transition or submitted brief turn on the launch session and pane. A late Codex startup dialog adds `hooks_review` or `trust_prompt` when the node cannot prove and close the pane. The node records `job.cleanup_pending` and the hub holds the request on that host. A late Return for readable composer residue refreshes pane status after the settle re-check; if the pane became blocked during that settle, neither the late Return nor the idle retry presses Return into its dialog. Codex retries a submit key once only for composer residue; other harnesses retain one submit-key retry when submission remains unconfirmed. The pane may still run: before it waits, the node records `job.brief_sent` (the pane and the digest of `jobs/<job>/brief-delivered.md`), and once the failed spawn has finished its cleanup (a spawn holds the job's operation lock, the one `done` takes, from before its claim until it is published or its failure cleanup has recorded the attempt's end, so a fast `done` waits for the spawn's own `job.spawned`; (`job.spawn_retryable` or `job.cleanup_pending` is in the ledger, read in ledger order), a `panewire done` from that pane adopts it as the job's spawn receipt (a local `job.spawned`, so the completion, usage read and pane sweep see the pane) and repairs the claimed hk record, instead of refusing with `no_spawn_evidence`. |
| 77 | `NO_ROLE_CANDIDATE` or seat, grade, family, or E6 refusal; quota gate exit 5 is remapped here. `role_restricted:` preserves the gate reason and names the rule that refused. 역할 제한 이유가 표시되면 그 사유가 가리키는 역할 또는 프로필을 선택하세요. |
| 78 | `preflight`: at least one checked remote host failed a check; the reasons are on stdout and in the error. |
| 79 | Mock isolation refusal. |
| 80 | Local spawning disabled/unavailable without a remote fallback. |
| 81 | `NO_ELIGIBLE_HOST`, wake/capacity placement failure, the remote worktree for a linked-worktree job could not be prepared (also a `via = "hub"` checkout refusal), or the hub is unavailable for a forced `via = "hub"` host. |
| 82 | Pane committed but lane unregistered under strict lane reporting (`PANEWIRE_LANE_STRICT=1`). |
| 84 | `spawn status`: the hub request ended before it landed (`cancelled`, `given_up`; nothing was spawned). |
| 85 | `spawn status`: the hub request is still in flight, or in a state this client does not know; the request is retained on the hub. |
| 86 | `QUOTA_EXHAUSTED`: every eligible account is measured exhausted and the role waits, including an exhausted downgrade retry. |
| 87 | `QUOTA_EXHAUSTED`: every eligible account is measured exhausted and the role escalates to the parent lane. |
| 88 | `AUTH_UNAVAILABLE`: no usable current account binding on eligible hosts. |
| 89 | `QUOTA_UNKNOWN`: quota remains unknown after one bounded account refresh. |
| 90 | `WORKSPACE_TRUST_REQUIRED` (directory trust) or `HOOKS_REVIEW_REQUIRED` (hooks review). Before typing, panewire withholds the brief. After typing, it reports that Codex never took the brief only once the guarded close succeeds. Once claimed, the job stays on its host. The hub can retry an eligible harness there. |
| 91 | `spawn status`: the hub request is `parked` (no host can take it now); the request stays queued on the hub. |
| 124 | A time-bounded CLI call reached its context deadline. |
| 255 | SSH could not reach a remote host (repository check, clone or spawn leg). Never returned for a `via = "hub"` host. |

`HOOKS_REVIEW_REQUIRED` shares status 90 with the trust prompt. Codex shows
"Hooks need review" when hooks are new or changed. At launch panewire refuses
on the first read, including the last check before typing. If the dialog appears
after typing, panewire sends no further keys. It checks that the choices and key
hint end the screen and that the brief appears neither in the composer nor as a
submitted turn. Across the cleanup settle, the same screen must remain on a
single matching pane (label, harness and working directory) with no session ID
and no work in progress. Only a successful close makes the attempt retryable.
Fix: the host
owner reviews the hooks in Codex on the executing host (the executing `CODEX_HOME`), then
repeats the same spawn. The hub records the refusal as `spawn_failed:hooks_review`.

Unexpected dependency failures preserve their subprocess exit code. A pane
success receipt is always authoritative for avoiding a second spawn, even with exit 82.

## Task presets

`panewire work TASK_ID` expands task metadata into
normal spawn flags. It uses `-m auto --host auto -w workers`, derive `--t`
from the title marker, and pass the numeric task binding. The task marker
continues to supply grade to admission.

`panewire lead TASK_ID` and `--role builder` are refused with a usage error
(exit 2) and one line: the delegated lead seat is retired, and lead is an
operator-opened session that works through subagents.

Job/label default to `refs.job_id`, otherwise `task<ID>-work`.
Working directory comes
from `refs.worktree.path`, `refs.worktree`, `refs.cwd`, then the current directory.
Brief/report use `refs.brief_path` / `refs.report_path`, otherwise
`<jobs>/<job>/brief.md` and `report.md`. `--owner` is resolved from the task's
project, not from the caller lane. When it is omitted, `panewire work` and
`panewire spawn` read the task's `project`, ask handoffkeep
(`handoffkeep tasks owner PROJECT`, the
`GET /v1/tasks/projects/{project}/owner` endpoint) for `effective_owner`, and
use it, printing `owner=<lane> source=hk project=<p>`. An explicit `--owner`
always wins. If hk cannot answer (unreachable, no such project, the task names
no project, or `effective_owner` is empty), the command is refused with exit 2
and a message to pass `--owner`; panewire never guesses or silently falls back
to operator-desk. A spawn with no `--task` and no `--parent-job` keeps its
previous default. Flags after the task id override defaults. Save the brief first; presets do
not invent or overwrite instructions. A dry run uses the same planning path
as the equivalent long spawn command and creates no claim or worker.
A `refs.brief_path` of `hk:doc/KEY` reads the brief from hk, as `-p` does
below.

## Brief from hk (`-p hk:doc/KEY`)

`panewire spawn` and `panewire work` take the brief from an hk document when
`-p` starts with `hk:doc/`: the rest of the value is the document key, for
example `-p hk:doc/brief/2026-11-09/my-job`, the key a design session stores
its briefs under. Every other `-p` value is a file path and reads exactly as
before.

The key must be nonempty, at most 512 bytes of UTF-8, and must not start with
`/` or contain a control character or `..`; any other key is refused with
exit 2 before hk is asked. The body is read once, on the command's host, over
hk HTTP with the [svc-panewire credential](#handoffkeep-service-credential)
(`GET /v1/documents/{key}`), before any side effect: no job directory, no
`submission.json`, no hub submission and no pane. The submission then carries
the body inline, as it carries a file's, so the hub and nodes need no hk
access for it and no newer wire.

| Failure | Exit | Refusal names |
| --- | --- | --- |
| Invalid key | 2 | the key and the `hk:doc/KEY` grammar |
| Credential unconfigured or endpoint refused | 70 | the key and what is missing, never a value |
| Key not found | 2 | the key |
| hk answered 2xx with something that is not that document | 75 | the key, `unreadable hk answer` |
| hk unreachable or an hk error | 75 | the key and hk's error |
| Empty or whitespace-only body | 2 | the key |
| Body over 64 KiB (`spawn` and `work` without `--dry-run`) | 2 | the key and its size |

The same limits apply as to a file: the submit path takes at most 64 KiB of
UTF-8, and `--dry-run` has no size bound. A read brief prints
`brief_doc=KEY source=hk bytes=N`. The submission keeps `-p hk:doc/KEY` in its
args, so `jobs/JOB/submission.json` (and the hub operation built from it)
records that the brief lives in hk under KEY; the brief body is kept inline
there too, and the executing host still writes `brief-delivered.md` as for a
file brief. The hk job record has no brief field, so it does not name the key.

## Host aliases and workspaces

Canonical `[hosts.<machine-id>]` keys name hub machines. Set
`aliases = ["short-name"]` in that table; an existing SSH config alias also
resolves to its host key. No fleet-specific mappings are built in. Ambiguous
aliases refuse and name the canonical-key fix. Resolution prints the alias
and resolved machine id. The optional `local.aliases` list names this machine.

Omitting `-w` uses the executing host's `local.workspace`. Remote delegation
uses the target host's configured workspace, not the caller's label. Name a
workspace by label (`workers`), not by id: herdr deletes a workspace when its
last pane closes, so spawn recreates a label that matches zero workspaces with
`herdr workspace create --label` and uses the new id. A label with more than one
match refuses and tells the caller to pass the exact workspace id; spawn never
picks one. An explicit workspace id is used only while that host/session's
`herdr workspace list` still contains it; a vanished id refuses and names the
label fix.

A spawn that created a workspace closes only its own tab there when the launch
fails, never the workspace, so a workspace another spawn adopted keeps that
spawn's tab and live session. Herdr closes the workspace with its last tab, so
an unused created workspace still disappears.

### Workspace create and the host lock (hk 4821)

Herdr itself does not keep a label unique, so panewire serializes its own
writers. The guarantee covers panewire binaries from hk 6434 on that run as the
same uid on the herdr host:

- at most one of them at a time creates a workspace for an absent label in a
  herdr session. This also excludes an older binary that shares their state
  directory (`HOME`, `XDG_STATE_HOME`);
- one that finds the label on more than one workspace after its own create
  closes the tab it created, lists once more, and uses the label's workspace
  only when exactly one is left; otherwise it refuses with the "matched N
  entries" message and picks none;
- none closes a tab it did not create. A spawn adopts a workspace by label and
  opens its own tab there.

It does not promise exactly one workspace against every writer:

| Writer | Resolves through panewire | Shares the lock |
|---|---|---|
| hub spawn on a node (any `spawn_concurrency`) | yes | yes |
| local `panewire spawn`, or one delegated over SSH, from hk 6434 on | yes | yes, whatever its `HOME` or state directory |
| older panewire binary with the same state directory | yes | yes, through the state-directory lock, during the rollout |
| older panewire binary with another state directory | yes | no |
| any panewire binary under another uid | yes | no |
| hand-run `herdr workspace create` or `rename` | no | never |
| herdr itself (deleting an empty workspace) | no | never |

A writer that does not share the lock can still leave two workspaces with one
label, and so can a create whose response is lost and then retried. A spawn from
hk 6434 on that sees both refuses; an older binary still takes the oldest after
its own create. The node's pane sweep
[reports a duplicated label](pane-sweep.md#duplicate-workspaces); close or
rename all but one by hand.

**Locks.** A spawn holds two file locks, always in this order, across the
list-then-create decision, and waits for each until the spawn's own deadline:

1. the host lock, `/tmp/panewire-<uid>/herdr-locks/<hash>.lock`, where the hash
   names the herdr session and label. The path comes from the numeric uid alone:
   `HOME`, `XDG_STATE_HOME` and `TMPDIR` do not move it;
2. the state-directory lock, `<state dir>/workspace-locks/<hash>.lock`, which
   older binaries take. It stays until no older launcher remains; removing it is
   a later change.

**One `/tmp`.** The host lock excludes only writers that see the same `/tmp`.
A service with `PrivateTmp=yes`, or a container, has its own and shares only the
state-directory lock; the shipped `deploy/panewired.service` sets no private
`/tmp`.

**Unsafe lock root.** `/tmp/panewire-<uid>` and its `herdr-locks` directory are
created mode 0700, and each must be a real directory (not a link) owned by that
uid with no group or other write. Otherwise the spawn refuses before any herdr
call, with exit status 70 (configuration) and refusal code
`workspace_lock_root_unsafe`:

    workspace_lock_root_unsafe: workspace lock root PATH is not a private directory of uid UID (owner N, mode M, link BOOL); remove it as its owner or root, then retry

This fails closed on purpose: another local user who creates the path first
denies that uid's spawns until it is removed. Remove the named path as its owner
or as root; the next spawn creates it again. A design owner hears this refusal
at its first occurrence, not only at the third repeat: the cause is on the
default `relay.spawn_notice_must_fix` list ([docs/hub-spawn-operations.md](hub-spawn-operations.md#owner-notices-by-cause), hk 6496).

**What the lock cannot cover.** After taking the locks, a spawn sets the lock
file's, the directory's and the root's access and modification times to now, so
an age-based `/tmp` cleaner (macOS `clean-tmps`, `systemd-tmpfiles`) does not
select a held lock. A lock file replaced between its open and its lock is opened
again. Two spawns can still hold the lock at once when someone deletes the lock
file or its directory by hand while it is held, or a cleaner removes files
younger than one spawn call. At worst a duplicate workspace results, which
refuses. Do not delete under `/tmp/panewire-<uid>` while spawns run.

## Failed spawn retries

A failed launch with confirmed pane cleanup releases its local claim and
quota evidence and marks the identical host/task claim retryable instead of
terminal. Repeat the same command on the same executing host. A live duplicate
still exits 74. Cleanup failures remain fail-closed and preserve the quota
record; inspect the pane before retrying. An old terminal job id is never
revived. Cross-host accepted-spawn orchestration is handled by the hub phase
of this migration, rather than changing the external job store's claim rules.

Spawn refusals retain their exit codes and print an action to repair the
specific missing flag, workspace, account, quota evidence, task binding, trust
approval or harness launch failure. `panewire heavy` remains removed and points
to load-based `panewire place`; it creates no host lock.

### Lane job listing

`panewire jobs list --lane LANE [--json]` lists active, orphaned, and completed
retained jobs owned by the lane. Text rows contain job ID, pane, machine, state,
start time, and last event kind. The command accepts `--hub-url`,
`--hub-token-env`, and `--hub-cf-env`, defaulting to `PANEWIRE_HUB_URL`,
`PANEWIRE_HUB_TOKEN_ENV`, and `PANEWIRE_HUB_CF_ENV` respectively.

A node token may read only a lane registered on its own machine; jobs owned by
that lane can have run on other machines. Requests for other lanes receive 403,
and node requests without `owner_lane` receive 401. The hub trusts reporting
nodes to attribute jobs to lanes: an active heartbeat or a late terminal event
can name a lane registered on another machine, and the hub does not verify that
the job belongs to that lane. A compromised node can therefore insert misleading
entries into another lane’s listing. Authoritative job-to-lane proof is tracked
in hk task 2720.

An operator can list all
active jobs as before with `panewire jobs jobs`; add `--include-completed` to
include retained completed records. The hub does not track a separate reaped
state, so a retained completed record can still appear after reap.

## Node daemon

`panewire daemon` takes flags only and has no subcommands, and a second daemon on the same socket or database refuses to start (exit 1) without touching the running one's socket or database.

- `--stall-exit-after DURATION` sets how long a single Store lock acquisition can last before the daemon takes a dump and exits. Default `10m`. Use `0` to disable it.

## Node daemon goroutine dump

`kill -USR1 <daemon pid>` writes a goroutine dump to `<db dir>/goroutine-dumps/` without stopping the daemon; files are named `goroutines-<9-digit sequence>-<UTC timestamp>-<pid>.txt`, and retention keeps the five largest sequence numbers; take one before restarting a hung daemon.

The daemon logs `store lock held` with the holder and `held_for` for any Store lock hold over 5 s, repeats the warning each minute, and logs `store lock released` when the hold ends.

A Store lock held past `--stall-exit-after` (default `10m`) makes the daemon write a goroutine dump and exit with status 70 so launchd or systemd restarts it.

## Node daemon watchdog

macOS only. A daemon that stands still, with no goroutine running, cannot notice it: on 2027-01-02 one thread hung inside `fork`, a second waited for the lock it held and the garbage collector waited for both. So at start `panewire daemon` runs one child of its own binary, shown by `ps` as `panewire _daemon-watchdog <daemon pid> <directory>`, and writes it one byte every 10 s over a pipe. The child opens no store, socket or hub connection and reads no configuration or credential.

- The child counts its own 30 s ticks with no byte. A byte sets the count back to zero. It counts ticks and not the clock, so after sleep, or while daemon and child are both stopped, no time has passed for it.
- At 20 silent ticks (ten minutes) it writes one line to the daemon's error log with the process id and the count, runs `/usr/bin/sample <pid> 3` (60 s limit) and ends the daemon with `SIGKILL`; launchd's `KeepAlive` starts it again. A failed or late sample does not stop the kill. A byte that arrives during the sample does: that daemon was slow, not stuck.
- It signals only its own parent, and exits without acting once that parent is gone. It also exits when the pipe closes, so a stop, a restart or a rollout leaves no child behind.
- A child that cannot start at daemon start is one warning and no watchdog until the next start. A child that ends while the daemon lives is started again after 1 minute, at most once per 10 minutes.
- A daemon paused on purpose for ten minutes (`kill -STOP`, a debugger) is ended too, unless the child is stopped with it.

Files are in `<db dir>/daemon-watchdog/`: the newest three `sample-<UTC timestamp>-<pid>.txt` and `last-start`. A start that finds a sample newer than the previous start logs one warning with its name.

Turn it off with `PANEWIRE_DAEMON_WATCHDOG=off` in the daemon's environment (on macOS, `EnvironmentVariables` in the LaunchAgent plist) and restart the daemon. Linux has no child and no pipe.

## Task pane sweep

`panewire daemon` closes the pane of a job that ended — a reviewer or
consult's terminal record, an implementer's merged, done, dropped or
handed-over end — proven the job's own by pane id and harness session, once
the end is an hour old (a day for `--keep`), and sooner when the pane stayed
not working for a grace. A completed author's pane waits while its PR is open.
The same pass republishes a report whose `done` upload failed, once its file
still holds the bytes the completion announced.
The rules are in [pane-sweep.md](pane-sweep.md). Two daemon flags configure it:

- `--task-pane-sweep-interval DURATION` — how often the sweep runs. Default
  `5m`; `0` turns it off; any other value must be at least `10s`.
- `--task-pane-sweep-grace DURATION` — how long a pane must have stayed not
  working before it is closed inside the close deadline. Default `10m`; `0`
  closes at the first sweep that finds the job ended.

The sweep needs `--hub-url`, `--hub-token-env` and `--hub-jobs-root`, and reads
hk through `handoffkeep_env` in the node's `spawn.json`. After a close it also
removes the worktree the node prepared, unless `[sweep].remove_worktrees` is
`false`; see [pane-sweep.md](pane-sweep.md#worktree).

## Quota pool reconciliation

`panewire daemon` can periodically reconcile the host-local arbiter ledger
(`quota_pool_records` and leased jobs) against live Herdr agents.
Because reconciliation deletes stale quota records and releases orphaned jobs,
the pass is opt-in:

- `--quota-pool-reconcile` — enables periodic quota pool reconciliation (default `false`).

When enabled, the node reconciles every 5 minutes with a 15-second deadline:
- An empty session's jobs are held and listed as skipped. They are released only after the session has read empty for 10 minutes in a row, and then only through the normal guards.
- An unnamed row holds the job bound to its pane, or every job in its session if the row has no pane id. It never blocks jobs elsewhere.
- Required Herdr session read failures fail closed with no changes to the ledger.

## Lane registration failure

A spawn registers the new pane's lane with the hub (`panewire lanes add`). A
failed registration is retried once after a one-second pause; a local
configuration refusal (exit 70) is not retried. If the second attempt fails
too, the pane is already running, so the spawn still commits, but it says so:

- `job.spawned` carries `lane_unregistered: true` and no `hub_lane`.
- A spawn the hub's node executes, in a daemon that has a jobs root, sends no
  notice at the spawn. The node's lane reconcile pass (every five minutes; see
  [r19-lanes.md](r19-lanes.md)) registers the lane again. When the lane is still
  missing after two failed passes in a row, and the job is still live with its
  pane and its receipt still says unregistered, the `LANE_UNREGISTERED` event
  below goes out once. A pass that finds the lane, or a registration that
  works, starts the count again. The count is kept in the node's memory, so a
  restart starts it again; the stable event id makes a repeat harmless. A
  notice that the lane does not take is tried again on the next pass. A job
  that ends, or whose pane is gone, gets none.
- A spawn that no node loop stands behind (a local command, or a node daemon
  without a jobs root) sends the event at the spawn itself, after its one retry.
  A lane whose name another pane holds is not this job's route: nothing is
  overwritten, and the job counts as a failed pass.
- A `LANE_UNREGISTERED` lane event (type `blocked`, event id
  `<job>-lane-unregistered`) goes to the parent lane: the owner of the job. Its
  text names the job, the lane, the pane and the fix command, and, from the
  node's pass, the number of failed passes and the last reason. Findings and
  escalations from this pane have no hub route until the lane is added by hand.
- The `OK` line names the problem. The hub's `[panewire] SPAWNED` notice for a
  spawn the node executed is type `report` and says that the lane is not
  registered yet, that the node tries again every five minutes, and keeps the
  word `LANE_UNREGISTERED`. A spawn that failed outright is still
  `automation-failed`.
- The exit status is 0, unless `PANEWIRE_LANE_STRICT=1` is set: then it is 82.
  A success receipt (`landed=yes`) is authoritative even with exit 82; do not
  spawn again.

## Node release activation

A node can replace its own executable on the hub's order, restart the services
that share it, and roll back on its own if the new one is unhealthy. The whole
path is dark. Hub issuing and node acceptance are both off by default, no host
is enrolled, and live issuing waits for Shiftgate's release-bound final
success signal after hk 7813. The production order pass has no commit
provider, so no permit can be reserved even with `issue: true`.

The design is the [activation consult](hk:doc/reports/consult-7676-split/sha256/2935de4afe9eeb96f015aea23d08d9425b2248e549faff4e01483269923e20ff.md)
split at the GRANT handoff by the [split decision](hk:doc/decisions/2026-12-02/pw-7870-split-at-grant).
The [round-7 consult](hk:doc/reports/consult-7870-ss/sha256/af091436df893f9818e63f4066551c0bc50bab70c8d281ded1d2fdd98aa21d97.md)
sets the contract of the post-GRANT half described here. The wire is in
[node-commands.md](node-commands.md#node-release-order).

### Configuration

- `PANEWIRE_HUB_RELEASE_CONFIG` points to an absolute, mode-0600 JSON file.
  `issue` defaults to `false`. `permit_dir` is the hub's private durable
  directory for the fleet-wide permit. Optional `nodes` maps a primary
  machine ID to its `platform` and complete `machines` roster. Keep issuing
  off until Shiftgate provides the final success signal.
- `PANEWIRE_NODE_RELEASE_CONFIG` points to an absolute, mode-0600 JSON file.
  `accept` defaults to `false`. Retain the profile and its `store` path when
  turning acceptance off so an attempt can settle.

The private `store` contains a `current` symlink to the incumbent executable
in the same tree. Preparation reads that selector and records a verified
predecessor copy. An acceptance profile names the staged executable's trusted
`origin`, the incumbent `compatible_tags`, and the absolute `supervisor` path.
The `services` roster identifies every instance sharing the executable by
exact `manager`, `scope`, `name`, and authenticated `machine`, with absolute
`jobs`, `journal`, and `socket` paths. Preparation verifies incumbent service
identity and readiness. Switching acceptance off blocks new attempts and lets
an existing durable attempt settle.

Withdraw the complete roster from placement and finish the
[close-ops rollback drain](node-commands.md) before preparation. The private
`snapshot` and `close_ops_proof` JSON files bind `machine` and `at`. The close
proof also records the complete sorted comma-separated `machines` roster
and `settled: true` after checking hub inventory.

### The supervisor

`supervisor` names a stable panewire executable, never the executable the
selector chooses and never one of its symlinks: a regular file the owner can
execute and no one else can write, distinct from the running daemon. The
daemon starts it as `<supervisor> --internal-node-release-supervisor handoff`
with the host lock as inherited descriptor 3 and an acknowledgement pipe as
descriptor 4, and a handoff record on standard input. The supervisor
acknowledges only after it holds the lock and has written the `armed`
checkpoint. A lost acknowledgement never transfers or undoes ownership, and
the supervisor outlives the daemon, a failed candidate exec and a reboot.

Run `<supervisor> --internal-node-release-supervisor watch` as a boot service
outside every managed unit, configured to restart. It resumes any saved attempt
from the journal and the live selector alone (`recover`), every two seconds, and
it keeps running when the managed services are stopped. A supervisor retries a
failed step in its own process, so the watcher is for crashes and reboots. A resumed attempt never arms: only a
live handoff can switch the selector.

A GRANT reaches the supervisor only after the daemon's final guard: under the
exclusive side of the spawn hold it rechecks the quiet gates (snapshot age,
executing spawns, the reviewer census and its 15-minute cap, close-ops
settlement) and the incumbent selector. Every launch on the host, in any
process, takes the shared side of the same hold in `tryAdmitTarget`, and a
journal that is not terminal or staged keeps new launches out, including
after a reboot.

The supervisor holds the close-ops lock from its first action that can disturb
a service until the attempt settles, so close admission cannot start during
the trial or the rollback.

### Phases, deadlines and the two rules

| Phase | Entered by | Deadline | At the deadline, without proof |
|---|---|---|---|
| `prepared` | the daemon's handoff | 2 minutes | defer |
| `armed` | the supervisor, before it switches the selector | 2 minutes | defer if the selector is old |
| `trial` | the supervisor, after the switch | 3 minutes | roll back |
| `rollback` | the trial's deadline or a failed trial | 3 minutes | fence |
| `rollback_local` | the predecessor is healthy locally | none | waits for the hub's confirmation |

Two rules bound every wait:

1. **Every wait is bounded.** Each phase saves its deadline in the journal
   (`until`), so a restart preserves it. At or after the deadline anything
   short of proof takes the phase's deadline action. The one exception is
   `rollback_local` with proven local health.
2. **Health evidence never fences early.** Before the deadline only
   structural evidence fences: a selector the phase does not allow, an invalid
   predecessor copy, or a corrupt intent.

The node classifies the whole roster with one function. A roster is *stale*
when the manager is idle and a unit has no process, still runs the process
from before the switch, or runs another executable; only that may restart the
roster, once per phase, after the restart is journaled. A busy manager (a
queued job, including one a `PartOf` sibling's restart propagated), a missing
or changed unit, a probe that cannot answer, a process that is not ready, a
manager timeout and a health record that cannot be written are all
*unproven*: nothing acts on them until the deadline. A roster is *local* when
every unit runs the expected executable as a new, ready process and the node
saved its health record, and *confirmed* when the hub echoed that record.

### Leaving `recovery_blocked`

A fence refuses every mutation: no selector write and no restart. It is also
not terminal. While fenced, the supervisor keeps observing read-only and
finalizes only when it proves the selector, full-roster health and the hub's
confirmation. It then settles with `rolled_back` when the old executable is
selected, or `installed` when the target is, and the node accepts launches
again. A fence that came before any trial (no `trial_started` event) has nothing
to confirm: once the selector is proven old it settles as `deferred`. The hub holds the fleet permit meanwhile, so a rollback that turns
healthy after the deadline needs no operator. See
[the decision](hk:doc/decisions/2026-12-02/pw-7870-split-at-grant) (item 3).

What the supervisor cannot observe stays fenced until an operator repairs it:
a journal it cannot read keeps launches out, because the node cannot tell what
state the selector is in.

### Mixed versions

The hub sends GRANT only to a node that advertises `node_release_arm_v1` in
its hello, and reserves a permit only for such a node. A node built before
the supervisor existed advertises only `node_release_v1`, is never granted,
and settles a staged attempt as `deferred` through STATUS.
