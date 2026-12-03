# R8 hub: presence, checks, and notification

## Scope and durability boundary

The hub runs on host `oci` as an always-on (by the operating assumption) relay for
live node presence and small operator-facing events. It is not a source of
record and deliberately has no persistence layer.

The durable split is fixed:

- **Supabase stage 2** retains file relay and the recipient's offline buffer.
- **Hub** owns live presence, node-local heartbeat check results, and optional
  operator notification while nodes are connected.

Consequently a hub outage must not block stage 1 or stage 2. A
`panewired` daemon reconnects in the background with exponential backoff from
one second to a maximum of 60 seconds. Hub events are bounded in memory and
may be dropped during an outage; that is intentional because they are not a
file-delivery path.

R6 has no command dispatch, shell execution, or remote task-launch endpoint.
Any command channel requires an allowlist policy design and a separately
reviewed future round.

## Server and credentials

Run the server only on loopback. The CLI rejects `0.0.0.0`, IPv6 wildcard, and
every host other than `127.0.0.1`.

```sh
panewire hub \
  --listen 127.0.0.1:9377 \
  --hub-auth /etc/panewire/hub-auth.env \
  --hub-grace 2m \
  --alert-nodes machine-a,machine-b
```

`--hub-auth` is an explicit regular file with mode `0600` (not a symlink). Its
non-comment entries are static node tokens (and, for services,
`HUB_SCOPES_<client>` lines — see [hub-scopes.md](hub-scopes.md)):

```sh
HUB_TOKEN_operator=replace-with-operator-token
HUB_TOKEN_machine-a=replace-with-machine-a-token
HUB_TOKEN_machine-b=replace-with-machine-b-token
```

`operator` is reserved: `HUB_TOKEN_operator` authenticates `/v1/nodes`,
`/v1/events`, and `panewire hub-status`. Each other `HUB_TOKEN_<id>` key
without a `HUB_SCOPES_<id>` line is a node machine ID for `/v1/agent`; its token also authenticates `/v1/lanes` scoped to that
machine's own lanes, and cannot authenticate any other operator endpoint.
Tokens are issued by an operator editing this file (`deploy/hub-token-mint.sh`
generates one); the hub reloads it when it changes. There is no enrollment
or token minting endpoint.

`--alert-nodes` is optional. When omitted, every authenticated node is
`watched`, preserving the R7 behavior. When supplied, it is a comma-separated
list of authenticated node machine IDs: listed nodes are `watched`; every
other authenticated node is `presence-only`. Presence-only nodes stay in the
presence API and status output, but never enter the presence or
heartbeat-check alert state machine. An empty, duplicate, reserved, malformed,
or unauthenticated ID rejects hub startup; correct the auth file or list before
restarting.

Once an hour the hub logs one `hub route hits` line per route it served since the
last line, with the route pattern and the count. Use these lines to tell whether a
route still has a reader; the hub has no access log. A websocket counts once, when
it connects, so a route with an open subscriber can show no line for an hour.
Judge a websocket route over a window that includes a hub restart, which makes
every subscriber reconnect.

Endpoints are:

| Endpoint | Authentication | Purpose |
| --- | --- | --- |
| `GET /healthz` | none | local health response |
| `GET /v1/health/database` | none | the hub's own database state: `200` or `503` ([hub-database-health.md](hub-database-health.md)) |
| `GET /v1/nodes` | `Authorization: Bearer` operator token | sorted presence list |
| `WS /v1/agent` | `X-Panewire-Machine-ID` plus that node's bearer token | node connection |
| `WS /v1/events` | operator bearer token | all-node event subscription |

The node list includes `machine_id`, `alert_class` (`watched` or
`presence-only`), `accepting` (the node's self-reported paper/standby-job
readiness, false when omitted), `connected_since`, `last_ping_ms` (the
non-negative elapsed milliseconds since the last node keepalive), and
`remote_meta` (the protocol version and peer address), plus `state`:
`connected`, `stale`, or `disconnected`. A WebSocket close marks a node
`disconnected` immediately. The hub marks a live connection `stale` after 30
seconds with no application keepalive and restores `connected` after a new
`ping` or `pong`.

The bearer token is never copied to logs, error responses, event payloads, or
status output.

The hub writes each alert to its log as a `hub alert` record: WARN for an
incident and INFO for a recovery. It records one
incident after a node has stayed `disconnected` or `stale` for `--hub-grace`
(two minutes by default). While that presence incident remains active, it
redelivers the down notification every 30 minutes, measured from the last
successful delivery; there is no reminder before the boundary. Reminders stop
as soon as the node is observed connected, and the hub sends one recovery after
two connected observations. A later distinct down incident starts a new
reminder interval. Each failed local check likewise needs two consecutive
heartbeat observations; its recovery also needs two healthy observations and
does not use presence-down reminders. Presence-down alert text contains the
machine ID, reason, check name, and the operator line
`REBOOT/UNLOCK NEEDED — fleet on <machine> is dead until a human acts`; recovery
and check messages retain their existing fields without that line.

A host that keeps finished panes also alerts, with no local check involved: a
node running the task pane sweep publishes `ended_panes` on its heartbeat (its
count of ended-job panes still open past a day, docs/pane-sweep.md) and the hub
raises one `ended_panes_open` incident per host while that count is above zero,
through the same two-observation debounce, then one recovery once it reads zero
twice. A heartbeat without the field changes nothing.

`--log-file PATH` is optional. When set, every hub log record is also
appended to that file. The hub opens it `O_APPEND|O_CREATE` and forces mode
`0640` at every startup — a pre-existing permissive file is tightened rather
than kept world-readable — and an unwritable path rejects hub startup.
The hub service user must own the file: the hub opens it `O_WRONLY` and then
re-applies `0640` with `chmod`, so a file owned by another user (even a
group-writable one) fails the chmod and rejects startup, which crash-loops
under `Restart=always`. The hub holds the descriptor open and never reopens
it, so rename-based logrotate leaves it writing to the rotated inode; use
`copytruncate` or restart the unit. Stderr (the journald stream under
systemd) is unchanged byte-for-byte, and the logger never prints token
values, so the file carries none either. The flag exists for hosts where the
journal is root-only and a non-root operator still needs the hub's own
words; reading hub logs on oci is covered
in [docs/runbooks/hub-log-access.md](runbooks/hub-log-access.md).

## Protocol

The WebSocket envelope is closed JSON. A node first sends:

```json
{"type":"hello","machine_id":"machine-a","version":"panewired-r10"}
```

One-shot event publishers may add `"transient":true` to hello. A transient
session can send events but never changes the machine's presence record.
An ordinary daemon may instead add `"accepting":true` to self-report that it
can receive paper or standby jobs; absence means false. Changing this value in
v1 requires reconnecting so the daemon sends hello again.

It can then send `{"type":"ping"}` and events:

```json
{"type":"event","kind":"heartbeat","payload":{"status":"alive","checks":{"disk":"ok","service":"fail"}}}
{"type":"event","kind":"note","payload":{"message":"operator-visible note"}}
```

The hub replies to node `ping` with `pong`, sends its own `ping` keepalive,
and accepts the node's `pong` response. A hub that is stopping sends `{"type":"redial"}` and
closes the socket; the node dials again at once ([hub-drain.md](hub-drain.md)). Unknown fields, malformed envelopes,
and unknown event kinds are ignored while an internal counter advances; they
do not disconnect an authenticated node. Authentication failures are rejected
before the WebSocket handshake.

After the existing watched-node presence grace period and second consecutive
observation confirm an incident, `/v1/events` emits exactly
`{"type":"failover","machine":"machine-a","phase":"down","emitted_at":"2026-09-01T08:00:04Z"}`.
The symmetric recovery confirmation emits the same fixed shape with `"phase":"up"`.
Presence-only nodes and heartbeat-check alerts never emit this event. It has no
payload, command, SSH, or credential field. `machine` is the global
`machine_id`; `emitted_at` is the hub's RFC3339 UTC emission timestamp. It is
audit metadata only and never suppresses Wake-on-LAN based on event age.

`panewired` sends a heartbeat event after connecting and alongside its
periodic ping. The heartbeat accepts only `status:"alive"`, a map of local
check names to `ok` or `fail`, and the optional node fields the protocol
defines (`host_load`, `host_memory`, `host_signals`, `readiness`, `sessions`,
`stall_detect`, `ended_panes`, `checkouts`); argv and command output never
leave the node.

## Node and operator clients

Node credentials also require an explicit mode-`0600` regular file:

```sh
HUB_MACHINE_ID=machine-a
HUB_TOKEN=replace-with-machine-a-token
```

Hub connectivity is off by default. Substitute your hub's public hostname for
`hub.example.invalid` wherever it appears, and add these options to the
existing node daemon invocation:

```sh
panewire daemon \
  --hub-url wss://hub.example.invalid \
  --hub-token-env ~/.config/panewire/hub-node.env \
  --hub-cf-env ~/.config/panewire/hub-cf-access.env \
  --hub-accepting \
  --checks-config ~/.config/panewire/checks.json
```

In production `--hub-url` must be a `wss://` base URL. The daemon appends
`/v1/agent`, maintains the outbound connection, and emits a constant warning
on retry without exposing a URL response or token. It does not read a default
credential path.

When the Cloudflare Access application uses Service Auth, `--hub-cf-env` is
the explicit optional mode-`0600` regular file (not a symlink) containing:

```sh
CF_ACCESS_CLIENT_ID=replace-with-access-service-client-id
CF_ACCESS_CLIENT_SECRET=replace-with-access-service-client-secret
```

The daemon sends those values only as `CF-Access-Client-Id` and
`CF-Access-Client-Secret` on each WebSocket upgrade request. They are never
printed or logged. Omit the flag when the hub does not require Cloudflare
Access Service Auth.

`--checks-config` is optional and local to that node. Its simple JSON schema
contains only a `checks` array of `{name, argv, timeout}` values. The file is
explicit, regular, and not a symlink. A check result is `ok` or `fail`; command
output is discarded.

For an operator, create another explicit mode-`0600` file:

```sh
HUB_MACHINE_ID=operator
HUB_TOKEN=replace-with-operator-token
```

Then request the human-readable status table:

```sh
panewire hub-status \
  --hub-url https://hub.example.invalid \
  --hub-token-env /safe/operator/hub-operator.env \
  --hub-cf-env /safe/operator/hub-cf-access.env
```

`hub-status` uses the same optional Access env format and sends its two values
only as headers on the HTTPS request.

### Operator session find

`panewire find` is the everyday locator: it resolves a pane on this host
through herdr and, when the fleet hosts config carries a `[hub]` operator
credential (`operator_token_env` or `hub_token_env`), also asks the hub where
the same name lives on every other host — matching session `agent_name`,
`label` and `display_label` from `/v1/nodes`, `job_id` from `/v1/jobs`, and
lane names from `/v1/lanes`. Every match line prints `machine=` next to
`pane_id=` so the operator knows which host to point `panewire prompt` at;
`--pane-only` prints the bare pane id for a local match and
`machine:pane_id` for a remote one. Node hosts without an operator credential
keep the local-only lookup, and each hub projection that fails is a stderr
warning rather than a silent gap.

`panewire fleet-census find` locates sessions by canonical agent name across the
session snapshots that nodes already publish through `/v1/nodes`. It issues
exactly one authenticated `GET /v1/nodes` through the same credentialled
client as `hub-status` — the same origin pinning, redirect refusal, and
bounded body — and never reads panes, prompts, or terminal output itself.

```sh
panewire fleet-census find <label> \
  --hub-url https://hub.example.invalid \
  --hub-token-env /safe/operator/hub-operator.env \
  --hub-cf-env /safe/operator/hub-cf-access.env
```

The search key is `agent_name` — the canonical agent identity nodes copy
byte-for-byte from `agent.list.name`. Matching is exact by default;
`--contains` opts into substring matching. Neither mode ever searches
`display_label` (tab-join display context) or the legacy `label` field, and a
session without an agent name can never match. `--machine <machine-id>`
narrows the lookup to one hub-returned node and fails when the response does
not contain it. `--json` renders the typed result (`query`, `scope`,
`fetched_at`, `matches`, `coverage`, `outcome`) for automation; the default
renderer is a human-readable table of the same data.

Each match row separates identity from display context: `agent_name` is the
canonical key, `display_label` is tab-derived display text, `label` is the
legacy field kept for compatibility, and `label_source` records its
provenance as `agent_name`, `tab_label`, or `missing`. Sessions with no
agent name stay visible as per-node `unnamed` counts in `coverage` so an
empty match list is never mistaken for an empty fleet.

The result is scoped to `hub_returned_nodes`: it describes only the nodes the
hub returned for this request, never a fleet-wide guarantee. `coverage`
counts how many of those snapshots are trustworthy and carries one of six
per-node states: `UNOBSERVED` (no snapshot reported), `COLLECTOR_UNAVAILABLE`
(the node's collector reported `unavailable`), `OBSERVED_EMPTY` (a fresh,
complete, empty session list), `INVALID_SNAPSHOT` (a malformed or
contract-violating snapshot), `STALE` (a disconnected node, stale flag, or a
`received_at` older than 120 s or in the future), or `PARTIAL` (a truncated
snapshot that may hide matches).

The `outcome` is `FOUND` or `NO_MATCH` only when every returned node is fully
observed; a `NO_MATCH` therefore means "no returned node reported this
label", not "the label exists nowhere". Any coverage gap produces `PARTIAL`
with a nonzero exit (7), and found matches are still listed alongside the
uncertainty. Transport, decode, and credential failures produce `ERROR` with
the existing nonzero boundaries.

`--hub-accepting` is optional and defaults to false. It is only a node
self-report shown by `/v1/nodes` and `hub-status`; it does not create a job
API or mutate a running connection. Remove or add it and restart/reconnect the
daemon to change the value.

### R10.5 fixed RPi Wake-on-LAN

The only action-capable hub client configuration is an explicitly fixed RPi
Wake-on-LAN target. Add both flags to that RPi's existing daemon invocation:

```sh
panewire daemon \
  --hub-url wss://hub.example.invalid \
  --hub-token-env /etc/panewire/rpi-hub-node.env \
  --failover-wake-on machine-a \
  --failover-wake-mac 02:1a:2b:3c:4d:5e
```

Both flags are required; a missing mate, an empty value, an invalid machine
ID, or a malformed/non-EUI-48 MAC rejects daemon startup. The client consumes
only the fixed `failover` shape from `/v1/agent`. A matching `down` sends one
pure-Go UDP broadcast magic packet to `255.255.255.255:9` (six `FF` bytes then
the target MAC 16 times). Repeated matching `down` events are ignored until a
matching `up` re-arms it. The event never chooses a target, a MAC, a UDP
destination, an argument, or a command; this path has no shell-out or remote
execution facility.

## Deployment checklist (host oci)

The hub runs on host `oci`. History: the hub ran on the former host ncp until
it moved off that host (hk 4893), and ncp was returned on 2026-11-24.

1. On `oci` the hub runs as the systemd unit `panewire-hub.service` under user
   `opc`, with `Restart=always` and `TimeoutStopSec` of 45 s or more so the
   SIGTERM drain can finish (see [hub-drain.md](hub-drain.md)). A wrapper loads
   its secrets from Infisical at start, and its final command must pass
   `--listen 127.0.0.1:9377` and `--hub-auth <0600 regular file>`. Keep secret
   values out of the unit file and the command line. A unit that still passes
   `--hub-tg-env` refuses to start: drop that flag before deploy (hk 4442).
2. The hub listens on loopback `127.0.0.1:9377`. Verify locally with
   `curl http://127.0.0.1:9377/healthz`.
3. Configure `cloudflared` on `oci` to map the hostname `hub.example.invalid`
   to `http://127.0.0.1:9377`. The hub itself remains loopback-only; do not
   open a firewall listener for port 9377.
4. Create a Cloudflare Access application for `hub.example.invalid` before
   distributing node flags. Restrict it to the approved machines/service
   identities. The hub's static bearer authentication remains required behind
   Access, so Access is a network gate rather than a replacement for node
   identity.
5. On each Mac, write its own node env file and, for Service Auth, its separate
   Access env file with mode `0600`; add
   `--hub-url wss://hub.example.invalid --hub-token-env … --hub-cf-env …
   --checks-config …` to the existing daemon launch configuration, and restart
   the daemon. Verify with the operator
   `hub-status` command and an Access-authenticated `/v1/events` client.

The deployment assumes `oci` is the intentionally always-on hub for
this R7 scope. It is still not a durable data authority: recovery is simply
restart the service/tunnel, while Supabase retains offline files.
