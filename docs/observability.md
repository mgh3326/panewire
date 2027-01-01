# Observability

Fleet-event v1 lines and Sentry fingerprints for the spawn, relay and job-result
failures that would otherwise leave no trace. The record shape, redaction and
Alloy pipeline are in `deploy/alloy/README.md` ("Fleet events"); the hub's spawn
telemetry is in [durable spawn operations](hub-spawn-operations.md).

All lines are written by `panewire` (the hub or a node) to
`$XDG_STATE_HOME/panewire/events/fleet-events.jsonl`. Only `host`, `tool`, `kind`
and `outcome` become Loki labels; `job`, `reason` and `detail` stay in the line
and are read with `| json`.

## Fleet events

| `kind` | `outcome` | `reason` | Writer | When |
| --- | --- | --- | --- | --- |
| `relay` | `delivered` | the relay kind (`lane.event`) | hub | a node proved the row reached its pane |
| `relay` | `dropped:<reason>` | the drop code (`working_wait_expired`, `inject_failed_max_attempts`, `maybe_in_pane`, `lane_rerouted`, `job_ended`, a stale-lease code) | hub | a node gave up on a held row |
| `relay` | `unconfirmed:<reason>` | the first token of the report (`maybe_in_pane`, `ack_timeout`, ...) | hub | a node reported it could not prove delivery, or its ack window expired |
| `spawn_held` | the held branch (`succeeded_pane_held`, `failed_pane_held`, `recordless_pane_held`, `failed_record_missing`, `hk_read_error`, ...) | the pane-probe reason (`pane_listed`, `node_unreachable`, `not_probed`, ...) | hub | a reclaim refused to release a role reservation |
| `job_result` | `conflict` | `different_result` | node | a later `done --result` met a different stored result; strict CLI completion exits 75 and keeps the stored result |
| `job_result` | `missing` | `no_result` | node | a reviewer's completed `done` carried no result |
| `placement_shadow` | `agree`, `order_differs`, `disagree` or `shadow_error` (the worst of the arms) | the work class (`light`, `heavy`) | node | the spawn engine ranked the hosts for a job; the line compares the live order with the shadow arms and changes nothing live. See [Shadow comparison](placement.md#shadow-comparison) |
| `quota_reading` | `ok` or `stale` | the pool | hub | once an hour, one line per account and window; `stale` is one line for a recorded account with no fresh reading. See [Quota history](quota-history.md) |
| `quota_reset` | `ok` | the pool | hub | a window of six days or longer reset; sent after the record is written |
| `quota_week` | `ok` | the ISO week | hub | the first pass of an ISO week (Asia/Seoul); `detail` is the unused share per pool |

`quota_reading` and `quota_reset` lines carry a `quota` object
([fields](quota-history.md#events)).

Strict CLI `done --result` completion write refusals write one
`job.record_failed` event with `{op:"completed", reason:<token>}` and print the
same safe token to stderr. Tokens are
`secret_like_content[:<pattern>]`, `terminal_without_result`,
`result_conflict`, `job_escalated`, `job_lost`,
`no_spawn_evidence`, a validated hk code (`[a-z0-9_]{1,64}`), `http_<status>`,
`hk_unreachable` or `hk_unconfigured`. A secret pattern is included only
when it matches `[a-z0-9_]{1,40}`. The response body and hk refusal reason are
never logged. The completion receipts `done` writes are in
[config.md](config.md#completion-receipts).

A `placement_shadow` line carries `job`, `request_id` when known, and a `shadow`
object: `role`, `work_class`, `live` (the live order), `arms` (a map of arm name
to `outcome`, `first`, `order` and `shadow_error`), `inputs` (one row of
readings per host), `load_measure`, and optional `accounts`. `accounts` has one
row for each unchosen account candidate, with its account key, pool, holder
hosts, and sorted distinct reasons across its rungs. A pool-wide hold with no
resolved account has an empty account key. Request-filtered rungs are omitted.
The list is sorted by pool and account key and capped at 16 rows; each row has
at most eight reasons. Orders and inputs are cut at 16 hosts (`truncated`).
Loki labels stay `kind` and `outcome`; read the arms and account reasons with
`| json`.

## Grafana에서 차트로 보는 kind

`deploy/grafana/fleet-dashboard.json`은 다음 kind를 차트로 표시합니다:
`spawn`, `placement`, `spawn_held`, `quota_gate_shadow`, `quota_pools_shadow`,
`node_spawn`, `quota_observation`, `reviewer`, `review`. 최근 실패 로그 패널은
이 kind 목록에 한정하지 않고 실패 outcome을 표시합니다.

배치 후보의 `candidates`와 자동 선택의 `selection`은 이벤트 안의 배열입니다.
현재 LogQL은 배열 원소마다 별도 시계열을 만들지 못하므로 대시보드는 제외
결과가 담긴 배치 원본 행을 보여 주며, 후보 호스트·결과별 건수로 해석하면 안
됩니다. refusal 패널과 alert는 coordinator가 기록한 `request_id`가 있는 `spawn`
결과만 세어 같은 호스트에 기록될 수 있는 노드 측 `spawn` 거절을 제외합니다.
`request_id`가 없는 `kind=spawn` 거절은 별도 진단 패널에 표시하며, 직접 CLI 실행과
허브 실행 노드의 기록이 포함될 수 있어 고유 시도 수로 해석하면 안 됩니다.
배치 차트는 노드가 쓴 `placement` 성공 행(`outcome=placed`, `request_id` 없음)을
`chosen` 호스트별로 셉니다. 성공 행은 실행 노드가 쓰며 reason이 항상 `forced`라서
순위 정보가 없습니다. 배치 결정 패널은 같은 성공 행을 기록한 호스트별 `placed`와
허브가 `request_id`와 함께 쓴 최종 `refused` 행을 비교합니다. 허브는 최종 거절만
기록하므로 `refused` 행의 호스트 이름은 허브 이름입니다. 현재 완료 이벤트가 없으므로
완료 수를 나타내지 않습니다. `Fleet events by host` 패널은 `source="fleet_events"`
행 전체를 호스트별로 세며, 작업을 실행하는 호스트가 이 패널에 행이 없으면 그 호스트는
이벤트를 보내지 않은 것입니다 (`deploy/alloy/README.md`의 "Fleet events").

`relay` lines are emitted for worker lanes (a lane whose route names a parent)
and design lanes (a lane another route reports to). There is one line per row
outcome, not one per retry. `detail` names `lane=`, `machine=`, `pane=` and the
harness when the node reported one.

## Sentry

Reporting uses the `panewire` project, `Environment=fleet`, level `warning`.
Only these states send an event; every other failure stays a journal line or a
fleet event.

| Fingerprint | Tags | When |
| --- | --- | --- |
| `relay-dropped/<reason>/<harness>` | `job`, `lane`, `machine`, `pane`, `reason`, `harness` | a relay row was dropped for a worker lane for a failure reason; `harness` is `unknown` when the node could not read it. The routine `job_ended` and `lane_rerouted` drops stay fleet events only |
| `relay-dropped-batch/<verdict>/<harness>` | `job`, `lane`, `lanes`, `machine`, `pane`, `reason`, `evidence`, `harness`, `member_count`, `replay_source` | one warning for an uncertain batch of two or more rows on a hub that advertises `relay_uncertain_batch` (a batch whose members name no lane warns too, with an empty `lane` and `lanes`); it replaces the per-row `relay-dropped` warnings of its members. A hub without the feature (a base build) gets per-row warnings instead. See [relay-harness-delivery.md](relay-harness-delivery.md#uncertain-batches) |
| `spawn-held-loop/<branch>` | `role_key`, `branch` | the same `role_key` was held five times in 30 minutes; at most one event per `role_key` per hour |
| `job-result-conflict` | `job` | a `done --result` conflicted with the stored result |
| `spawn/<stage>/admission_refused:<class>` | `stage`, `reason`, `request`, `attempt` | an admission refusal before a host was bound; `<class>` is the refusal table's code (`seat_policy_missing`, `quota_catalog`, `containment_required`, ...), or `other` when the table does not classify the text |

The existing `SPAWN_FAILED` fingerprint keeps `<stage>` and a normalized reason;
the admission class splits the former single `admission_refused` group. Free
refusal text never enters a fingerprint, a tag or an event message.
