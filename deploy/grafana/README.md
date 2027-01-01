# Fleet observability dashboard and alerts

Grafana as code for the fleet events that Alloy ships to Loki (see
`../alloy/README.md`, "Fleet events"). Provisioning is manual: the desk applies
these files once after merge and again whenever they change.

| File | What |
| --- | --- |
| `fleet-dashboard.json` | Dashboard `fleet-observability`; the panels are listed below. |
| `fleet-alert-rules.json` | Rule group `fleet-observability` in folder `fleet-observability`; the rules are listed below. |
| `apply.sh` | Idempotent apply: creates the folder (tolerates an existing one), then overwrites the dashboard and the rule group by uid. |

대시보드 패널:

- `request_id`가 있는 hub coordinator의 spawn 최종 거절을 호스트·사유별 집계 (`spawn`); 같은 호스트의 노드 거절 기록은 제외
- `request_id`가 없는 node-side `spawn` 거절 기록은 진단용 별도 표시; 직접 CLI와 허브 실행 노드 기록을 포함할 수 있어 고유 시도 수가 아님
- 선택 호스트별 배치 (`placement`, `outcome=placed`); request_id가 없는 노드 성공 기록만 세며 순위 정보는 없음
- 호스트와 사유별 placement 거절 (`placement`, `outcome=refused`)
- `spawn`의 `outcome=stuck` 및 `spawn_held` 분기별 추이
- kind별 quota shadow 합의 결과 (`quota_gate_shadow`, `quota_pools_shadow`)
- 후보 제외 배열이 포함된 배치 기록 로그; LogQL이 배열을 후보별 행으로 펼치지 못해 호스트·결과별 집계 대신 원본 배열을 표시
- 호스트별 배치 결정 (`placement`): `placed`는 노드의 request_id 없는 성공 기록, `refused`는 허브의 request_id 있는 최종 거절 기록(호스트 이름은 허브); 완료 수가 아님
- 호스트별 fleet event 수 (`source="fleet_events"` 전체); 작업을 실행하는 호스트가 여기에 없으면 이벤트가 전송되지 않은 것 (`../alloy/README.md`, "Fleet events")
- review 결과;
- reviewer별 실패;
- outcome이 `refused` 또는 `failed`인 node spawn 거절 (`node_spawn`)
- 거절 시점의 quota observation 경과 시간;
- 최근 실패 로그.

대시보드가 집계하는 fleet-event `kind`는 `spawn`, `placement`, `spawn_held`,
`quota_gate_shadow`, `quota_pools_shadow`, `reviewer`, `review`, `node_spawn`,
`quota_observation`입니다. 최근 실패 로그 패널은 `kind`를 제한하지 않고 실패
`outcome`을 선택합니다.

The rule group has these rules:

| Rule | Fires when |
| --- | --- |
| Repeated spawn refusals | `request_id`가 있는 hub coordinator `spawn` 기록에서 같은 사유의 거절이 30분 동안 3건 초과일 때 발생합니다. |
| Review missing | No reviewer produced a pass within 1 h. Dashboard only: the rule keeps evaluating, but its notification goes to the `empty` receiver, so it never reaches Discord (operator 544 A). Lost reviews are re-run automatically, and Discord stays for down, money and order alerts (decision 169). |
| Reviewer failing repeatedly | The same reviewer on the same fleet host fails 3 or more times within 2 h. |
| Quota observation stale | A refusing quota observation is older than 30 min (`age_min`). |
| Fleet events pipeline silent | No fleet event reached Loki in 6 h. |

"Reviewer failing repeatedly" groups by `host` and `reviewer`. `host` is the
fleet machine id of the mergewake host that recorded the failure (see
`../alloy/README.md`). `reviewer` comes from the event's `detail`
(`reviewer=`). For a headless reviewer it is the mergewake review profile,
which ran on that host. For a panewire pane it is the transport, `panewire`
(`runtug` in older events): mergewake spawns the pane with `-m auto` and
`--host auto`, and its event does not record the profile or the host that
panewire chose. Keying pane failures by profile and pane host needs mergewake
to add both to the reviewer event's `detail` when the spawn result names them.

The rules count events, so "no data" is the healthy state for the first four,
and they keep `noDataState: OK`. A dead pipeline (alloy down, missing grants,
a writer bug) would leave all of them OK forever. The fifth rule catches that
case with `absent_over_time`, which returns a value only when nothing arrived.
Grouping labels that a line lacks become `unspecified`, never an empty
string.

Precondition: the stack's notification policy tree must have a receiver named
`empty`. `fleet-review-missing` sets `notification_settings.receiver: "empty"`
so it evaluates without notifying Discord. A missing `empty` makes Grafana
reject the group PUT, and then none of the five rules is updated. The receiver
lives in the policy tree, which is not in this repo; check it before applying.
On the stack as read 2026-11-27 (brief fact, not re-read in this change), the
notification policy root receiver is `empty` with no integrations. Without a
live read, the warning in `apply.sh` (below) is the check. The policy tree is
also outside `apply.sh`, so only the desk can change it.

```sh
./apply.sh --dry-run    # prints each request and body; reads no credentials
GRAFANA_CLOUD_URL=https://<stack>.grafana.net GRAFANA_CLOUD_SA_TOKEN=<token> ./apply.sh
```

`GRAFANA_CLOUD_SA_TOKEN` is a Grafana service-account token. The writes need
the Editor role; with a lower role, `apply.sh` stops at the first write and
says so. `apply.sh` passes the token to curl through a mode-0600 header file,
never on the command line.

The Loki data source uid is looked up with `GET /api/datasources`:

- with one data source of type `loki`, that one is used;
- with several, the one named `grafanacloud-*-logs` is used;
- otherwise the script stops and lists the names it found.

`apply.sh` needs `curl` and `python3`.

Thresholds (3, 1 h, 2 h, 30 min) are plain numbers in `fleet-alert-rules.json`.
Edit them there and re-apply.
