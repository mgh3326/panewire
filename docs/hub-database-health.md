# Hub database health

The hub keeps its state in a database (`PANEWIRE_HUB_DATABASE_URL`, see
[hub-mysql.md](hub-mysql.md) and [hub-postgres.md](hub-postgres.md)). Its alerts
and its lane notices are rows in that same database, so when the database fails
the hub cannot report the failure through them. This page is the contract for
how the hub watches its own database and reports it out of band (hk 8177).

## The probe

With a database store, the hub pings its database every 30 s, each ping with a
10 s timeout on the wall clock. A ping that fails is counted; after two failed
pings in a row the database is `unavailable`. That declaration lands about 30 s
after the first failure, inside the two minutes the contract allows.

The state is one of:

| State | Meaning |
| --- | --- |
| `ok` | the latest ping answered, or fewer than two in a row failed |
| `unavailable` | two or more pings failed in a row; `since` is the first failed ping, `cause` the latest failure |

## Logs

Each transition is logged once, at the level shown:

| Line | Level | When |
| --- | --- | --- |
| `hub database unavailable` | ERROR | `ok` becomes `unavailable`; carries `since` and `cause` |
| `hub database still unavailable` | ERROR | while `unavailable`, at most once every 15 minutes, not per failed ping |
| `hub database available again` | INFO | `unavailable` becomes `ok`; carries `since`, `duration` and `cause` |

`cause` is a reduced text, never the driver's raw error. For a certificate the
pinned CA does not verify, it names the failure and the certificate the server
presented:

```
hub database connect failed: certificate not signed by the pinned CA (presented: issuer CN=MySQL_Endpoint_CA, notBefore 2026-12-02T19:29:09Z, sha256 9B:63:C1:…)
```

The fingerprint in the line is the full 32-byte SHA-256 of the presented
certificate, shown here cut short.

The failure classes are `not signed by the pinned CA`, `expired`,
`not yet valid` and `not verified`. The presented facts are the issuer common
name, the leaf's `notBefore` and its SHA-256 fingerprint. A line never names the
host, port, user or database. An error the database layer does not recognise
reduces to its Go type only, as before.

## Recovery notice

On recovery the hub sends one lane notice to its loops owner lane
(`--loops-notice-lane`, default `panewire-design`; see [loops.md](loops.md)). Its text names the
`since`, `until`, the duration and the `cause`. The notice is a lane event, so
it needs the database: it is sent only after a ping that succeeds, and a notice
that does not persist is retried on the next successful ping. One outage gets
one notice; nothing is sent while the database is down.

## `GET /v1/health/database`

An out-of-band answer for an external heartbeat. It needs no more authority than
`GET /healthz`: no token.

| Database | Status | Body |
| --- | --- | --- |
| usable | `200` | `{"state":"ok"}` |
| unavailable | `503` | `{"state":"unavailable","since":"2026-12-02T19:37:58Z","cause":"hub database probe failed (*net.OpError)"}` |

The body holds nothing that a reduced log line does not hold. During a drain
(see [hub-drain.md](hub-drain.md)) this route answers the drain's own `503`
like the other routes, except `GET /healthz`.

An external heartbeat should require `200` from this route, not only `/healthz`:
`/healthz` answers while the database cannot be used. Wiring that heartbeat is
the operator's, not the hub's.

`GET /healthz` keeps its pinned bytes and does not change.
