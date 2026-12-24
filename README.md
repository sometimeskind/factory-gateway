# factory-gateway

The homelab's tool gateway (homelab#3241, chunk 1 of homelab#3699). The operator presses
`run` on a `kubectl` item on the board (`sometimeskind/factory-board`). This process takes
the run, makes the API call that the item's typed fields describe, once, and records the
result on the item. No agent holds its credential, and it runs no `kubectl` binary.

It also serves the factory's runs an MCP that knows which run is calling
([Run identity](#run-identity), homelab#3991, chunk 2 of homelab#3699). That MCP has
two tools, `whoami` and `factory_history`, and touches nothing on the cluster yet.

## What it runs

| Verb | The call | RBAC (homelab `kubernetes/gateway-rbac/`) |
|------|----------|-------------------------------------------|
| `rollout restart` | Strategic merge patch of the pod template's `kubectl.kubernetes.io/restartedAt` on a Deployment, StatefulSet or DaemonSet | `patch` on those |
| `create job` | Read the CronJob, then create a Job from its `jobTemplate`, owned by the CronJob and annotated `cronjob.kubernetes.io/instantiate: manual`, as `kubectl create job --from` does | `get` cronjobs, `create` jobs |
| `annotate` | JSON merge patch of `argocd.argoproj.io/refresh` (`normal` or `hard`) on an Application in `argocd` | `patch` applications, in `argocd` only |

Nothing else. `delete` was dropped from the first path (homelab#3241, 2026-12-10): the board
refuses `run` on a `delete` item, and so does the gateway.

## The rules

- **It trusts nothing the board sends** (`factory_gateway/actions.py`). The board checked
  the item when it was written and when `run` was pressed. The gateway checks it again:
  - The item is a `kubectl` item, and `break_glass` is `false`.
  - The verb is one of the three.
  - Every field matches its own rules: DNS names, the workload kinds, a Job name that fits a
    label, no extra keys.
  - No restart or Job is in a protected namespace, and a refresh is in `argocd` only.

  A refusal names the field, never the value.
- **Admission is the guard, not this check.** homelab#3712's `gateway-guard` limits each
  write to the fields its verb needs, and denies the protected namespaces whatever this code
  does. The namespace list here mirrors the policy's so that a refusal is clear and costs no
  call (`tests/test_actions.py` pins it).
- **A run is made once.** A run that failed, or whose call did not complete, is not tried
  again: a second `create job` duplicates the work, and `run` authorises one execution. The
  item stays open with the error, and the operator closes it or asks for a new item.
- **Recording is retried, running is not.** If `record_run` doesn't reach the board, the
  record is kept in memory and sent again each poll until the board takes it. If the board
  answers with an error, it is not sent again. If the process dies holding one, the run
  stays `running` on the board, for the operator to close.
- `list_runs` hands out every run asked for (up to 50) and marks them all running at once,
  so a crash mid-batch leaves the rest running too. The operator presses `run` one item at
  a time, so a batch is rarely more than one.

## Exit statuses

As the board shows them on the item, with at most 20 output lines of 300 characters:

| Status | Meaning | The item |
|--------|---------|----------|
| 0 | The call succeeded; the line is kubectl's (`deployment.apps/press restarted`) | Closed as done |
| 1 | The API refused the call (its Status message), or it did not complete (it may have taken effect) | Stays open |
| 2 | The gateway refused it on its own check; nothing was called | Stays open |

## Run identity

A factory run calls the gateway as itself, on `/mcp` of the MCP port, with the gateway
token its claim came with as the bearer (`factory-board`'s README, "A run's gateway token").

- **The gateway holds no list of tokens.** It asks the board (`whose_token`, as
  `process:gateway`) and serves a caller only while the board answers `claimed`: the run's
  item is open and its claim runs. Its trust in a run ends when the claim does.
- **Refused:** a token the board does not know, a run's board token (the board answers that
  it was minted for the board), a gateway token whose claim ended, an empty or oversized
  bearer, and every token while the board can't be asked or its answer can't be read.
- **Asked twice.** The HTTP layer checks every request of a session, and keeps a `claimed`
  answer for `FACTORY_GATEWAY_TOKEN_KEEP_SECONDS` (under the token's SHA-256), so one call
  is not three questions. Every tool then asks the board again itself, and never uses a
  kept answer: nothing a tool does rests on an answer older than its own call.
- **A token is never logged.** A refusal logs `[GATEWAY] token refused audience=<audience>`
  and counts under the same label: `board` for a token minted for the board, `unknown`,
  `gateway-ended` (with the run), `empty`, or `unverified` when the board could not be
  asked. The MCP's listener writes no access log, and a failed `whose_token` keeps only the
  kind of failure.
- **`whoami`** answers `{"run", "stage", "item"}` and writes one JSON line,
  `{"event": "whoami", "run", "stage", "item"}`.
- **`factory_history`** (homelab#3540) answers an assess run with what the factory did in a
  window of at most 30 days: its runs' records and its closed items (`factory-board`'s README,
  "The factory's history"). The gateway passes the run its token names, never one the caller
  gives, and refuses any other stage; the board checks again that the run holds a live assess
  claim. The board checks the query too, and its refusal reaches the run as it is. Each call
  writes one JSON line, `{"event": "factory_history", "run", "stage", "item", "outcome"}`. The
  outcome is `answered`, with the row counts `claims` and `items` beside it, `refused` (another
  stage, or the board refused the query or the run) or `failed` (the board could not be asked).
  Nothing that was asked or read is logged, nor the board's words. A token the board does not
  accept is logged as any refused token, and arguments that don't fit the tool are FastMCP's
  own warning.

## The run event

One JSON line per run on stdout, for Loki. homelab's `cluster-actions.log` appender on pilot
(#3241 step 6) reads these lines:

```json
{"event": "run", "item": "abcdefgh", "verb": "rollout restart", "namespace": "widgets",
 "target": "deployment/press", "requested_by": "human:tom",
 "requested_at": "2026-12-10T15:59:00+00:00", "exit_status": 0, "outcome": "succeeded",
 "recorded": true}
```

- `outcome` is `succeeded`, `failed` or `refused`.
- On a refused run, `namespace` and `target` are `null`. `verb` is also `null` unless it is
  one of the three or `delete`. Nothing else the board sent reaches the log.
- A record sent again later logs `{"event": "recorded", "item": "…"}`.

The other lines are plain text and start with `[GATEWAY]`.

## Metrics

On `:9090/metrics`:

| Metric | |
|--------|-|
| `factory_gateway_last_good_poll_timestamp_seconds` | When `list_runs` last answered; the liveness signal for an alert |
| `factory_gateway_poll_failures_total` | Failed `list_runs` calls |
| `factory_gateway_runs_total{verb,outcome}` | Runs taken, by verb and outcome |
| `factory_gateway_unrecorded_runs` | Runs that ended and that the board has not taken a record of yet |
| `factory_gateway_tokens_refused_total{audience}` | Bearer tokens the runs' MCP refused, by the token's audience |

## Settings

| Variable | |
|----------|-|
| `FACTORY_GATEWAY_BOARD_URL` | The board's MCP endpoint on the **private gateway** (`https://board-ext.prins.id/mcp`), never the board's Service: the board accepts a static token only on the route that sets `X-Factory-Board-Route: private` |
| `FACTORY_GATEWAY_BOARD_TOKEN` | The raw `process:gateway` token; the board holds its SHA-256 (`FACTORY_BOARD_GATEWAY_TOKEN_SHA256`) |
| `FACTORY_GATEWAY_POLL_SECONDS` | Default 5, from 1 to 300 |
| `FACTORY_GATEWAY_METRICS_PORT` | Default 9090 |
| `FACTORY_GATEWAY_MCP_PORT` | The runs' MCP, default 8000 |
| `FACTORY_GATEWAY_MCP_HOST` | Default empty: every address of both families |
| `FACTORY_GATEWAY_TOKEN_KEEP_SECONDS` | How long the HTTP layer keeps a `claimed` answer; default 5, from 0 (ask every time) to 30 |
| `KUBERNETES_SERVICE_HOST`, `_PORT` | Set by the kubelet; the token and CA come from the pod's ServiceAccount mount, read for every call |

A missing or bad setting, or a missing ServiceAccount mount, stops it with status 2 before
it polls. SIGTERM is waited on between polls, so a run that started is recorded first.

## Develop

Everything runs in the image's dev stage with podman: `just lint`, `just typecheck`,
`just test`, `just image-check`, and `just check` runs them all, as CI does. CI pushes
`ghcr.io/sometimeskind/factory-gateway` on a merge to `main`, labelled with
`org.opencontainers.image.revision`. homelab pins the image by digest.

Every PR needs the operator's approval of its head (`approve_every_pr` in homelab's
`factory/factory.toml`, and `CODEOWNERS`, which homelab's `github/` manages).
