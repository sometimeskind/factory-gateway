# factory-gateway

The homelab's tool gateway (homelab#3241, chunk 1 of homelab#3699). The operator presses
`run` on a `kubectl` item on the board (`sometimeskind/factory-board`). This process takes
the run, makes the API call that the item's typed fields describe, once, and records the
result on the item. No agent holds its credential, and it runs no `kubectl` binary.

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

## Settings

| Variable | |
|----------|-|
| `FACTORY_GATEWAY_BOARD_URL` | The board's MCP endpoint on the **private gateway** (`https://board-ext.prins.id/mcp`), never the board's Service: the board accepts a static token only on the route that sets `X-Factory-Board-Route: private` |
| `FACTORY_GATEWAY_BOARD_TOKEN` | The raw `process:gateway` token; the board holds its SHA-256 (`FACTORY_BOARD_GATEWAY_TOKEN_SHA256`) |
| `FACTORY_GATEWAY_POLL_SECONDS` | Default 5, from 1 to 300 |
| `FACTORY_GATEWAY_METRICS_PORT` | Default 9090 |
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
