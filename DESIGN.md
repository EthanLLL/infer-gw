# infer-gw — design (agreed and built 2026-11-23)

Elixir service in front of the Oregon GPU workers. It speaks the vLLM-Omni API, holds requests while a worker
boots, launches workers with CreateFleet and terminates idle ones. It knows models and endpoints, not tenants or
user preferences (those belong to Loom Air). Cold-start UX (pre-recorded fillers, warm on dial) is Loom Air's job.

## API

- `POST /v1/audio/speech` — buffered and streaming (`stream: true`); `model` selects the pool, missing body
  fields are filled from the model's `defaults`.
- `GET /v1/audio/voices?model=…` — proxied to a ready worker of that model.
- `POST /gw/warm {"model": id}` → `200 {"ok": true}`. Counts as activity (resets the idle timer); launches a worker
  if there is none.
- `GET /gw/status?model=id` → `{model, queued, launching, workers: [{id, state, type, az, lifecycle, ip,
  inflight, slots, up_s, idle_s}]}`.
- Only a model's `routes` are proxied. Errors in the OpenAI shape `{"error": {message, type, code}}`:
  401 bad key, 404 unknown model/route, 502 worker failed, 503 + `Retry-After` on queue timeout. 429 is kept for
  per-key limits later.
- Not in v1: ASR, voice upload, tenants, one instance serving several models, spot interruption drain.

## Configuration

- The gateway's own settings — HTTP listen address/port, AWS region, launch template, subnets, path of the keys
  file — are Elixir config (`config/runtime.exs`, from env), like any Phoenix/Elixir app.
- `models.json`, read at start, one entry per model; nothing per model is hardcoded:

```json
[{"id": "step-audio-editx",
  "port": 8000, "health": "/health",
  "routes": ["POST /v1/audio/speech", "GET /v1/audio/voices"],
  "defaults": {"extra_params": {"temperature": 0.85}},
  "instance_types": ["g7.2xlarge", "g7.4xlarge", "g6e.xlarge", "g6e.2xlarge", "g6.xlarge", "g6.2xlarge"],
  "capacity": ["spot", "on-demand"],
  "max_instances": 1, "slots_per_instance": 1,
  "queue_timeout_s": 300, "request_timeout_s": 120, "boot_timeout_s": 600, "idle_ttl_s": 1200,
  "health_interval_s": 5, "health_failures": 3}]
```

`max_instances` and `slots_per_instance` default to 1.

## Processes

```
Gw.Application
├─ Task.Supervisor Gw.Tasks     AWS calls and health checks; results come back to the Pool as messages
├─ Gw.Pool <model>              one GenServer per model; sole owner of its machines and queue
└─ HTTP server                  one process per request; it proxies worker → client itself (Finch)
```

No process per machine: a machine is an entry in the Pool's `workers` map, its state machine a `state` field
(`:booting → :warming → :ready`, `:draining` reserved). Plain GenServers, no gen_statem.

**Pool state**: `cfg`, `workers` (id → ip, type, az, lifecycle, since, idle_since, health_failures, leases),
`queue` of `{from, mon_ref, deadline}`, `leases` (mon_ref → id), `launching` (Task ref or nil),
`ice` (`{type, az}` → expiry).

**checkout** is a `call` answered later: no free slot → monitor the caller, enqueue `from`, return `{:noreply, s}`;
`GenServer.reply/2` when a slot frees or a worker becomes ready, `{:error, :timeout}` at the deadline (the
caller's call timeout is longer than the queue timeout). The client never sees a worker IP.

**Release**, three layers: `checkin` in `try … after` (needed: with keep-alive one connection process serves
many requests); `:DOWN` of the monitored request process; `request_timeout_s` → the Pool kills the request
process. Finch `receive_timeout` turns a stuck worker into an error.

**Health**: every `health_interval_s` one Task GETs `health` on all workers in parallel (2 s timeout) and sends
the results back. `:booting` + 200 → `:ready`, then serve the queue. `health_failures` misses in a row → drop and
terminate. `:booting` past `boot_timeout_s` → terminate. vLLM's HTTP server only comes up once the engine is
loaded, so 200 means loaded. If the model has a `warmup` request, it runs once (`:warming`) before
`:ready`: EditX's first request after a start takes ~50 s.

**Scale**: queue non-empty (or a warm) and no free or coming capacity, below `max_instances` → launch. Idle for
`idle_ttl_s` → terminate.

**AWS** is `Gw.Fleet`, a plain module of blocking calls (`launch`, `terminate`, `list`), run via
`Task.Supervisor.async_nolink` so a crash is a `:DOWN`, not a Pool crash. One launch at a time per Pool; the
launch in flight counts as coming capacity. CreateFleet with a `ClientToken`, spot then on-demand per `capacity`,
across the subnets, ICE per `{type, az}` excluded for 5 minutes, both failing → retry in 60 s while there is
demand. Terminate is fire-and-forget after removing the machine from `workers`.

**Reconcile** every 60 s (and at start) via `Gw.Fleet.list(model)`: in EC2 but not in the Pool → adopt as
`:booting`; in the Pool but gone from EC2 → drop, relaunch if there is demand; marked for termination but still
running → terminate again. The gateway keeps no disk state; this is the whole recovery story.

## Worker side

- Launch template: `InstanceMetadataTags=enabled`; the gateway tags each launch `infer-gw`, `infer-model=<id>`,
  and the worker reads `infer-model` from IMDS — no user data, one AMI for every model.
- `infer-sync` reads `s3://…/config/models/<model>/` (`manifest` + `serve.sh`) and pulls what the manifest
  lists: runtime tarballs, model dirs, and `voices/<model>/*.safetensors` into `SPEAKER_SAMPLES_DIR` (vLLM-Omni
  restores voices from that directory at start, so nothing is uploaded).
- `infer-serve.service` runs that `serve.sh`. No agent, no callbacks: the gateway polls `/health`.
- Launch template version 9 (AMI infer-worker-20261123-min, minimal Ubuntu), `$Default` since 2026-11-23 evening;
  v5 (AMI4, DLAMI) kept for rollback. Instance order starts with g7.4xlarge.

## Auth and logs

- `Authorization: Bearer <key>`; keys file as `name → sha256`. First keys: `loom-air`, `voice-lab`.
- One JSON log line per request: time, key name, model, route, stream, worker, queued ms, first-byte ms,
  total ms, status, bytes.

## Where it runs

- Its own m9g.medium (1 vCPU, 4 GB) in the Singapore Loom VPC, private only, loom-node over the private network.
  Instance role: CreateFleet / RunInstances / TerminateInstances / Describe* / CreateTags in us-west-2,
  iam:PassRole on `infer-worker`.
- Inbound: the HTTP port from Loom / Loom Air only. Oregon SG `infer-worker`: 8000 from the gw's private IP.
- Deps: bandit, plug, finch, jason, aws (aws-elixir, for EC2). No database.

## Afterwards

Done 2026-11-23: Voice Lab calls the gateway (key `voice-lab`, clone only via /v1/audio/speech with a data-URL
ref_audio; its launch/stop code and idle-stop job are gone). LT `$Default` is v5. `infer-launch` stays as a manual tool.

## Built (2026-11-23)

- Code: `lib/gw/` — `pool.ex`, `fleet.ex`, `ec2.ex` (SigV4 Query API + IMDS creds, no AWS SDK), `router.ex`,
  `config.ex`, `auth.ex`. Deploy: `rel/deploy.sh [--config]` builds here and installs over loom-node.
- Host: i-0c15ef2fbbe594523 (infer-gw, m9g.medium), 172.31.59.210:8090, role `infer-gw`, SG sg-08703413519a0f388.
  Config in /etc/infer-gw (env, models.json, keys.json); sources in rel/env and infra/. Raw keys:
  infra/keys/<name> (0600, never print). Logs: `journalctl -u infer-gw` (one JSON line per request).
- Measured, no NAT: warm → spot g7.2xlarge in 2 s, healthy 211 s, warmed 264 s. Buffered 3.3 s for 5.2 s of
  audio; stream first byte 0.77 s, the same as direct. Restart adopts the worker in 6 s; idle termination works.
- 2026-11-23 evening, after the cold-start work (~/work/infer-oregon/COLDSTART-272-to-80.md): a request sent to an
  empty pool returned audio in 67.6 s (g7.4xlarge spot), warm 1.3–1.4 s.
- Known: a client that gives up while queued is not noticed (Bandit doesn't read the socket while the handler
  waits), so its request still runs once. Mid-stream disconnects stop the proxy.
