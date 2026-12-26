# Enterprise project

An enterprise that uses a payment clearinghouse, on one host: its own engine, in its `work` role.
Optional, and not part of CI. The arrangement, its limits and the proof runbook are in
[../README.md](../README.md); the clearinghouse's side is [../clearinghouse/](../clearinghouse/README.md).

| Service | What it is |
| --- | --- |
| `engine` | This repository, served with `lpb serve`, with `LPB_ROLE=work`, on `127.0.0.1:8280`. It serves the work routes (jobs, the catalog, runners, costs, the allowance read, its own access keys, and the allotment and allocation read of its own tenant's actors) and no clearinghouse route. It runs the enterprise's jobs and sends them straight to orchestrators. It allots, reads allowances and reads usage at the clearinghouse, and signs each payment itself at the signer the clearinghouse publishes |

There is no Batteries and no signer here, and the engine holds no address or credential of Batteries.
It holds four things from the clearinghouse: its public listener's address
(`LPB_CLEARINGHOUSE_URL`), the address of its published signer (`LPB_SIGNER_URL`), a tenant admin key
and the tenant's id. It has its own database and its own `LPB_SECRET_KEY`, under which it stores the
key of each actor's allocation: the clearinghouse hands that key over once, when this engine allots or
rotates, and keeps none. Its discovery address is unset, so it reads the clearinghouse's runner list
(D87). To use a discovery of its own, set `LPB_DISCOVERY_URL` in `compose.yaml`: the tenant admin key
is then sent to the clearinghouse alone.

- **`LPB_SIGNER_URL` is needed to pay.** Without it the engine starts and runs its jobs unpaid, as any
  engine without a signer, and `lpb payments check` fails and says so. The clearinghouse's address
  never stands in for the signer's, and `compose.yaml` gives it no default: `engine.env.example` sets
  it, and with that line empty or removed the engine pays nothing.
- **`LPB_SECRET_KEY` is needed to start.** The engine stores the keys it is handed.
- **The engine reads `engine.env`.** Its container is handed every line of that file. A value
  written out there is handed over as written: a variable of the same name exported in the shell that
  runs Compose does not replace it, so an `LPB_SIGNER_URL` left there does not make an engine pay
  whose file leaves the line empty. Write each value out: Compose expands a `${NAME}` inside a value
  from that shell, so `LPB_SIGNER_URL=${SIGNER_URL}` is read from it. Compose checks none of the
  settings: without the three clearinghouse settings or the secret key the engine refuses to start
  and names what is missing (`docker compose logs engine`).
- **A second project has a file of its own.** `ENGINE_ENV_FILE` names the engine's file, `engine.env`
  when it is unset. The runbook's second enterprise sets it
  ([../README.md](../README.md#3-the-enterprise-as-tenant-one)). Keep such a file under `secrets/`, as
  the runbook does, or outside the checkout. The engine image is built from the whole checkout, and
  git and the image both leave `secrets/` out. The image also leaves out any file named `*.env` or
  `*.env.*`; a file of another name inside the checkout is copied into it, the tenant admin key and
  the secret key with it.
- **A key crosses to the signer with every payment,** as the bearer of the two signing calls, and in the
  clear here: there is no TLS on one host ([Limits](../README.md#limits)).

## Files

| File | Committed | What it is |
| --- | --- | --- |
| `compose.yaml` | Yes | The project, and the engine's settings |
| `engine.env.example` | Yes | The engine's own settings, with placeholders: who it is at the clearinghouse, the signer's address and its secret key. `engine.env` is git-ignored |
| `.env.example` | Yes | The two variables Compose reads: the image registry and the published port. `.env` is git-ignored |
| `allot.py` | Yes | Allots one actor through the engine's embedded API, with no key: the route's command, in the engine's container (below) |
| `secrets/` | No | Where the runbook keeps this side's keys |

## Start

The clearinghouse project is started first: this one joins its network `lpb-clearinghouse-edge`, where
the clearinghouse's public listener is `http://clearinghouse:8080` and its signer is
`http://signer:8937`.

```sh
cd deploy/enterprise
cp .env.example .env                     # the image registry and the published port
cp engine.env.example engine.env && chmod 600 engine.env   # LPB_CLEARINGHOUSE_TOKEN and
                                         # LPB_CLEARINGHOUSE_TENANT_ID from onboarding, and a new
                                         # LPB_SECRET_KEY (uv run lpb gen-secret-key)
docker compose up -d --build
docker compose exec engine lpb payments check   # its grant, its usage and the runner list at the
                                                # clearinghouse, and the published signer, with GET
                                                # requests only
```

Compose loads no service of the project without `engine.env` ("env file ... not found").

Compose's `config` command prints what the engine is handed, the tenant admin key and the secret
key with it. So the project is shown with the placeholders, and the filled files are only checked:

```sh
ENGINE_ENV_FILE=engine.env.example docker compose --env-file .env.example config   # the placeholders
docker compose config --quiet                             # checks the filled files, and prints nothing
```

## Use

```sh
docker compose exec -T engine lpb bootstrap-admin          # this engine's own admin key, shown once
curl -s -H "Authorization: Bearer $ADMIN" -H 'Content-Type: application/json' \
  -d '{"kind":"actor","actor_id":"alice","tenant_id":"'$TENANT'","operation_ref":"key-alice"}' \
  http://127.0.0.1:8280/v1/keys                             # an actor's access key
curl -s -H "Authorization: Bearer $ADMIN" -H 'Content-Type: application/json' \
  -d '{"amount":{"amount":"1","currency":"USD"},"operation_ref":"allot-alice"}' \
  http://127.0.0.1:8280/v1/actors/alice/allocation          # 1 USD from the grant; the key stays here
curl -s -H "Authorization: Bearer $ADMIN" http://127.0.0.1:8280/v1/actors/alice/allocation   # its record
curl -s http://127.0.0.1:8280/v1/offerings                 # public: the clearinghouse's runner list
curl -s -i -H "Authorization: Bearer $ALICE" -H 'Content-Type: application/json' \
  -d '{"app":"<app from offerings>","path":"<path>","payload":{}}' http://127.0.0.1:8280/v1/jobs
```

- **Every actor is in the tenant.** The `tenant_id` of each access key this engine issues is the
  tenant's id at the clearinghouse (`LPB_CLEARINGHOUSE_TENANT_ID`). The routes this engine calls there
  name no tenant: the clearinghouse takes it from the tenant admin key. So an actor in another tenant is
  refused by this engine, before anything is sent
  ([payments.md](../../docs/contracts/payments.md#who-the-engine-is-at-the-clearinghouse)). The key
  and the id must be one tenant's: the engine reads whose key it holds before its first request and
  refuses every request to the clearinghouse when it is another tenant's, and `lpb payments check`
  fails and says so.
- **Allotting is `POST /v1/actors/{actor_id}/allocation` on this engine** (T41, decided 30 November
  2026), with `{amount, label?, operation_ref}`. It takes the amount from the tenant's grant at the
  clearinghouse and stores the key the clearinghouse hands over in this engine's secret store, where its
  jobs find it. The answer is the actor's record, with `credential_custody: secret_store`, and never the
  key. It takes this engine's admin key (`lpb bootstrap-admin`'s) or a `tenant_admin` key this engine
  issued for the tenant; an actor key or an auditor key is 403. A repeat of the `operation_ref` is
  answered as the first was and allots nothing more. A zero amount gives the actor a key and no money.
  `GET` at the same path reads the actor's record with its allowance. The path names no tenant: the
  tenant is this engine's (`LPB_CLEARINGHOUSE_TENANT_ID`). `GET /v1/allowance?actor_id=` looks in the
  tenant of the caller's key, which for the bootstrap admin key is `default`, so it finds none of these.
- **`allot.py` does the same with no key,** in the engine's own container, through
  `engine.own_allocations.allot`. Its output says `key_kept_by: secret_store`. An enterprise app that
  embeds the engine calls `engine.own_allocations.allot` itself.
- **Not at the clearinghouse directly.** An allocation made at the clearinghouse's own route hands its
  key to that caller, and this engine has no record of the actor
  ([payments.md](../../docs/contracts/payments.md#the-key-an-enterprises-engine-is-handed)).
- **A lost answer.** If an allotment's answer never arrives, the engine has no key: it says so, and the
  remedy is in [payments.md](../../docs/contracts/payments.md#the-key-an-enterprises-engine-is-handed).
- **Costs** are read here: `GET /v1/jobs/{id}/cost`, after `POST /v1/costs/sync` with this engine's
  admin key, which reads the tenant's usage at the clearinghouse.
- **Stop:** `docker compose down` keeps the engine's records; `docker compose down -v` removes them.
