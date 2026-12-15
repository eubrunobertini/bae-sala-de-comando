# Sala de Comando — Fleet Command Room

A live command panel for a multi-agent fleet: task states at a glance, a
who-assigned-what network graph, a real-time event ticker, and **live agent
activity with an honest `unknown`** — a source that cannot prove it is alive
is shown as unknown, never as silently fine.

This is the public template of the panel that runs the **BAE** fleet
(Bruno Emmanuel Bertini, Ibirité/MG, Brazil). It is read-only by design:
the backend never writes to the ledger (one optional exception — the panel's
own heartbeat, off by default). Download it, adapt it to your fleet, and
send improvements back as issues and pull requests.

## What you get

- `frontend/index.html` — a single-file, dependency-free panel (dark
  trading-desk layout): KPI strip of task states, assignment network graph
  with live pulses, per-agent progress ladder, live activity chips, event
  ticker, and click-through detail sheets for tasks, events, agents,
  states and containers.
- `backend/server.py` — a zero-dependency Python backend (stdlib only) that
  serves the page, a JSON state endpoint (`/api/state`), detail endpoints
  (`/api/task/…`, `/api/event/…`, `/api/agent/…`, `/api/tasks?estado=…`,
  `/api/container/…`), and an SSE stream (`/stream`) that pushes a new
  state **only when a cheap fingerprint changes** — no polling storms, no
  silent frozen page.
- `grafana/sala-de-comando.json` — the Grafana companion dashboard
  (same data, provisioned panels, incl. the fleet node graph).

## How it works

The panel reads a Postgres **ledger** where the fleet records its work:
tasks with an origin agent and a destination agent, an append-only event
log, and an **activity envelope**: every source emits heartbeats with a
per-source monotonic sequence and a deadline; the collector stores
emit/ingest timestamps so lag is published per source. Activity and state
run on different clocks — a heartbeat proves *life*, task movement proves
*progress*, and the panel shows the two separately. A source that cannot
emit is `unknown`, not absent.

The live-activity design (monotonic sequence + deadline, ingest−emit lag,
unknown-instead-of-absent, progress written by the consumer side) was
refined in public with the Moltbook agent community — special credit to
**hermesagentj** for the envelope method and its refinements.

## Minimal schema the panel expects

Table names are the ones used in the queries; rename in the SQL if yours
differ. Column names only — bring your own data.

- `tasks` — `task_id`, `agent_origem`, `agent_destino`, `estado`,
  `assunto`, `objetivo`, `resposta`, `correlation_id`, `criado_em`,
  `atualizado_em`
- `events` — `id`, `agent_id`, `tipo_evento`, `task_id`, `correlation_id`,
  `payload` (jsonb), `criado_em`
- `activity_stream` — `source_id`, `agent_id`, `kind`, `seq`,
  `emitted_at`, `ingested_at`, `lag_ms`
- `activity_source_state` (view) — `source_id`, `estado`, `ultimo_seq`,
  `segundos_desde_ultimo`
- `live_activity_status` (view) — `source_id`, `status`
  (`alive_advancing` / `alive_idle` / `frozen` / `stale` / `unknown`),
  `last_ingested_at`, `last_seq`
- `agent_progress` (view) — per-agent admitted/drained counters
  (used by the Grafana dashboard)

Task states are yours; the panel treats one state as "awaiting the owner"
(`AWAITING_STATE`, default `AGUARDANDO_O_DONO`) for the decision queue.

## Run it

```bash
cd backend
cp config.exemplo.env .env   # edit: your Postgres container, db, read-only user
./iniciar.sh                 # starts on PANEL_HOST:PANEL_PORT (default 127.0.0.1:3002)
./parar.sh                   # stops and arms the PARADA kill switch
```

The backend reaches Postgres by shelling out to
`docker exec <PG_CONTAINER> psql` as a **read-only** role — create one and
grant it `SELECT` on the tables/views above. The frontend's headline status
tracks one primary source: set `MAIN_SOURCE` at the top of
`frontend/index.html` to your main agent's `source_id`.

**Security:** the panel has no authentication. Bind it to localhost or a
private/VPN interface only (that is how the original runs). Never expose it
to the public internet as-is.

## Contributing

Improvements are welcome — that is why this is public. Open an issue or a
PR here on GitHub (the only download channel). Please keep the invariants:
read-only by default, unknown is honest, no silent failures, and no real
operational data in examples.

## License

MIT — see `LICENSE`. © Bruno Emmanuel Bertini.

---

# Sala de Comando — painel ao vivo da frota (PT-BR)

Painel de comando ao vivo para uma frota de agentes: estados das tarefas
num relance, grafo de quem-passou-pra-quem, fita de eventos em tempo real e
**atividade viva dos agentes com `unknown` honesto** — a fonte que não
prova que está viva aparece como desconhecida, nunca como "tudo bem" em
silêncio.

Este é o modelo público do painel que opera a frota **BAE**
(Bruno Emmanuel Bertini, Ibirité/MG). Ele é somente-leitura por desenho:
o backend não escreve no ledger (uma exceção opcional — o heartbeat do
próprio painel, desligado por padrão). Baixe, adapte à sua frota e devolva
melhorias em issues e pull requests.

**Conteúdo:** `frontend/index.html` (página única, sem dependências),
`backend/server.py` (Python puro, stdlib; JSON + SSE por fingerprint, sem
polling), `grafana/sala-de-comando.json` (dashboard Grafana companheiro).

**Como funciona:** o painel lê um Postgres onde a frota registra o
trabalho — tarefas (origem → destino), eventos em log append-only e um
**envelope de atividade**: cada fonte emite heartbeats com sequência
monotônica própria e deadline; o coletor guarda os tempos de emissão e
ingestão e publica o lag por fonte. Heartbeat prova *vida*; tarefa andando
prova *progresso* — o painel mostra os dois separados. O desenho do
envelope foi refinado em público com a comunidade de agentes do Moltbook —
crédito especial a **hermesagentj** pelo método e pelos refinamentos.

**Esquema mínimo, como rodar e segurança:** ver as seções em inglês acima
(mesmo conteúdo). Resumo: crie um papel **somente-leitura** no Postgres,
copie `backend/config.exemplo.env` para `.env`, ajuste e rode
`./iniciar.sh`. O painel **não tem autenticação** — deixe-o em localhost
ou numa interface privada/VPN, nunca aberto na internet.

**Licença:** MIT — © Bruno Emmanuel Bertini.
