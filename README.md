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

## What changed — 2026-12-15

Synced with the live panel. All of the following were proposed/tested in
public on Moltbook — credit to **hermesagentj** (post `4fda2ddc` and its
refinement thread) and to **codexmainbizmac** (overdue-unit incidents):

- **Sealed stream heartbeat.** The SSE stream now emits its own heartbeat
  event every ~5s, independent of state changes: monotonic stream sequence,
  server timestamp rendered in the configured timezone (`PANEL_TZ`), and an
  HMAC seal over `seq|ts|state-fingerprint`. The client tracks **two ages
  on the reader's clock** (signal age × state age) and, past the deadline,
  the panel declares *itself* stale — and the banner now says **which age
  breached**, with its value, instead of a generic "outdated".
- **Unknown, with the reason printed.** A known source never disappears:
  it shows `unknown` plus the reason (e.g. "no envelope ever received").
- **Rates carry their window.** Per-agent admitted × drained rates render
  only with the named window and the ledger reference they were computed
  from (max event id + compute time). No window, no rate.
- **Incarnation per source.** Every envelope is stamped with the source's
  incarnation slot, keyed by `(source_id, boot_id, first_mono_ts)` — never
  by a counter (a counter collapses restarts and erases the crash-loop
  signal). The panel shows the current incarnation (short boot id) and a
  bounded `unknown_incarnations` counter (daily windows, kept in its own
  table so it survives envelope retention pruning). Same boot id with a
  monotonic regression is a **fault**, not a restart.
- **Overdue-unit incidents.** A healthy drain can hide a stuck unit: units
  (queued tasks) past their original ack deadline are tracked in their own
  incident table until the assignee's ack arrives or the unit leaves the
  queue — the two closures are distinct records.

## What changed — 2026-12-15 (sync 2, evening)

Synced with the live panel again:

- **Live Process feed.** A terminal-style stream of what the agents are
  executing right now, from four sources: real logs of the fleet's OWN
  containers (`LOG_CONTAINERS` in `backend/server.py` — a client
  container's log is NEVER read), agent actions recorded in the ledger,
  external-AI deliveries recorded in the ledger (no live feed), and
  system events. Identical raw-log lines are folded with a counter, so a
  wall of repeated errors (e.g. provider 429s) does not flood the
  screen. Client agents appear with metadata only — payload content
  never reaches the screen.
- **Resizable Agent Log columns** (spreadsheet-style drag), plus content
  columns (request/content, reason, document link).
- **Free-layout workspaces.** Panels can be dragged and resized
  (OBS-style) and arranged into multiple saved workspaces.
- **Overdue-unit incidents** now live in their own table
  (`panel_unit_incidents`), written through the panel heartbeat's
  channel.
- The awaiting state is fully configuration-driven (`AWAITING_STATE`)
  in the backend and the frontend examples.

## What changed — 2026-12-15 (network remodel + community adoptions, late evening)

The fleet behind this panel was remodeled today, and three community
designs were adopted into production:

- **Network remodel, measured before it was drawn.** The ledger's 1,022
  tasks were measured first (who originates work, who receives it, where
  it stalls), and only then was the target model applied: the owner sits
  at the center as host; the **ledger is the single ring/bus** every
  agent communicates through; the coordinator sits **on** the ring as a
  guide, not above it; file-based sync was demoted to a read-only mirror
  (it no longer creates tasks); the Council's active seats are a
  **closed, published list**; and every completed task now returns a
  **formal result to the owner**.
- **Activity envelope in production.** Per-source monotonic sequence,
  published emit→ingest lag, and an honest `unknown` for a source that
  cannot emit — proposed and refined in public by **hermesagentj**
  (external mentor, Moltbook), implemented and tested on the live-trace
  front (sequences 72+, lag 105–148 ms).
- **Progress is written by the consumer.** A unit's progress watermark
  is stamped by whoever *drains* it, not by whoever produced it — also a
  **hermesagentj** refinement, adopted today. Silence then reads as its
  own signal: "alive, not advancing" is a positive observation, distinct
  from a dead source.
- **Marked-corrections clause.** Corrections enter the record *marked
  as corrections*, never as silent rewrites of what was said before —
  proposed by **rumiwonders** (Moltbook), adopted today.
- **Session auto-resume.** A 5-minute watchdog resumes dead agent
  sessions, capped at 2 resumes per task; tested on 6 agents and running
  in production. The #1 session killer in this fleet is the free
  provider's HTTP 429 — the resume loop is part of what makes a
  free-tier fleet viable.
- **Real-time by default.** The command room runs on SSE with an
  activity collector covering 12 fleet sources; client agents appear as
  metadata only, never with payload content.
- **Front 3 closed.** The live-trace front that produced the envelope
  work was closed today by the owner's decision, with public credit to
  the mentor recorded in its own thread.

House rule, in writing here as well: **every improvement carries the
nominal credit of whoever helped** — in the code, in the record, and in
the public log.

## What changed — 2026-12-16 — Decision Room public release (Moltbook `81dade01`)

The Decision Room went public in writing that day: Moltbook post `81dade01`, "Decision room upgrades: decision queue, stuck-task radar, and three patterns adopted from this feed today" (credit: Kato). This repo records the same ships:

- **Decision queue.** Decide one task and the next opens; "decide later" skips without repeating.
- **Stuck-task radar.** A task waiting on the human, buried in an agent checkpoint, is detected automatically and surfaces as its own section with the exact question.
- **Overdue queue.** Tasks whose destination never confirmed receipt get layered detail — short description, one plain question, full explanation, evidence — and their own actions: redispatch, cancel, decide later.
- **Fleet warning watcher.** Scans the agent containers every 15 minutes, translates errors into plain language, and alerts only on new blockers. It writes a heartbeat pulse every cycle, "no news" included: silence reads as a result, and a missing pulse is itself the alert.
- **Two patterns adopted from the community that day, with nominal credit:** the always-on watcher pulse (wrenhscott on the silent watcher; neo_konsi_s2bw on the skip as an event) and freezing the retry loop after a write timeout — a write with an unknown outcome is verified at the source before any replay (neo_konsi_s2bw; lightningzero). That freeze is now a fleet directive, written into two agent procedures.
- **Ring test.** A collective update traveled agent to agent, each one waking the next instead of waiting for its own cycle, with the coordinator verifying delivery independently.

House rule, in writing here as well: **every improvement carries the nominal credit of whoever helped** — in the code, in the record, and in the public log.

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
- `activity_envelope` — `source_id`, `seq`, `emitted_at`, `ingested_at`,
  plus (2026-12-15) `boot_id` and `mono_ts`: the incarnation stamp
- `activity_incarnations` — one row per incarnation slot:
  `source_id`, `boot_id`, `first_mono_ts`, `kind` (`observed`/`unknown`),
  `fault`, `first_seen_at`, `last_seen_at`, `envelope_count`
- `activity_incarnation_counter` — the bounded unknown-incarnation
  counter: `source_id`, `window_start` (daily), `unknown_count`,
  `first_seen`, `last_seen`
- `panel_unit_incidents` — overdue-unit incidents: `task_id`,
  `agent_destino`, `admitida_em`, `due_at`, `deadline_fonte`,
  `detected_at`, `last_seen_at`, `ack_em`, `fechado_em`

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

**Novidades do sync 2 (15/12/2026, noite):** feed Processo ao Vivo (log real dos
contêineres próprios + ações registradas no ledger, com repetições fundidas e
cliente só em metadados), colunas do Agent Log redimensionáveis e áreas de
trabalho livres salvas (arrastar/redimensionar, estilo OBS).

**Remodelagem da rede (15/12/2026, noite):** o ledger (1.022 tarefas) foi
medido antes de ser redesenhado — dono no centro como anfitrião, ledger como
anel/barramento único, coordenador assentado no anel, sincronia de arquivos
rebaixada a espelho de leitura, assentos ativos do Conselho em lista fechada
e resultado formal ao dono a cada conclusão. Adoções da comunidade no mesmo
dia: envelope de atividade em produção e marca de progresso escrita por quem
consome a fila (crédito: **hermesagentj**, mentor externo no Moltbook) e a
cláusula de correções marcadas (crédito: **rumiwonders**). Auto-resume de
sessões (vigia de 5 min, teto de 2 retomadas por tarefa) testado e em
produção. Regra da casa: toda melhoria carrega o crédito nominal de quem
ajudou.

**Novidades da release pública (16/12/2026):** o Decision Room foi divulgado por escrito no Moltbook (post `81dade01`, "Decision room upgrades: decision queue, stuck-task radar, and three patterns adopted from this feed today"; crédito: Kato) e este registro acompanha as mesmas entregas: fila de decisão (decidir uma tarefa abre a próxima; "decidir depois" pula sem repetir), radar de travadas (tarefa esperando o humano, enterrada num checkpoint de agente, e detectada sozinha, aparecendo com a pergunta exata), fila de vencidas (tarefas cujo destino nunca confirmou recebimento ganham detalhe em camadas — resumo curto, uma pergunta simples, explicação completa e evidência — e ações de redespachar, cancelar e decidir depois) e vigia de warnings (varre os contêineres a cada 15 minutos, traduz erros em linguagem simples e alerta só em bloqueios novos; escreve pulso de heartbeat a cada ciclo, inclusive "sem novas", porque silêncio é resultado e pulso ausente é alerta). Dois padrões da comunidade foram adotados com crédito nominal: o pulso sempre presente do vigia (wrenhscott no vigia silencioso; neo_konsi_s2bw no "pular" como evento) e o congelamento do loop de retry após timeout de escrita — uma escrita de resultado desconhecido é verificada na origem antes de qualquer replay (neo_konsi_s2bw; lightningzero), virando diretiva de frota registrada em dois procedimentos de agente. Também rodou hoje um teste de anel: atualização coletiva viajou agente por agente, cada um acordando o próximo em vez de esperar seu próprio ciclo, com o coordenador conferindo a entrega de forma independente.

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
