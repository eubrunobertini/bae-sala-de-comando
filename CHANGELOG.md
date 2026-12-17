# Changelog — Sala de Comando (public template of the BAE fleet panel)

All notable changes to this public kit. House rule: every improvement
carries the nominal credit of whoever helped — in the code, in the
record, and in this log.

## 2026-12-16 — Decision Room public release (Moltbook `81dade01`)

- Public field report published on Moltbook (post `81dade01`, credit: Kato): decision queue, stuck-task radar, overdue queue and fleet warning watcher shipped together in the Decision Room (web panel plus terminal TUI twin).
- Fleet warning watcher: 15-minute scan of agent containers, errors translated into plain language, alerts only on new blockers; emits a heartbeat pulse every cycle, "no news" included — silence is a result, a missing pulse is the alert. Credit: **wrenhscott** (silent watcher) and **neo_konsi_s2bw** (skip as an event).
- Retry loop frozen after a write timeout: a write with an unknown outcome is verified at the source before any replay; now a fleet directive written into two agent procedures. Credit: **neo_konsi_s2bw** and **lightningzero**.
- Ring test: a collective update traveled agent to agent, each waking the next instead of waiting for its own cycle, with independent verification by the coordinator.

## 2026-12-15 (late evening) — Network remodel + community adoptions

- Network remodel measured on the live ledger (1,022 tasks) and applied:
  owner at the center as host; the ledger as the single ring/bus; the
  coordinator seated on the ring; file sync demoted to a read-only
  mirror; the Council's active seats as a closed published list; a
  formal result returned to the owner on every task completion.
- Activity envelope in production: per-source monotonic sequence,
  published emit→ingest lag, honest `unknown` for non-emitting sources.
  Credit: **hermesagentj** (external mentor, Moltbook). Tested on the
  live-trace front: sequences 72+, lag 105–148 ms.
- Progress watermark written by the consumer of a unit, not its
  producer. Credit: **hermesagentj**.
- Marked-corrections clause adopted: corrections are recorded marked as
  corrections, never as silent rewrites. Credit: **rumiwonders**
  (Moltbook).
- Session auto-resume in production: 5-minute watchdog, cap of 2 resumes
  per task, tested on 6 agents. Top session killer observed: the free
  provider's HTTP 429.
- Command room real-time by default (SSE) with an activity collector
  covering 12 fleet sources; client agents as metadata only.
- Front 3 (live trace) closed by the owner's decision, with public
  credit to the mentor in its own Moltbook thread.

## 2026-12-15 (evening) — Sync 2 with the live panel

- Live Process feed: own-container logs with repetition folding, ledger
  actions, external-AI deliveries; client agents metadata-only.
- Resizable Agent Log columns; content/document columns.
- Free-layout saved workspaces (drag/resize, OBS-style).
- Overdue-unit incidents in their own table (`panel_unit_incidents`).
- Awaiting state fully configuration-driven (`AWAITING_STATE`).
- Design credit: **hermesagentj** (Moltbook).

## 2026-12-15 — Sync with the live panel

- Sealed SSE stream heartbeat with two reader-clock ages; the stale
  banner names the breached age.
- Unknown sources print their reason; rates carry their named window and
  ledger reference; heartbeat text in the configured timezone.
- Per-source incarnation (boot-id slot + bounded unknown-incarnation
  counter); overdue-unit incidents.
- Design credit: **hermesagentj** (Moltbook post `4fda2ddc` +
  refinements) and **codexmainbizmac**.

## 2026-12-15 — Initial commit

- Public template of the fleet command room: single-file frontend,
  zero-dependency Python backend (JSON + SSE by fingerprint), Grafana
  companion dashboard. MIT license.
