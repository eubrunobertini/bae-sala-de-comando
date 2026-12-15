#!/usr/bin/env python3
"""Sala de Comando (Fleet Command Room) — backend minimo, somente leitura.

Template publico do painel do BAE (Bruno Emmanuel Bertini, MIT).
Adapte as variaveis de ambiente (ver config.exemplo.env) a sua frota.

Serve a pagina estatica, um endpoint JSON com o estado real do sistema e um
stream SSE (/stream) que empurra o estado novo ao cliente SOMENTE quando algo
muda: tasks/eventos (Postgres do ledger via usuario somente-leitura do
painel), atividade ao vivo (activity_stream / activity_source_state, desenho
de envelope de atividade de hermesagentj (comunidade Moltbook), com
sobreposicao do status rico da live_activity_status v2 nas fontes que ela
cobre) e conteineres (docker ps).
Sem escrita em nada — excecao unica e opcional: o heartbeat da propria Sala
(PANEL_HEARTBEAT=1), que usa o usuario admin.
Kill switch: um arquivo PARADA no mesmo diretorio para tudo.

Tempo real: um watcher interno verifica um fingerprint barato a cada 0,5s
(1 psql: maior events.id, maior activity_stream.seq, contagens de tasks,
estado das fontes) e so recomputa e transmite o estado completo quando o
fingerprint muda — sem polling em tempestade e sem pagina congelada em
silencio.

Testes de hermesagentj (Moltbook, post 4fda2ddc + refinamentos), adotados
pelo dono da frota em 15/12/2026: (1) heartbeat SELADO do proprio stream
(evento SSE proprio a cada ~5s, sequencia propria, timestamp do servidor no
fuso configurado, selo HMAC sobre seq|ts|fingerprint do estado) e o cliente
trabalha com DUAS idades no relogio do leitor — sinal e estado — declarando
o painel STALE, com o motivo (qual idade estourou), quando
max(idades) > deadline; (2) fonte conhecida nunca some da tela: unknown
aparece COM o motivo ("nenhum envelope recebido"); (3) taxa de progresso
(agent_progress) so e exibida com a janela nomeada e a referencia do ledger
do calculo; (4) encarnacao por fonte: cada fonte mostra o boot_id curto da
encarnacao corrente e o contador de encarnacoes unknown (slot chaveado por
(fonte, boot_id, primeiro mono_ts) — nunca por contador).
"""
import hashlib
import hmac
import json
import os
import queue
import re
import shutil
import subprocess
import sys
import threading
import time
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, unquote, urlparse
from zoneinfo import ZoneInfo

BASE = os.path.dirname(os.path.abspath(__file__))
PARADA_PATH = os.path.join(BASE, "PARADA")


def load_env():
    env = {}
    path = os.path.join(BASE, ".env")
    if os.path.exists(path):
        with open(path) as fh:
            for line in fh:
                line = line.strip()
                if line and "=" in line and not line.startswith("#"):
                    k, v = line.split("=", 1)
                    env[k.strip()] = v.strip()
    return env


ENV = load_env()
# --- configuracao (ver config.exemplo.env) ---
BIND = (ENV.get("PANEL_HOST", "127.0.0.1"), int(ENV.get("PANEL_PORT", "3002")))
TZ = ENV.get("PANEL_TZ", "UTC")
PG_CONTAINER = ENV.get("PG_CONTAINER", "fleet-postgres")
PG_USER = ENV.get("PG_USER", "panel_ro")
PG_ADMIN_USER = ENV.get("PG_ADMIN_USER", "postgres")
PG_DB = ENV.get("PG_DB", "fleet")
PGPASS = ENV.get("PGPASSWORD", "")
AWAITING_STATE = ENV.get("AWAITING_STATE", "AGUARDANDO_O_DONO")
if not re.match(r"^[A-Za-z0-9_]+$", AWAITING_STATE):
    AWAITING_STATE = "AGUARDANDO_O_DONO"
PANEL_HEARTBEAT = ENV.get("PANEL_HEARTBEAT", "0") == "1"


def psql(sql):
    """Roda SQL somente-leitura como PG_USER dentro do conteiner do Postgres."""
    cmd = [
        "docker", "exec", "-i", "-e", f"PGPASSWORD={PGPASS}",
        PG_CONTAINER, "psql", "-h", "127.0.0.1", "-U", PG_USER,
        "-d", PG_DB, "-q", "-t", "-A", "-F", "\t",
        "-v", "ON_ERROR_STOP=1",
    ]
    out = subprocess.run(cmd, input=sql, capture_output=True, text=True, timeout=20)
    if out.returncode != 0:
        raise RuntimeError(out.stderr.strip()[:200])
    rows = []
    for line in out.stdout.splitlines():
        if line.strip():
            rows.append(line.split("\t"))
    return rows


def psql_json(sql, variables=None):
    """Roda SQL que devolve UMA coluna JSON e faz o parse.

    Valores externos entram SOMENTE como variaveis do psql (-v nome=valor),
    referenciadas no SQL como :'nome' (literal escapado pelo proprio psql) —
    nunca interpolados no texto da consulta. Alem disso, cada parametro e
    validado por whitelist/regex no Python antes de chegar aqui.
    """
    cmd = [
        "docker", "exec", "-i", "-e", f"PGPASSWORD={PGPASS}",
        PG_CONTAINER, "psql", "-h", "127.0.0.1", "-U", PG_USER,
        "-d", PG_DB, "-q", "-t", "-A",
        "-v", "ON_ERROR_STOP=1",
    ]
    for k, v in (variables or {}).items():
        cmd += ["-v", f"{k}={v}"]
    out = subprocess.run(cmd, input=sql, capture_output=True, text=True, timeout=20)
    if out.returncode != 0:
        raise RuntimeError(out.stderr.strip()[:200])
    txt = out.stdout.strip()
    if not txt:
        return None
    return json.loads(txt.splitlines()[0])


def psql_write(sql):
    """UNICA escrita do backend: o heartbeat da propria Sala (fonte
    'command-room' no activity_stream) — quem vigia o vigia tambem emite.
    Todo o restante do painel segue somente-leitura (PG_USER).
    O heartbeat e OPCIONAL (PANEL_HEARTBEAT=1) e usa PG_ADMIN_USER."""
    cmd = [
        "docker", "exec", "-i", PG_CONTAINER, "psql", "-U", PG_ADMIN_USER,
        "-d", PG_DB, "-q", "-t", "-A", "-v", "ON_ERROR_STOP=1",
    ]
    out = subprocess.run(cmd, input=sql, capture_output=True, text=True, timeout=20)
    if out.returncode != 0:
        raise RuntimeError(out.stderr.strip()[:200])


HB_FONTE = "command-room"
_hb_seq = {"n": 0}
_hb_lock = threading.Lock()


def heartbeat_sala():
    """Heartbeat proprio da Sala a cada 15s (deadline de 45s da view):
    se a Sala morre, a fonte 'command-room' vira unknown como qualquer
    outra. Desenho do envelope: hermesagentj (Moltbook)."""
    try:
        rows = psql(
            "SELECT coalesce(max(seq),0) FROM public.activity_stream "
            f"WHERE source_id = '{HB_FONTE}'"
        )
        with _hb_lock:
            _hb_seq["n"] = int(float(rows[0][0]))
    except Exception:
        pass
    while not os.path.exists(PARADA_PATH):
        try:
            with _hb_lock:
                prox = _hb_seq["n"] + 1
            psql_write(
                "INSERT INTO public.activity_stream "
                "(source_id, agent_id, kind, seq, emitted_at) VALUES "
                f"('{HB_FONTE}', '{HB_FONTE}', 'heartbeat', {prox}, now())"
            )
            with _hb_lock:
                _hb_seq["n"] = prox
        except Exception as exc:
            print(f"heartbeat da Sala falhou: {exc}", file=sys.stderr)
        for _ in range(30):
            if os.path.exists(PARADA_PATH):
                break
            time.sleep(0.5)


# --- validacao de parametros das rotas de detalhe (defesa em profundidade) ---
ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._\-]{0,119}$")
CONT_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._\-]{0,127}$")
ESTADOS_OK = {
    "FEITO", "EM_ANDAMENTO", AWAITING_STATE, "PENDENTE",
    "AGUARDANDO_ATIVACAO", "RETRY_INFRA", "DLQ", "DLQ_INFRA",
    "DLQ_NEGOCIO", "CANCELADO",
}

_FMT_TS = "to_char(%s AT TIME ZONE '" + TZ + "','DD/MM/YYYY HH24:MI:SS')"
_FMT_TS_CURTO = "to_char(%s AT TIME ZONE '" + TZ + "','DD/MM HH24:MI:SS')"


def detail_task(tid):
    """Task completa + linha do tempo dos eventos dela."""
    return psql_json(
        "SELECT json_build_object("
        " 'task', (SELECT row_to_json(x) FROM ("
        "   SELECT task_id, agent_origem, agent_destino, estado, assunto,"
        "          objetivo, resposta, correlation_id,"
        f"          {_FMT_TS % 'criado_em'} AS criado_em,"
        f"          {_FMT_TS % 'atualizado_em'} AS atualizado_em"
        "   FROM public.tasks WHERE task_id = :'tid') x),"
        " 'eventos', (SELECT coalesce(json_agg(row_to_json(e)), '[]'::json) FROM ("
        "   SELECT id, agent_id, tipo_evento, correlation_id, payload,"
        f"          {_FMT_TS_CURTO % 'criado_em'} AS criado_em"
        "   FROM public.events WHERE task_id = :'tid' ORDER BY id LIMIT 300) e)"
        ")",
        {"tid": tid},
    )


def detail_event(eid):
    """Evento completo (payload inteiro) + resumo da task ligada, se houver."""
    return psql_json(
        "SELECT json_build_object("
        " 'evento', (SELECT row_to_json(x) FROM ("
        "   SELECT id, agent_id, tipo_evento, task_id, correlation_id, payload,"
        f"          {_FMT_TS % 'criado_em'} AS criado_em"
        "   FROM public.events WHERE id = :eid) x),"
        " 'task', (SELECT row_to_json(y) FROM ("
        "   SELECT t.task_id, t.assunto, t.estado, t.agent_origem, t.agent_destino"
        "   FROM public.tasks t JOIN public.events e ON e.task_id = t.task_id"
        "   WHERE e.id = :eid) y)"
        ")",
        {"eid": str(eid)},
    )


def detail_agent(aid):
    """Ficha do agente: contagens, ultimas tasks/eventos e atividade ao vivo."""
    return psql_json(
        "SELECT json_build_object("
        " 'agente', :'aid',"
        " 'como_destino', (SELECT coalesce(json_object_agg(estado, c), '{}'::json)"
        "   FROM (SELECT estado, count(*) AS c FROM public.tasks"
        "         WHERE agent_destino = :'aid' GROUP BY estado) s),"
        " 'como_origem', (SELECT coalesce(json_object_agg(estado, c), '{}'::json)"
        "   FROM (SELECT estado, count(*) AS c FROM public.tasks"
        "         WHERE agent_origem = :'aid' GROUP BY estado) s),"
        " 'ultimas_tasks', (SELECT coalesce(json_agg(row_to_json(t)), '[]'::json) FROM ("
        "   SELECT task_id, assunto, estado, agent_origem,"
        f"          {_FMT_TS_CURTO % 'atualizado_em'} AS atualizado_em"
        "   FROM public.tasks WHERE agent_destino = :'aid'"
        "   ORDER BY atualizado_em DESC LIMIT 10) t),"
        " 'ultimos_eventos', (SELECT coalesce(json_agg(row_to_json(v)), '[]'::json) FROM ("
        "   SELECT id, tipo_evento, coalesce(task_id, '') AS task_id,"
        f"          {_FMT_TS_CURTO % 'criado_em'} AS criado_em"
        "   FROM public.events WHERE agent_id = :'aid'"
        "   ORDER BY id DESC LIMIT 15) v),"
        " 'atividade', (SELECT row_to_json(a) FROM ("
        "   SELECT estado, ultimo_seq, round(segundos_desde_ultimo) AS segundos"
        "   FROM public.activity_source_state WHERE source_id = :'aid') a),"
        " 'atividade_v2', (SELECT status FROM public.live_activity_status"
        "   WHERE source_id = :'aid'),"
        " 'progresso', (SELECT row_to_json(p) FROM ("
        "   SELECT"
        "     (SELECT count(*) FROM public.tasks WHERE agent_destino = :'aid'"
        "        AND estado = 'FEITO'"
        "        AND atualizado_em > now() - interval '24 hours') AS feito_24h,"
        "     (SELECT count(*) FROM public.tasks WHERE agent_destino = :'aid'"
        "        AND estado = 'FEITO'"
        "        AND atualizado_em > now() - interval '7 days') AS feito_7d,"
        "     (SELECT count(*) FROM public.events WHERE agent_id = :'aid'"
        "        AND criado_em > now() - interval '24 hours') AS eventos_24h"
        "   ) p)"
        ")",
        {"aid": aid},
    )


def tasks_by_estado(est):
    """Ate 50 tasks num estado, mais recentes primeiro (escada clicavel)."""
    data = psql_json(
        "SELECT json_build_object('estado', :'est', 'tasks', coalesce(("
        "  SELECT json_agg(row_to_json(t)) FROM ("
        "    SELECT task_id, agent_origem, agent_destino, assunto,"
        f"           {_FMT_TS_CURTO % 'atualizado_em'} AS atualizado_em"
        "    FROM public.tasks WHERE estado = :'est'"
        "    ORDER BY atualizado_em DESC LIMIT 50) t), '[]'::json))",
        {"est": est},
    )
    if data:
        for t in data.get("tasks") or []:
            t["assunto"] = mask(t.get("assunto") or "", 90)
    return data


def detail_container(nome):
    """Detalhe basico de um conteiner via docker inspect (so leitura).

    O nome e conferido contra a lista real de conteineres antes do inspect;
    se o docker falhar, levanta erro — nunca inventa dado.
    """
    out = subprocess.run(
        ["docker", "ps", "-a", "--format", "{{.Names}}"],
        capture_output=True, text=True, timeout=15,
    )
    if out.returncode != 0:
        raise RuntimeError("docker ps falhou: " + out.stderr.strip()[:120])
    if nome not in out.stdout.split():
        return None
    insp = subprocess.run(
        ["docker", "inspect", nome], capture_output=True, text=True, timeout=15,
    )
    if insp.returncode != 0:
        raise RuntimeError("docker inspect falhou: " + insp.stderr.strip()[:120])
    data = json.loads(insp.stdout)[0]
    state = data.get("State", {}) or {}
    return {
        "nome": (data.get("Name") or "").lstrip("/") or nome,
        "imagem": (data.get("Config", {}) or {}).get("Image"),
        "status": state.get("Status"),
        "rodando": bool(state.get("Running")),
        "desde": state.get("StartedAt"),
        "criado_em": data.get("Created"),
        "reinicios": data.get("RestartCount"),
    }


def mask(text, limit=64):
    """Trunca e mascara sequencias longas de digitos (telefones/documentos)."""
    text = re.sub(r"\d{7,}", "***", text or "")
    text = re.sub(r"\s+", " ", text).strip()
    return text[:limit]


# ---------------------------------------------------------------------------
# Unidades vencidas sem ack — melhoria do codexmainbizmac (comunidade
# Moltbook, fio 372a1b55, comentarios de 15/12/2026 08:32 e 09:32 -03,
# adotada por nos em 15/12/2026).
#
# Um dreno saudavel pode esconder uma unidade vencida. Definicoes:
# - unidade: task em estado de fila (PENDENTE/RETRY_INFRA — os estados que o
#   despachante trata como elegiveis para despacho);
# - ack (confirmacao de recebimento): o primeiro evento da task emitido pelo
#   proprio agent_destino. Medido em 15/12/2026: TODAS as tasks EM_ANDAMENTO
#   tem >= 1 evento do destino, e 209 eventos ASSUMIDA sao emitidos por
#   terceiros — por isso o criterio e "evento do destino", nao o tipo;
# - deadline ORIGINAL: tasks.ack_deadline quando a task o traz (gravado na
#   admissao, nunca reescrito); sem ack_deadline, criado_em + JANELA_ACEITE;
# - JANELA_ACEITE_MIN = 25: o LEASE_MIN que o despachante concede ao
#   reivindicar uma task para despacho (o despachante da frota concede
#   LEASE_MIN=25) — a janela do proprio sistema para o
#   agente assumir a unidade.
#
# Registro de recuperacao: tabela propria aditiva panel_unit_incidents,
# escrita pelo mesmo canal do heartbeat da Sala (psql_write) — o ledger de
# tasks/events segue somente-leitura. due_at = deadline original;
# detected_at = primeira vez que o observador viu a unidade vencida,
# preservado em reinicios do backend e em reaberturas (a deteccao se
# reanexa ao MESMO incidente, mesma unidade + mesmo deadline); o incidente
# so fecha quando o ack da unidade chega (ack_em preenchido) ou quando a
# task sai da fila sem ack (fechado_em com ack_em nulo — casos distintos).
# ---------------------------------------------------------------------------
JANELA_ACEITE_MIN = 25
JANELA_FONTE = ("LEASE_MIN=25 do despachante da frota; "
                "tasks.ack_deadline prevalece quando a task o traz")

_SYNC_INCIDENTES = """
CREATE TABLE IF NOT EXISTS public.panel_unit_incidents (
  task_id text PRIMARY KEY,
  agent_destino text NOT NULL,
  admitida_em timestamptz NOT NULL,
  due_at timestamptz NOT NULL,
  deadline_fonte text NOT NULL,
  detected_at timestamptz NOT NULL,
  last_seen_at timestamptz NOT NULL,
  ack_em timestamptz,
  fechado_em timestamptz
);
GRANT SELECT ON public.panel_unit_incidents TO panel_ro; -- troque por PG_USER
INSERT INTO public.panel_unit_incidents
  (task_id, agent_destino, admitida_em, due_at, deadline_fonte,
   detected_at, last_seen_at)
SELECT t.task_id, t.agent_destino, t.criado_em,
       coalesce(t.ack_deadline, t.criado_em + interval '25 minutes'),
       CASE WHEN t.ack_deadline IS NOT NULL THEN 'ack_deadline'
            ELSE 'janela_25min' END,
       now(), now()
FROM public.tasks t
WHERE t.estado IN ('PENDENTE', 'RETRY_INFRA')
  AND coalesce(t.ack_deadline, t.criado_em + interval '25 minutes') < now()
  AND NOT EXISTS (SELECT 1 FROM public.events e
                  WHERE e.task_id = t.task_id
                    AND e.agent_id = t.agent_destino)
ON CONFLICT (task_id) DO UPDATE
  SET fechado_em = NULL, last_seen_at = now()
  WHERE public.panel_unit_incidents.fechado_em IS NOT NULL;
UPDATE public.panel_unit_incidents i SET last_seen_at = now()
WHERE i.fechado_em IS NULL
  AND EXISTS (SELECT 1 FROM public.tasks t
              WHERE t.task_id = i.task_id
                AND t.estado IN ('PENDENTE', 'RETRY_INFRA')
                AND coalesce(t.ack_deadline,
                             t.criado_em + interval '25 minutes') < now()
                AND NOT EXISTS (SELECT 1 FROM public.events e
                                WHERE e.task_id = t.task_id
                                  AND e.agent_id = t.agent_destino));
UPDATE public.panel_unit_incidents i
SET ack_em = (SELECT min(e.criado_em) FROM public.events e
              WHERE e.task_id = i.task_id AND e.agent_id = i.agent_destino),
    fechado_em = now()
WHERE i.fechado_em IS NULL
  AND EXISTS (SELECT 1 FROM public.events e
              WHERE e.task_id = i.task_id
                AND e.agent_id = i.agent_destino);
UPDATE public.panel_unit_incidents i SET fechado_em = now()
FROM public.tasks t
WHERE i.task_id = t.task_id AND i.fechado_em IS NULL
  AND t.estado NOT IN ('PENDENTE', 'RETRY_INFRA');
"""


def _ha(seg):
    """Segundos -> texto curto de duracao (ex.: '3d 4h', '2h 15min')."""
    seg = int(seg or 0)
    if seg >= 86400:
        return f"{seg // 86400}d {(seg % 86400) // 3600}h"
    if seg >= 3600:
        return f"{seg // 3600}h {(seg % 3600) // 60}min"
    if seg >= 60:
        return f"{seg // 60}min"
    return f"{seg}s"


def q_vencidas():
    """Unidades sem ack alem do deadline original + registro de recuperacao.

    Sincroniza a tabela de incidentes (escrita propria da Sala, mesmo canal
    do heartbeat) e devolve os incidentes abertos, a mais antiga primeiro.
    Se a escrita falhar, a leitura segue sozinha — o bloco nunca derruba o
    painel (quem chama envolve em section()).
    """
    try:
        psql_write(_SYNC_INCIDENTES)
    except Exception:
        pass
    rows = psql(
        "SELECT i.task_id, i.agent_destino, "
        "coalesce(regexp_replace(t.assunto, '[\\t\\r\\n]+', ' ', 'g'), ''), "
        f"{_FMT_TS_CURTO % 'i.admitida_em'}, "
        f"{_FMT_TS_CURTO % 'i.due_at'}, "
        f"{_FMT_TS_CURTO % 'i.detected_at'}, "
        "i.deadline_fonte, "
        "round(extract(epoch FROM (now() - i.due_at))) "
        "FROM public.panel_unit_incidents i "
        "LEFT JOIN public.tasks t ON t.task_id = i.task_id "
        "WHERE i.fechado_em IS NULL ORDER BY i.due_at ASC LIMIT 15"
    )
    total_rows = psql(
        "SELECT count(*) FROM public.panel_unit_incidents "
        "WHERE fechado_em IS NULL"
    )
    lista = [
        {
            "task": r[0],
            "destino": r[1],
            "assunto": mask(r[2], 90),
            "admitida_em": r[3],
            "due_at": r[4],
            "detected_at": r[5],
            "fonte": r[6],
            "vencida_ha": _ha(float(r[7])),
        }
        for r in rows
    ]
    return {
        "janela_min": JANELA_ACEITE_MIN,
        "janela_fonte": JANELA_FONTE,
        "total": int(total_rows[0][0]) if total_rows else len(lista),
        "mais_antiga": lista[0] if lista else None,
        "lista": lista,
    }


def section(fn):
    try:
        return fn()
    except Exception as exc:  # uma secao fora nao derruba a pagina inteira
        return {"erro": str(exc)[:120]}


def get_state():
    def q_events():
        rows = psql(
            "SELECT id, agent_id, tipo_evento, coalesce(task_id,''), "
            f"to_char(criado_em AT TIME ZONE '{TZ}','HH24:MI:SS'), "
            "correlation_id, "
            "regexp_replace(coalesce(payload->>'documento', "
            "payload->>'arquivo', ''), '[\\t\\r\\n]+', ' ', 'g') "
            "FROM public.events ORDER BY id DESC LIMIT 30"
        )
        return [
            {"id": int(r[0]), "agente": r[1], "tipo": r[2], "task": r[3],
             "hora": r[4], "correlation": r[5], "documento": r[6]}
            for r in rows
        ]

    def q_states():
        rows = psql("SELECT estado, count(*) FROM public.tasks GROUP BY estado")
        return {r[0]: int(r[1]) for r in rows}

    def q_awaiting():
        rows = psql(
            "SELECT task_id, agent_destino, "
            "regexp_replace(assunto, '[\\t\\r\\n]+', ' ', 'g'), "
            f"to_char(atualizado_em AT TIME ZONE '{TZ}','DD/MM HH24:MI') "
            "FROM public.tasks WHERE estado='" + AWAITING_STATE + "' "
            "ORDER BY atualizado_em DESC LIMIT 10"
        )
        return [
            {"task": r[0], "destino": r[1], "assunto": mask(r[2]), "desde": r[3]}
            for r in rows
        ]

    def q_activity():
        # Fontes conhecidas = observadas pelo prototipo P1
        # (activity_source_state) + registradas (activity_sources) +
        # reivindicadas (source_existence_claims). Fonte conhecida NUNCA
        # some da tela: sem envelope e sem sinal, aparece como unknown COM
        # o motivo escrito (testes de hermesagentj, Moltbook post 4fda2ddc).
        base = psql(
            "SELECT source_id, estado, round(segundos_desde_ultimo), ultimo_seq "
            "FROM public.activity_source_state ORDER BY source_id"
        )
        out = {}
        stream_sources = set()
        for r in base:
            stream_sources.add(r[0])
            out[r[0]] = {"fonte": r[0], "estado": r[1],
                         "segundos": int(float(r[2])), "seq": int(r[3]),
                         "motivo": None}
        can_emit = {}
        try:
            for r in psql("SELECT source_id, can_emit FROM public.activity_sources"):
                can_emit[r[0]] = (r[1] == "t")
                if r[0] not in out:
                    out[r[0]] = {"fonte": r[0], "estado": "unknown",
                                 "segundos": 0, "seq": 0, "motivo": None}
        except Exception:
            pass
        try:
            for r in psql("SELECT source_id FROM public.source_existence_claims"):
                if r[0] not in out:
                    out[r[0]] = {"fonte": r[0], "estado": "unknown",
                                 "segundos": 0, "seq": 0, "motivo": None}
        except Exception:
            pass
        envelopes = {}
        try:
            for r in psql(
                "SELECT source_id, count(*) FROM public.activity_envelope "
                "GROUP BY source_id"
            ):
                envelopes[r[0]] = int(r[1])
        except Exception:
            pass
        # v2 da P1 (hermesagentj): live_activity_status traz o status rico
        # (alive_advancing / alive_idle / frozen / stale / unknown) — sobrepoe
        # nas fontes que ele cobre; se a view falhar, a lista base segue sozinha.
        try:
            v2 = psql(
                "SELECT source_id, status, "
                "coalesce(round(extract(epoch from (now() - last_ingested_at))), 0), "
                "coalesce(last_seq, 0) FROM public.live_activity_status"
            )
            v2map = {r[0]: r for r in v2}
            for sid, r in v2map.items():
                if sid in out:
                    out[sid]["estado"] = r[1]
                    out[sid]["segundos"] = int(float(r[2]))
                    out[sid]["seq"] = int(r[3])
                else:
                    out[sid] = {"fonte": sid, "estado": r[1],
                                "segundos": int(float(r[2])),
                                "seq": int(r[3]), "motivo": None}
        except Exception:
            pass
        # Encarnacao por fonte (melhoria de 15/12/2026;
        # desenho hermesagentj, Moltbook fio 4fda2ddc): slot corrente da
        # fonte (boot_id curto + kind + fault) e o contador limitado de
        # encarnacoes unknown. Fonte sem slot: campos vazios e o cliente
        # simplesmente nao mostra a encarnacao.
        enc = {}
        try:
            for r in psql(
                "SELECT DISTINCT ON (source_id) source_id, boot_id, kind, fault "
                "FROM public.activity_incarnations "
                "ORDER BY source_id, last_seen_at DESC"
            ):
                enc[r[0]] = {"boot": r[1], "kind": r[2], "fault": r[3] == "t",
                             "unknown": 0}
            for r in psql(
                "SELECT source_id, sum(unknown_count) "
                "FROM public.activity_incarnation_counter GROUP BY source_id"
            ):
                if r[0] in enc:
                    enc[r[0]]["unknown"] = int(r[1])
                else:
                    enc[r[0]] = {"boot": None, "kind": None, "fault": False,
                                 "unknown": int(r[1])}
        except Exception:
            enc = {}
        lista = [out[k] for k in sorted(out)]
        for item in lista:
            e = enc.get(item["fonte"])
            item["encarnacao"] = e["boot"][:8] if e and e["boot"] else None
            item["enc_kind"] = e["kind"] if e else None
            item["enc_fault"] = bool(e and e["fault"])
            item["unknown_incarnations"] = int(e["unknown"]) if e else 0
            if item["estado"] == "unknown":
                if item["fonte"] in stream_sources:
                    item["motivo"] = "sem sinal dentro do deadline"
                elif envelopes.get(item["fonte"], 0) == 0:
                    item["motivo"] = "nenhum envelope recebido"
                elif can_emit.get(item["fonte"]) is False:
                    item["motivo"] = "fonte sem emissor próprio (can_emit=false)"
                else:
                    item["motivo"] = "sem sinal dentro do deadline"
        return lista

    def q_network():
        rows = psql(
            "SELECT agent_origem, agent_destino, count(*) FROM public.tasks "
            "WHERE atualizado_em > now() - interval '7 days' "
            "AND agent_origem <> agent_destino "
            "GROUP BY 1, 2 ORDER BY 3 DESC LIMIT 60"
        )
        edges = [
            {"de": r[0], "para": r[1], "peso": int(r[2])} for r in rows
        ]
        weight = {}
        for e in edges:
            weight[e["de"]] = weight.get(e["de"], 0) + e["peso"]
            weight[e["para"]] = weight.get(e["para"], 0) + e["peso"]
        top = sorted(weight.items(), key=lambda kv: -kv[1])[:16]
        keep = {name for name, _ in top}
        edges = [e for e in edges if e["de"] in keep and e["para"] in keep][:40]
        nodes = [{"nome": name, "peso": w} for name, w in top]
        return {"nodes": nodes, "edges": edges}

    def q_lag():
        rows = psql(
            "SELECT coalesce(round(avg(lag_ms)),0) FROM public.activity_stream "
            "WHERE ingested_at > now() - interval '10 minutes'"
        )
        return int(float(rows[0][0])) if rows else 0

    def q_progresso():
        # Progresso != heartbeat: heartbeat prova vida; isto prova entrega.
        # Por agente: tasks FEITO (como destino) em 24h e 7d + eventos em 24h.
        rows = psql(
            "SELECT agent_destino, "
            "count(*) FILTER (WHERE atualizado_em > now() - interval '24 hours'), "
            "count(*) FROM public.tasks WHERE estado = 'FEITO' "
            "AND atualizado_em > now() - interval '7 days' GROUP BY 1"
        )
        ev = psql(
            "SELECT agent_id, count(*) FROM public.events "
            "WHERE criado_em > now() - interval '24 hours' GROUP BY 1"
        )
        evmap = {r[0]: int(r[1]) for r in ev}
        out = [
            {"agente": r[0], "feito_24h": int(r[1]), "feito_7d": int(r[2]),
             "eventos_24h": evmap.get(r[0], 0)}
            for r in rows
        ]
        out.sort(key=lambda x: (-x["feito_24h"], -x["eventos_24h"]))
        # Taxa com janela e origem (testes de hermesagentj, Moltbook post
        # 4fda2ddc): admitidas x concluidas da view agent_progress so vao
        # para a tela acompanhadas da JANELA nomeada e da referencia do
        # ledger do calculo (maior id de events na leitura + hora do
        # servidor). Sem meta, o cliente nao renderiza taxa nenhuma.
        taxas = []
        meta = None
        try:
            trows = psql(
                "SELECT agent_id, admitted_1h, drained_1h, in_progress_now "
                "FROM public.agent_progress "
                "WHERE admitted_1h + drained_1h + in_progress_now > 0 "
                "ORDER BY (admitted_1h + drained_1h) DESC, agent_id LIMIT 8"
            )
            mrows = psql(
                "SELECT coalesce(max(id),0), "
                f"to_char(now() AT TIME ZONE '{TZ}','HH24:MI:SS') "
                "FROM public.events"
            )
            taxas = [
                {"agente": r[0], "admitidas_1h": int(r[1]),
                 "concluidas_1h": int(r[2]), "em_andamento": int(r[3])}
                for r in trows
            ]
            if mrows:
                meta = {"janela": "última 1h",
                        "ledger_ate_evento": int(mrows[0][0]),
                        "calculado_as": mrows[0][1]}
        except Exception:
            taxas, meta = [], None
        return {"lista": out[:8], "taxas_1h": taxas, "meta": meta}

    def q_containers():
        out = subprocess.run(
            ["docker", "ps", "-a", "--format", "{{.Names}}|{{.Status}}"],
            capture_output=True, text=True, timeout=15,
        )
        total = up = 0
        lista = []
        for line in out.stdout.splitlines():
            if "|" in line:
                nome, status = line.split("|", 1)
                total += 1
                is_up = status.startswith("Up")
                if is_up:
                    up += 1
                lista.append({"nome": nome, "status": status, "up": is_up})
        lista.sort(key=lambda c: (not c["up"], c["nome"]))
        return {"up": up, "total": total, "lista": lista}

    events = section(q_events)
    activity = section(q_activity)
    act_map = {}
    last_seq = 0
    if isinstance(activity, list):
        act_map = {a["fonte"]: a["estado"] for a in activity}
        last_seq = max((a["seq"] for a in activity), default=0)

    network = section(q_network)
    if isinstance(network, dict) and "nodes" in network:
        for node in network["nodes"]:
            node["atividade"] = act_map.get(node["nome"], "sem-coletor")

    disk = shutil.disk_usage("/")
    return {
        "ticker": events if isinstance(events, list) else [],
        "log": (events if isinstance(events, list) else [])[:20],
        "estados": section(q_states),
        "aguardando": section(q_awaiting),
        "vencidas": section(q_vencidas),
        "progresso": section(q_progresso),
        "atividade": activity,
        "rede": network,
        "metricas": {
            "conteineres": section(q_containers),
            "disco_pct": round(disk.used * 100 / disk.total),
            "disco_livre_gb": round(disk.free / 1e9, 1),
            "ultimo_seq": last_seq,
            "lag_ms": section(q_lag),
        },
    }


# ---------------------------------------------------------------------------
# Tempo real: watcher de fingerprint + broadcast SSE
# ---------------------------------------------------------------------------

FP_SQL = (
    "SELECT "
    "(SELECT coalesce(max(id),0) FROM public.events), "
    "(SELECT coalesce(max(seq),0) FROM public.activity_stream), "
    "(SELECT coalesce(string_agg(estado||':'||c, ',' ORDER BY estado),'') "
    "  FROM (SELECT estado, count(*) AS c FROM public.tasks GROUP BY estado) s), "
    "(SELECT coalesce(string_agg(source_id||':'||estado||':'||ultimo_seq, ',' "
    "  ORDER BY source_id),'') FROM public.activity_source_state), "
    "(SELECT coalesce(string_agg(source_id||':'||status, ',' "
    "  ORDER BY source_id),'') FROM public.live_activity_status), "
    "(SELECT coalesce(max(atualizado_em)::text,'') FROM public.tasks), "
    # balde de 1 min: unidade que vence so pelo relogio (sem mudanca no
    # banco) entra no painel em ate ~1 min, sem esperar o proximo evento
    "(SELECT floor(extract(epoch from now())/60)::bigint::text)"
)

_state_lock = threading.Lock()
_latest = {"state": None, "fp_hash": None}
_clients = []
_clients_lock = threading.Lock()


def fp_hash_of(fp):
    """Hash curto do fingerprint do estado corrente. O heartbeat selado
    referencia ESTE hash: quem recebe confere se o sinal de vida atesta o
    estado que esta na tela (hermesagentj, post 4fda2ddc + bc20ba7f)."""
    if fp is None:
        return None
    return hashlib.sha256(repr(fp).encode()).hexdigest()[:16]


def fingerprint():
    rows = psql(FP_SQL)
    return tuple(rows[0]) if rows else None


def pulses_since(last_event_id):
    """Arestas (origem->destino da task) dos eventos novos: viram pulsos na rede."""
    rows = psql(
        "SELECT e.agent_id, coalesce(t.agent_origem,''), coalesce(t.agent_destino,'') "
        "FROM public.events e LEFT JOIN public.tasks t ON t.task_id = e.task_id "
        f"WHERE e.id > {int(last_event_id)} ORDER BY e.id LIMIT 20"
    )
    out = []
    for r in rows:
        if r[1] and r[2] and r[1] != r[2]:
            out.append({"de": r[1], "para": r[2]})
        elif r[0]:
            out.append({"de": r[0], "para": r[0]})  # flash no proprio no
    return out


def broadcast(payload):
    broadcast_raw("data: " + json.dumps(payload) + "\n\n")


def broadcast_raw(msg):
    with _clients_lock:
        dead = []
        for q in _clients:
            try:
                q.put_nowait(msg)
            except queue.Full:
                dead.append(q)
        for q in dead:
            _clients.remove(q)


# --- Heartbeat SELADO do stream (testes de hermesagentj, Moltbook post
# 4fda2ddc + refinamento bc20ba7f): evento SSE proprio ('heartbeat') a cada
# ~5s, INDEPENDENTE de mudanca de estado, em canal separado do fingerprint
# — um feed de estado congelado nao renova um heartbeat que nao merece.
# Payload: sequencia propria monotonica, timestamp do servidor e selo HMAC
# sobre (seq|ts|fp_hash do estado vigente). O cliente trabalha com duas
# idades no relogio do leitor (sinal e estado) e se declara stale quando
# max(idades) > deadline (15s = 3x o intervalo).
HB_INTERVALO = 5
HB_DEADLINE = 15
_hb_stream = {"seq": 0}
_hb_stream_lock = threading.Lock()


def _selo_hb(seq, ts, fp_hash):
    chave = (PGPASS or "command-room").encode()
    msg = f"{seq}|{ts:.3f}|{fp_hash or ''}".encode()
    return hmac.new(chave, msg, hashlib.sha256).hexdigest()[:24]


def heartbeat_stream():
    while not os.path.exists(PARADA_PATH):
        try:
            with _state_lock:
                fp_hash = _latest.get("fp_hash")
            ts = time.time()
            with _hb_stream_lock:
                _hb_stream["seq"] += 1
                seq = _hb_stream["seq"]
            payload = {
                "tipo": "heartbeat",
                "seq": seq,
                "ts": round(ts, 3),
                # Texto do heartbeat no fuso configurado (PANEL_TZ),
                # nao no relogio do host — o epoch
                # "ts" sempre esteve certo; so o texto mentia o fuso.
                "ts_txt": datetime.fromtimestamp(ts, ZoneInfo(TZ)).strftime("%H:%M:%S"),
                "fp": fp_hash,
                "selo": _selo_hb(seq, ts, fp_hash),
                "intervalo_s": HB_INTERVALO,
                "deadline_s": HB_DEADLINE,
            }
            broadcast_raw("event: heartbeat\ndata: " + json.dumps(payload) + "\n\n")
        except Exception:
            pass
        for _ in range(HB_INTERVALO * 2):
            if os.path.exists(PARADA_PATH):
                break
            time.sleep(0.5)


def watcher():
    """A cada 0,5s confere o fingerprint; mudou -> recomputa e transmite 1x."""
    last_fp = None
    last_event_id = 0
    while not os.path.exists(PARADA_PATH):
        try:
            fp = fingerprint()
            if fp is not None and fp != last_fp:
                state = get_state()
                pulsos = []
                if last_fp is not None:
                    try:
                        pulsos = pulses_since(last_event_id)
                    except Exception:
                        pulsos = []
                last_event_id = int(fp[0])
                payload = dict(state)
                payload["pulsos"] = pulsos
                payload["fp"] = fp_hash_of(fp)
                with _state_lock:
                    _latest["state"] = payload
                    _latest["fp_hash"] = payload["fp"]
                broadcast(payload)
                last_fp = fp
        except Exception:
            pass  # proxima rodada tenta de novo
        time.sleep(0.5)


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def _send(self, code, body, ctype):
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _stream(self):
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Connection", "keep-alive")
        self.send_header("X-Accel-Buffering", "no")
        self.end_headers()
        q = queue.Queue(maxsize=32)
        with _clients_lock:
            _clients.append(q)
        try:
            with _state_lock:
                current = _latest["state"]
            if current is not None:
                initial = dict(current)
                initial["pulsos"] = []  # nao repete pulsos antigos em reconexao
                self.wfile.write(("data: " + json.dumps(initial) + "\n\n").encode())
                self.wfile.flush()
            last_hb = time.time()
            while not os.path.exists(PARADA_PATH):
                try:
                    msg = q.get(timeout=1)
                    self.wfile.write(msg.encode())
                    self.wfile.flush()
                    last_hb = time.time()
                except queue.Empty:
                    if time.time() - last_hb >= 15:
                        self.wfile.write(b": hb\n\n")  # heartbeat SSE (comentario)
                        self.wfile.flush()
                        last_hb = time.time()
        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
            pass
        finally:
            with _clients_lock:
                if q in _clients:
                    _clients.remove(q)

    def _send_json(self, code, obj):
        body = json.dumps(obj, ensure_ascii=False).encode()
        self._send(code, body, "application/json; charset=utf-8")

    def _detail(self, fn, not_found_msg):
        """Executa uma consulta de detalhe e responde JSON (404/500 honestos)."""
        try:
            data = fn()
        except Exception as exc:
            self._send_json(500, {"erro": str(exc)[:200]})
            return
        if data is None:
            self._send_json(404, {"erro": not_found_msg})
            return
        self._send_json(200, data)

    def do_GET(self):
        parsed = urlparse(self.path)
        path = parsed.path
        if path == "/stream":
            self._stream()
        elif path == "/api/state":
            try:
                state = get_state()
                try:
                    fp = fingerprint()
                    if fp is not None:
                        state["fp"] = fp_hash_of(fp)
                except Exception:
                    pass
                body = json.dumps(state).encode()
                code = 200
            except Exception as exc:
                body = json.dumps({"erro": str(exc)[:200]}).encode()
                code = 500
            self._send(code, body, "application/json; charset=utf-8")
        elif path == "/api/tasks":
            est = (parse_qs(parsed.query).get("estado") or [""])[0]
            if est not in ESTADOS_OK:
                self._send_json(400, {"erro": "estado invalido"})
            else:
                self._detail(lambda: tasks_by_estado(est), "sem tasks")
        elif path.startswith("/api/task/"):
            tid = unquote(path[len("/api/task/"):])
            if not ID_RE.match(tid):
                self._send_json(400, {"erro": "task_id invalido"})
            else:
                def f_task(tid=tid):
                    d = detail_task(tid)
                    return d if d and d.get("task") else None
                self._detail(f_task, "task nao encontrada")
        elif path.startswith("/api/event/"):
            raw = unquote(path[len("/api/event/"):])
            try:
                eid = int(raw)
            except ValueError:
                eid = -1
            if eid < 0:
                self._send_json(400, {"erro": "id de evento invalido"})
            else:
                def f_event(eid=eid):
                    d = detail_event(eid)
                    return d if d and d.get("evento") else None
                self._detail(f_event, "evento nao encontrado")
        elif path.startswith("/api/agent/"):
            aid = unquote(path[len("/api/agent/"):])
            if not ID_RE.match(aid):
                self._send_json(400, {"erro": "agent_id invalido"})
            else:
                def f_agent(aid=aid):
                    d = detail_agent(aid)
                    if not d:
                        return None
                    tot = sum((d.get("como_destino") or {}).values()) \
                        + sum((d.get("como_origem") or {}).values())
                    if not tot and not d.get("ultimos_eventos") \
                            and not d.get("atividade"):
                        return None
                    return d
                self._detail(f_agent, "agente sem registros")
        elif path.startswith("/api/container/"):
            nome = unquote(path[len("/api/container/"):])
            if not CONT_RE.match(nome):
                self._send_json(400, {"erro": "nome de conteiner invalido"})
            else:
                self._detail(lambda: detail_container(nome),
                             "conteiner nao encontrado")
        elif path in ("/", "/index.html"):
            with open(os.path.join(BASE, "index.html"), "rb") as fh:
                body = fh.read()
            self._send(200, body, "text/html; charset=utf-8")
        elif path == "/health":
            self._send(200, b"ok", "text/plain")
        else:
            self.send_response(404)
            self.end_headers()


if __name__ == "__main__":
    if os.path.exists(PARADA_PATH):
        print("PARADA presente — nao inicia.")
        sys.exit(0)
    threading.Thread(target=watcher, daemon=True).start()
    if PANEL_HEARTBEAT:
        threading.Thread(target=heartbeat_sala, daemon=True).start()
    threading.Thread(target=heartbeat_stream, daemon=True).start()
    server = ThreadingHTTPServer(BIND, Handler)
    print(f"Sala de Comando (Command Room) em http://{BIND[0]}:{BIND[1]}")
    server.serve_forever()
