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
(5) Processo ao Vivo: linhas de terminal do que os agentes estao
executando, de quatro fontes — log real dos conteineres PROPRIOS da
frota (LOG_CONTAINERS; conteiner de cliente NUNCA tem log lido),
acoes registradas no ledger, entregas de IAs externas (sem feed ao
vivo) e eventos de sistema; repeticoes identicas do log bruto sao
fundidas com contador (uma parede de erros repetidos nao inunda a
tela); agente de cliente aparece SO com metadados — o conteudo do
payload nunca vai para a tela; (6) incidentes de unidade vencida
vivem em tabela propria (panel_unit_incidents), escritos pelo mesmo
canal do heartbeat.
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
    Todo o restante do painel segue somente-leitura (PG_USER)."""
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
    outra. Desenho do envelope: hermesagentj (Moltbook); ."""
    try:
        rows = psql(
            "SELECT coalesce(max(seq),0) FROM public.activity_stream "
            "WHERE source_id = 'command-room'"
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

# Agentes de cliente: no Agent Log so entram METADADOS — o conteudo do
# payload (pedido/conteudo e motivo) nunca vai para a tela (regra de
# escopo do dono da frota).
AGENTES_CLIENTE = {"client-agent-a", "client-agent-b"}


# ---------------------------------------------------------------------------
# Processo ao Vivo: linhas de terminal do que os agentes estao executando.
# Fontes: (1) log real dos conteineres PROPRIOS da frota (docker logs) —
# conteiner de cliente NUNCA tem log lido; (2) acoes de agentes registradas
# no ledger pelo coletor; (3) eventos do ledger de IAs externas — so
# entregas registradas, sem feed ao vivo; (4) eventos de execucao dos
# agentes de sistema. Cliente no ledger: so metadados.
# Edite o mapa abaixo para a SUA frota: conteiner -> agent_id exibido.
# ---------------------------------------------------------------------------
LOG_CONTAINERS = {
    "worker-container": "worker-agent",
    "news-container": "news-agent",
    "office-container": "office-agent",
}
AGENTES_EXTERNOS = {"gemini", "chatgpt", "claude", "external-cli",
                    "externo-browser", "ai-studio-browser"}
_LOG_LINE_RE = re.compile(
    r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2},\d+ "
    r"(INFO|WARNING|ERROR|CRITICAL) ([\w\.]+): (.*)$")
_log_cache = {"ts": 0.0, "lines": []}


def _parse_docker_ts(raw):
    """Timestamp RFC3339 do docker logs --timestamps -> epoch (UTC)."""
    try:
        base = raw.split(".", 1)[0].replace("Z", "")
        dt = datetime.strptime(base, "%Y-%m-%dT%H:%M:%S")
        return dt.replace(tzinfo=ZoneInfo("UTC")).timestamp()
    except Exception:
        return 0.0


def container_log_lines():
    """Ultimas linhas semanticas (LEVEL modulo: msg) dos logs Hermes.

    Cache de 6s: o estado e recomputado a cada mudanca de fingerprint e
    docker logs nao precisa rodar em todas. Tracebacks e continuacoes
    sao descartados (so linhas de log de aplicacao entram).
    """
    now = time.time()
    if now - _log_cache["ts"] < 6 and _log_cache["lines"]:
        return _log_cache["lines"]
    out = []
    for cont, agente in LOG_CONTAINERS.items():
        try:
            r = subprocess.run(
                ["docker", "logs", "--timestamps", "--tail", "220", cont],
                capture_output=True, text=True, timeout=6)
            raw = (r.stdout or "") + (r.stderr or "")
        except Exception:
            continue
        prev = None
        for line in raw.splitlines():
            if " " not in line:
                continue
            ts_raw, rest = line.split(" ", 1)
            m = _LOG_LINE_RE.match(rest)
            if not m:
                continue
            level, module, msg = m.groups()
            texto = f"{level} {module}: {msg.strip()}"
            if texto == prev:
                continue
            prev = texto
            epoch = _parse_docker_ts(ts_raw)
            if not epoch:
                continue
            out.append({"ts": epoch, "agente": agente, "fonte": "container",
                        "texto": mask(texto, 200)})
    out.sort(key=lambda x: x["ts"])
    out = out[-70:]
    _log_cache["ts"] = now
    _log_cache["lines"] = out
    return out



# --- Processo ao Vivo: agrupamento de repeticoes (task
# SALA-AJUSTES-VISUAIS-20261215) -------------------------------------------
# A parede de 429 dos Hermes repetia a mesma linha dezenas de vezes com
# variacoes cosmeticas (tentativa, thread, tempo de espera). Linhas
# consecutivas do mesmo agente/fonte com o mesmo texto NORMALIZADO viram
# uma so - a mais recente - com o contador "rep" (a tela mostra "xN").
# A normalizacao apaga so o que varia sem mudar o fato: ids hex longos,
# numeros longos, numero do gateway, "attempt N/M", "N retries" e tempos
# de espera. Numeros curtos (ex.: BP-013, HTTP 429) NAO sao apagados:
# linha que difere por numero curto continua distinta e visivel.
_RE_NORM_HEX = re.compile(r"[0-9a-f]{16,}")
_RE_NORM_LONGNUM = re.compile(r"\d{6,}")
_RE_NORM_GATEWAY = re.compile(r"gateway_\d+")
_RE_NORM_ATTEMPT = re.compile(r"attempt \d+/\d+")
_RE_NORM_RETRIES = re.compile(r"\b\d+\s+retries\b")
_RE_NORM_ESPERA = re.compile(r"\b\d+(?:[.,]\d+)?\s*s\b")


def _norm_processo(texto):
    t = _RE_NORM_HEX.sub("#", texto)
    t = _RE_NORM_LONGNUM.sub("#", t)
    t = _RE_NORM_GATEWAY.sub("gateway_#", t)
    t = _RE_NORM_ATTEMPT.sub("attempt #", t)
    t = _RE_NORM_RETRIES.sub("# retries", t)
    t = _RE_NORM_ESPERA.sub("#s", t)
    return re.sub(r"\s+", " ", t).strip().lower()


def agrupa_processo(linhas):
    """Colapsa repeticoes do Processo ao Vivo em duas passadas:

    1) runs consecutivos (agente, fonte, texto normalizado) viram um so —
       vale p/ todas as fontes (eventos do ledger sao fatos discretos: so
       a repeticao colada some, cada ocorrencia separada continua visivel);
    2) so p/ fonte "container" (log bruto de conteiner): a mesma linha
       normalizada funde por chave na ocorrencia mais recente, somando o
       rep. Sem isso a parede nao cai: o 429 sai em ciclo de 3 linhas
       (streaming falhou / API falhou / retrying) e identicas nunca ficam
       consecutivas. A ordem cronologica se mantem: a linha fundida fica
       na posicao da ocorrencia mais recente.
    """
    out = []  # [chave, linha, rep]
    for l in linhas:
        chave = (l["agente"], l["fonte"], _norm_processo(l["texto"]))
        if out and out[-1][0] == chave:
            out[-1][1] = l  # fica a mais recente do run (ts/hora dela)
            out[-1][2] += 1
        else:
            out.append([chave, l, 1])
    # passada 2: funde as repeticoes de log hermes por chave
    pos = {}  # chave -> indice em out
    for i, item in enumerate(out):
        if item[1]["fonte"] != "container":
            continue
        if item[0] in pos:
            j = pos[item[0]]
            item[2] += out[j][2]
            out[j] = None  # a ocorrencia antiga some; fica a mais recente
        pos[item[0]] = i
    res = []
    for item in out:
        if item is None:
            continue
        _chave, l, rep = item
        if rep > 1:
            l = dict(l)
            l["rep"] = rep
        res.append(l)
    return res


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


def resultado_evento(tipo, payload_status, task_estado):
    """Desfecho curto do evento p/ a coluna RESULTADO do Agent Log.

    So afirma o que o dado sustenta, nesta ordem: status do payload
    (ATIVIDADE_MUSE traz success/failed/running), tipo do evento, estado
    final da task ligada. Sem base -> "" (a tela mostra "-").
    """
    st = (payload_status or "").strip().lower()
    if st == "success":
        return "Sucesso"
    if st == "failed":
        return "Falha"
    if st == "running":
        return "Em andamento"
    t = (tipo or "").upper()
    if t in ("FALHA", "ERRO", "FALHA_INFRA", "DLQ"):
        return "Falha"
    if t in ("NEGADO", "RECUSADO", "NEGACAO"):
        return "Negado"
    if t == "CONCLUSAO":
        return "Sucesso"
    if t == "PEDIDO_APROVACAO":
        return "Aguardando"
    est = (task_estado or "").upper()
    if est == "FEITO":
        return "Sucesso"
    if est == "CANCELADO":
        return "Cancelado"
    if est.startswith("DLQ"):
        return "Falha"
    return ""


# ---------------------------------------------------------------------------
# Unidades vencidas sem ack — melhoria do codexmainbizmac (comunidade
# Moltbook, fio 372a1b55, comentarios de 15/12/2026 08:32 e 09:32 -03,
# adotada por nos as 10:03).
#
# Um dreno saudavel pode esconder uma unidade vencida. Definicoes:
# - unidade: task em estado de fila (PENDENTE/RETRY_INFRA — os estados que o
#   despertador trata como elegiveis para despacho);
# - ack (confirmacao de recebimento): o primeiro evento da task emitido pelo
#   proprio agent_destino. Medido em 15/12/2026: TODAS as tasks EM_ANDAMENTO
#   tem >= 1 evento do destino, e 209 eventos ASSUMIDA sao emitidos por
#   terceiros — por isso o criterio e "evento do destino", nao o tipo;
# - deadline ORIGINAL: tasks.ack_deadline quando a task o traz (gravado na
#   admissao, nunca reescrito); sem ack_deadline, criado_em + JANELA_ACEITE;
# - JANELA_ACEITE_MIN = 25: o LEASE_MIN que o despertador concede ao
#   reivindicar uma task para despacho (despertador_agentes.py: LEASE_MIN=25;
#   auto_resume.py: LEASE_MIN=25) — a janela do proprio sistema para o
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
JANELA_FONTE = ("LEASE_MIN=25 do despertador_agentes.py e do auto_resume.py; "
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
GRANT SELECT ON public.panel_unit_incidents TO panel_ro;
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
        # Colunas de conteudo do Agent Log (pedido do dono da frota, 15/12/2026;
        # task SALA-PAINEIS-REDIMENSIONAVEIS-20261215): alem de documento,
        # cada linha traz pedido/conteudo e motivo (do payload), status,
        # resultado, origem->destino e duracao (da task ligada, via JOIN).
        # Sem dado, o campo vai vazio — nunca inventado. Agente de cliente
        # (AGENTES_CLIENTE): conteudo e motivo suprimidos (so metadados).
        rows = psql(
            "SELECT e.id, e.agent_id, e.tipo_evento, coalesce(e.task_id,''), "
            f"to_char(e.criado_em AT TIME ZONE '{TZ}','HH24:MI:SS'), "
            "e.correlation_id, "
            "regexp_replace(coalesce(e.payload->>'documento', "
            "e.payload->>'arquivo', ''), '[\\t\\r\\n]+', ' ', 'g'), "
            "coalesce(t.estado, ''), "
            "regexp_replace(coalesce(e.payload->>'assunto', "
            "e.payload->>'pedido', e.payload->>'titulo', "
            "e.payload->>'detalhe', e.payload->>'resumo', "
            "e.payload->>'descricao', e.payload->>'conteudo', "
            "e.payload->>'escopo', e.payload->>'objetivo', "
            "e.payload->>'decisao', e.payload->>'acao', "
            "e.payload->>'relato', e.payload->>'correcao', "
            "e.payload->>'visao', e.payload->>'teste', "
            "e.payload->>'esperado', e.payload->>'meta', "
            "e.payload->>'observacao', e.payload->>'nota', "
            "e.payload->>'mensagem', e.payload->>'texto', "
            "e.payload->>'conclusao', e.payload->>'pergunta', "
            "e.payload->>'resposta', "
            "(SELECT kv.v FROM jsonb_each_text(CASE WHEN jsonb_typeof(e.payload)='object' THEN e.payload ELSE '{}'::jsonb END) AS kv(k,v) WHERE length(kv.v) > 12 ORDER BY length(kv.v) DESC LIMIT 1), "
            "left(e.payload::text, 300)), "
            "'[\\t\\r\\n]+', ' ', 'g'), "
            "regexp_replace(coalesce(e.payload->>'motivo', "
            "e.payload->>'razao', ''), '[\\t\\r\\n]+', ' ', 'g'), "
            "coalesce(t.agent_origem, ''), coalesce(t.agent_destino, ''), "
            "coalesce(e.payload->>'status', ''), "
            "CASE WHEN t.task_id IS NULL THEN NULL ELSE "
            "round(extract(epoch FROM ("
            "CASE WHEN t.estado IN ('FEITO','CANCELADO','DLQ','DLQ_INFRA',"
            "'DLQ_NEGOCIO') THEN t.atualizado_em ELSE now() END "
            "- t.criado_em))) END "
            "FROM public.events e "
            "LEFT JOIN public.tasks t ON t.task_id = e.task_id "
            "ORDER BY e.id DESC LIMIT 30"
        )
        out = []
        for r in rows:
            cliente = r[1] in AGENTES_CLIENTE
            out.append(
                {"id": int(r[0]), "agente": r[1], "tipo": r[2], "task": r[3],
                 "hora": r[4], "correlation": r[5], "documento": r[6],
                 "status": r[7],
                 "conteudo": "" if cliente else mask(r[8], 110),
                 "motivo": "" if cliente else mask(r[9], 70),
                 "origem": r[10], "destino": r[11],
                 "resultado": resultado_evento(r[2], r[12], r[7]),
                 "duracao_s": (None if r[13] in (None, "")
                               else int(float(r[13])))}
            )
        return out

    def q_processo():
        # Mescla das fontes do Processo ao Vivo (bloco no topo do arquivo):
        # cada linha {ts, hora, agente, fonte, texto}; ordem cronologica
        # (mais antiga -> mais nova), tetos por fonte e teto geral de 80.
        linhas = []
        # (2) Muses: acoes registradas pelo coletor (ATIVIDADE_MUSE)
        try:
            rows = psql(
                "SELECT round(extract(epoch FROM e.criado_em)), e.agent_id, "
                "regexp_replace(coalesce(e.payload->>'titulo',''), "
                "'[\\t\\r\\n]+', ' ', 'g'), "
                "coalesce(e.payload->>'status','') "
                "FROM public.events e "
                "WHERE e.tipo_evento = 'ATIVIDADE_MUSE' "
                "ORDER BY e.id DESC LIMIT 40")
            muse = []
            for r in rows:
                st = {"success": "ok", "failed": "FALHA",
                      "running": "executando"}.get(r[3], r[3])
                texto = r[2] + (f" [{st}]" if st else "")
                muse.append({"ts": int(float(r[0])), "agente": r[1],
                             "fonte": "muse", "texto": mask(texto, 200)})
            muse.sort(key=lambda x: x["ts"])
            linhas.extend(muse[-25:])
        except Exception:
            pass
        # (4) Ledger - sistema: tipos de execucao dos agentes da casa.
        # Cliente: so metadados (tipo + task), nunca o assunto do payload.
        try:
            rows = psql(
                "SELECT round(extract(epoch FROM e.criado_em)), e.agent_id, "
                "e.tipo_evento, coalesce(e.task_id,''), "
                "regexp_replace(coalesce(e.payload->>'assunto', "
                "e.payload->>'titulo', e.payload->>'resumo', ''), "
                "'[\\t\\r\\n]+', ' ', 'g') "
                "FROM public.events e "
                "WHERE e.tipo_evento <> 'ATIVIDADE_MUSE' AND ("
                "e.tipo_evento LIKE 'DESPACHO%' OR "
                "e.tipo_evento LIKE 'CONCLUSAO%' OR "
                "e.tipo_evento LIKE 'EXECUCAO%' OR "
                "e.tipo_evento LIKE 'INICIO%' OR "
                "e.tipo_evento LIKE 'PROGRESSO%' OR "
                "e.tipo_evento LIKE 'MISSAO%' OR "
                "e.tipo_evento LIKE 'COBRANCA%' OR "
                "e.tipo_evento LIKE 'ENTREGA%' OR "
                "e.tipo_evento LIKE 'ASSUNCAO%' OR "
                "e.tipo_evento LIKE 'AUTO_RESUME%' OR "
                "e.tipo_evento LIKE 'FALHA%' OR "
                "e.tipo_evento = 'FEITO') "
                "ORDER BY e.id DESC LIMIT 45")
            sis = []
            for r in rows:
                if r[1] in AGENTES_CLIENTE:
                    texto = r[2] + (f" - {r[3]}" if r[3] else "")
                else:
                    texto = r[2] + ((f" - {mask(r[4], 90)}") if r[4] else "")
                    texto += (f" - {r[3]}" if r[3] else "")
                sis.append({"ts": int(float(r[0])), "agente": r[1],
                            "fonte": "sistema", "texto": mask(texto, 200)})
            sis.sort(key=lambda x: x["ts"])
            linhas.extend(sis[-35:])
        except Exception:
            pass
        # (3) Externas: consulta propria (nao disputam vaga com o fluxo do
        # dia) - agentes externos OU tipos de entrega/estudo de IA externa.
        # O rotulo do agente sai do nome do evento quando ele nomeia a IA
        # (CHATGPT -> chatgpt; AI_STUDIO -> gemini); senao fica o autor do
        # registro. Sao ENTREGAS REGISTRADAS: nao ha feed ao vivo de IA
        # externa e a linha diz isso.
        ext = []
        try:
            rows = psql(
                "SELECT round(extract(epoch FROM e.criado_em)), e.agent_id, "
                "e.tipo_evento, coalesce(e.task_id,'') "
                "FROM public.events e "
                "WHERE e.agent_id IN ('gemini','chatgpt','claude','external-cli',"
                "'externo-browser','ai-studio-browser') "
                "OR e.tipo_evento LIKE 'RETORNO%' "
                "OR e.tipo_evento LIKE 'ESTUDO_AI_STUDIO%' "
                "OR e.tipo_evento LIKE 'CORRECAO_MODELO%' "
                "OR e.tipo_evento = 'PACOTE_ENVIADO_EXTERNAS' "
                "ORDER BY e.id DESC LIMIT 10")
            for r in rows:
                agente_l = r[1]
                if r[2].startswith("RETORNO_CHATGPT"):
                    agente_l = "chatgpt"
                elif "AI_STUDIO" in r[2] or "AISTUDIO" in r[2]:
                    agente_l = "gemini"
                texto = (r[2] + (f" - {r[3]}" if r[3] else "")
                         + " - entrega registrada (sem feed ao vivo)")
                ext.append({"ts": int(float(r[0])), "agente": agente_l,
                            "fonte": "externa", "texto": mask(texto, 200)})
            ext.sort(key=lambda x: x["ts"])
        except Exception:
            ext = []
        # (1) log real dos conteineres proprios (cache de 6s)
        try:
            linhas.extend(container_log_lines()[-45:])
        except Exception:
            pass
        linhas.sort(key=lambda x: x["ts"])
        linhas = agrupa_processo(linhas)
        linhas = linhas[-80:]
        if ext and not any(l["fonte"] == "externa" for l in linhas):
            linhas = ext[-3:] + linhas[-77:]
        zi = ZoneInfo(TZ)
        hoje = datetime.now(zi).date()
        for l in linhas:
            dt = datetime.fromtimestamp(l["ts"], zi)
            l["hora"] = (dt.strftime("%H:%M:%S") if dt.date() == hoje
                         else dt.strftime("%d/%m %H:%M:%S"))
        return linhas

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
        # Encarnacao por fonte (Pacote B, SALA-COMANDO-MELHORIAS-20261215;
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
        "processo": section(q_processo),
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
                # Pacote B (15/12/2026): texto no fuso da casa
                # (no fuso configurado, PANEL_TZ), nao no relogio UTC do host — o epoch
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
