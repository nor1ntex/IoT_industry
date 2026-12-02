"""
Lambda de processamento da linha simulada (M1 esteira, M2 processamento, M3 resfriamento).

Entrada : mensagens encaminhadas pela IoT Rule (telemetria e ACK de comandos).
Saida   : pontos no InfluxDB 1.x (telemetry, events, commands) e comandos MQTT
          publicados em factory/<mX>/command.

Somente biblioteca padrao + boto3 (ja incluso no runtime Python da Lambda).
Nenhuma credencial fica no codigo: tudo vem de variaveis de ambiente.

Variaveis de ambiente
  INFLUX_URL          ex.: http://54.12.34.56:8086   (obrigatoria)
  INFLUX_DB           factory
  INFLUX_USER         usuario do InfluxDB com escrita/leitura no banco
  INFLUX_PASSWORD     senha
  IOT_DATA_ENDPOINT   ex.: https://xxxxxxxx-ats.iot.us-east-1.amazonaws.com
  COMMAND_MODE        mqtt (padrao) | influx (contingencia) | off
  ALLOWED_CLIENT_IDS  ex.: factory-node-red   (vazio = nao valida client id)
  PERSIST_SAMPLES     3   amostras seguidas para a regra de persistencia (R3)
  COMMAND_COOLDOWN_S  60  janela anti-repeticao de um mesmo comando
  MAX_CLOCK_SKEW_S    0   0 = nao valida atraso do timestamp
"""
import base64
import json
import logging
import math
import os
import re
import urllib.error
import urllib.parse
import urllib.request
import uuid
from datetime import datetime, timezone

log = logging.getLogger()
log.setLevel(logging.INFO)


def env(nome, padrao=""):
    return os.environ.get(nome, padrao).strip()


# ----------------------------------------------------------------------------
# Contrato de dados (ver docs/documento-de-dados.md)
# ----------------------------------------------------------------------------
# Faixas de PLAUSIBILIDADE: fora disso a leitura e tratada como invalida (sensor/mensagem).
VARIAVEIS = {
    "M1": {"speed_m_min": (0, 60), "motor_temp_c": (-20, 200), "current_a": (0, 60)},
    "M2": {"temperature_c": (-20, 250), "vibration_mm_s": (0, 50), "power_kw": (0, 30)},
    "M3": {"fluid_temp_c": (-20, 120), "pressure_bar": (0, 10), "flow_l_min": (0, 200)},
}
OPCIONAIS_NUM = {"speed_setpoint_pct": (0, 100), "parts_cycle": (0, 10000), "production_rate_ppm": (0, 10000)}
UNIDADES = {"speed_m_min": "m/min", "motor_temp_c": "°C", "current_a": "A", "temperature_c": "°C",
            "vibration_mm_s": "mm/s", "power_kw": "kW", "fluid_temp_c": "°C", "pressure_bar": "bar",
            "flow_l_min": "L/min"}
ESTADOS = {"DESLIGADA": 0, "OPERANDO": 1, "ALERTA": 2, "FALHA": 3}
NIVEIS = ["NORMAL", "ATENCAO", "CRITICO"]          # ATENCAO = ATENÇÃO, CRITICO = CRÍTICO

# Limites de classificacao (didaticos): (direcao, atencao, critico, histerese, regra)
LIMITES = {
    "M1": {"motor_temp_c": ("alto", 70, 85, 3, "LIM-M1-TEMP"),
           "current_a": ("alto", 15, 18, 1, "LIM-M1-CORR")},
    "M2": {"temperature_c": ("alto", 80, 90, 3, "R1"),
           "vibration_mm_s": ("alto", 4.5, 7.1, 0.5, "LIM-M2-VIB"),
           "power_kw": ("alto", 7.5, 9.0, 0.3, "LIM-M2-POT")},
    "M3": {"flow_l_min": ("baixo", 30, 15, 3, "R2"),
           "pressure_bar": ("baixo", 1.5, 1.0, 0.15, "LIM-M3-PRES"),
           "fluid_temp_c": ("alto", 30, 35, 1.5, "LIM-M3-TFLU")},
}
ID_OK = re.compile(r"^[A-Za-z0-9_.:-]{1,80}$")


class InfluxErro(Exception):
    pass


# ----------------------------------------------------------------------------
# InfluxDB 1.x (HTTP API: /write com line protocol e /query com InfluxQL)
# ----------------------------------------------------------------------------
def _influx(metodo, caminho, params, corpo=None):
    url = env("INFLUX_URL").rstrip("/")
    if not url:
        raise InfluxErro("INFLUX_URL nao configurada nas variaveis de ambiente da Lambda")
    req = urllib.request.Request(f"{url}{caminho}?{urllib.parse.urlencode(params)}", data=corpo, method=metodo)
    usuario, senha = env("INFLUX_USER"), env("INFLUX_PASSWORD")
    if usuario:
        token = base64.b64encode(f"{usuario}:{senha}".encode()).decode()
        req.add_header("Authorization", f"Basic {token}")
    if corpo is not None:
        req.add_header("Content-Type", "text/plain; charset=utf-8")
    try:
        with urllib.request.urlopen(req, timeout=float(env("HTTP_TIMEOUT_S", "4"))) as resp:
            return resp.read()
    except urllib.error.HTTPError as e:
        detalhe = e.read().decode(errors="replace")[:300]
        raise InfluxErro(f"InfluxDB respondeu HTTP {e.code} em {caminho}: {detalhe}") from None
    except (urllib.error.URLError, TimeoutError, OSError) as e:
        raise InfluxErro(f"Sem conexao com o InfluxDB em {url} ({e}). Verifique IP, porta 8086 e Security Group") from None


def consultar(*consultas):
    """Executa varias consultas InfluxQL de uma vez. Retorna uma lista de linhas (dicts) por consulta."""
    corpo = _influx("GET", "/query", {"db": env("INFLUX_DB", "factory"), "q": ";".join(consultas), "epoch": "ms"})
    dados = json.loads(corpo or b"{}")
    saida = [[] for _ in consultas]
    for i, res in enumerate(dados.get("results", [])):
        idx = res.get("statement_id", i)
        if "error" in res:
            raise InfluxErro(f"Erro InfluxQL na consulta {idx}: {res['error']}")
        for serie in res.get("series", []) or []:
            colunas = serie.get("columns", [])
            for valores in serie.get("values", []):
                saida[idx].append(dict(zip(colunas, valores)))
    return saida


def _esc_tag(v):
    return str(v).replace("\\", "\\\\").replace(",", "\\,").replace("=", "\\=").replace(" ", "\\ ")


def _campo(v):
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, int):
        return f"{v}i"
    if isinstance(v, float):
        return f"{v:.4f}"
    texto = str(v).replace("\\", "\\\\").replace('"', '\\"').replace("\n", " ")
    return f'"{texto}"'


def linha(medida, tags, campos, ts_ms):
    """Converte um ponto em line protocol. Inteiros -> sufixo i; floats sempre com casas decimais."""
    tags_txt = "".join(f",{k}={_esc_tag(v)}" for k, v in sorted(tags.items()) if v not in (None, ""))
    campos_txt = ",".join(f"{k}={_campo(v)}" for k, v in campos.items() if v is not None)
    return f"{medida}{tags_txt} {campos_txt} {int(ts_ms)}"


def gravar(pontos):
    if not pontos:
        return
    corpo = "\n".join(linha(*p) for p in pontos).encode("utf-8")
    _influx("POST", "/write", {"db": env("INFLUX_DB", "factory"), "precision": "ms"}, corpo)


# ----------------------------------------------------------------------------
# AWS IoT (publicacao de comandos)
# ----------------------------------------------------------------------------
_iot = None


def publicar(topico, mensagem):
    global _iot
    if _iot is None:
        import boto3  # incluso no runtime da Lambda
        endpoint = env("IOT_DATA_ENDPOINT")
        if not endpoint:
            endpoint = boto3.client("iot").describe_endpoint(endpointType="iot:Data-ATS")["endpointAddress"]
        if not endpoint.startswith("http"):
            endpoint = "https://" + endpoint
        _iot = boto3.client("iot-data", endpoint_url=endpoint)
    _iot.publish(topic=topico, qos=1, payload=json.dumps(mensagem).encode("utf-8"))


# ----------------------------------------------------------------------------
# Utilidades
# ----------------------------------------------------------------------------
def agora_ms():
    return int(datetime.now(timezone.utc).timestamp() * 1000)


def agora_iso():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def iso_para_ms(texto):
    dt = datetime.fromisoformat(str(texto).replace("Z", "+00:00"))
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return int(dt.timestamp() * 1000)


def q(texto):
    """Literal de string InfluxQL (os ids ja foram validados por regex)."""
    return "'" + str(texto).replace("\\", "\\\\").replace("'", "\\'") + "'"


def rodando(estado):
    return estado in ("OPERANDO", "ALERTA")


def registrar(severidade, evento, **dados):
    getattr(log, severidade)(json.dumps({"evento": evento, **dados}, ensure_ascii=False, default=str))


def ponto_evento(maquina, tipo, nivel, regra, mensagem, ts_ms, **extra):
    campos = {"message": mensagem, "level_code": NIVEIS.index(nivel) if nivel in NIVEIS else 0}
    campos.update({k: v for k, v in extra.items() if v is not None})
    return ("events", {"machine_id": maquina, "kind": tipo, "level": nivel, "rule": regra}, campos, ts_ms)


# ----------------------------------------------------------------------------
# Validacao (estrutura, tipos, faixas, origem e presenca de campos)
# ----------------------------------------------------------------------------
def validar_telemetria(ev):
    erros = []
    for campo in ("event_id", "machine_id", "timestamp", "state"):
        if campo not in ev or ev[campo] in (None, ""):
            erros.append(f"campo ausente: {campo}")
    maquina = str(ev.get("machine_id", "")).upper()
    if maquina not in VARIAVEIS:
        erros.append(f"machine_id invalido: {ev.get('machine_id')!r}")
        return erros, maquina
    if "event_id" in ev and not ID_OK.match(str(ev["event_id"])):
        erros.append("event_id com formato invalido")
    topico = str(ev.get("mqtt_topic", ""))
    if topico and (topico.split("/") + ["", ""])[1].upper() != maquina:
        erros.append(f"origem inconsistente: machine_id {maquina} publicado em {topico}")
    permitidos = [c.strip() for c in env("ALLOWED_CLIENT_IDS").split(",") if c.strip()]
    if permitidos and "client_id" in ev and ev.get("client_id") not in permitidos:
        erros.append(f"client_id nao autorizado: {ev.get('client_id')}")
    if "state" in ev and ev.get("state") not in ESTADOS:
        erros.append(f"state invalido: {ev.get('state')!r} (use {'/'.join(ESTADOS)})")
    if ev.get("timestamp"):
        try:
            ts = iso_para_ms(ev["timestamp"])
            limite = float(env("MAX_CLOCK_SKEW_S", "0"))
            if limite > 0 and abs(agora_ms() - ts) > limite * 1000:
                erros.append(f"timestamp fora da janela de {limite:.0f}s")
        except (ValueError, TypeError):
            erros.append(f"timestamp nao e ISO 8601: {ev.get('timestamp')!r}")
    faixas = dict(VARIAVEIS[maquina])
    for nome, faixa in list(OPCIONAIS_NUM.items()):
        if nome in ev:
            faixas[nome] = faixa
    for nome, (minimo, maximo) in faixas.items():
        v = ev.get(nome)
        if v is None:
            erros.append(f"campo ausente: {nome}")
        elif isinstance(v, bool) or not isinstance(v, (int, float)) or math.isnan(v):
            erros.append(f"tipo invalido em {nome}: esperado numero, veio {type(v).__name__}")
        elif not minimo <= v <= maximo:
            erros.append(f"{nome}={v} fora da faixa plausivel [{minimo}, {maximo}]")
    return erros, maquina


def validar_ack(ev):
    erros = []
    for campo in ("command_id", "machine_id", "action", "status"):
        if not ev.get(campo):
            erros.append(f"campo ausente: {campo}")
    if ev.get("command_id") and not ID_OK.match(str(ev["command_id"])):
        erros.append("command_id com formato invalido")
    if str(ev.get("machine_id", "")).upper() not in VARIAVEIS:
        erros.append("machine_id invalido")
    return erros


# ----------------------------------------------------------------------------
# Classificacao com histerese
# ----------------------------------------------------------------------------
def classificar(valor, limite, nivel_anterior):
    """0 NORMAL, 1 ATENCAO, 2 CRITICO. Para PERMANECER num nivel basta ficar dentro da folga
    (histerese); para ENTRAR e preciso cruzar o limite cheio. Evita oscilacao (flapping)."""
    direcao, atencao, critico, folga, _ = limite

    def passou(lim, usar_folga):
        f = folga if usar_folga else 0
        return valor >= lim - f if direcao == "alto" else valor <= lim + f

    if passou(critico, nivel_anterior >= 2):
        return 2
    if passou(atencao, nivel_anterior >= 1):
        return 1
    return 0


def critico_bruto(ev):
    """Condicao critica da M2 usada na regra de persistencia R3 (sem histerese)."""
    return ev["temperature_c"] >= LIMITES["M2"]["temperature_c"][2] or \
        ev["vibration_mm_s"] >= LIMITES["M2"]["vibration_mm_s"][2]


# ----------------------------------------------------------------------------
# Comandos
# ----------------------------------------------------------------------------
def comando(maquina, acao, motivo, regra, origem, recentes, pontos, ts_ms, ts_ultimo_relato, valor=None):
    """Cria, publica e registra um comando.
    Anti-repeticao: se o MESMO comando ja foi enviado e a maquina alvo ainda nao enviou telemetria
    depois dele (ts_ultimo_relato), o comando ainda esta "em voo" -> nao reenvia. Se a maquina ja
    reportou depois do comando e continua no estado antigo, o comando se perdeu -> reenvia (retry)."""
    for c in recentes:
        if c.get("machine_id") == maquina and c.get("action") == acao and (c.get("time") or 0) >= ts_ultimo_relato:
            registrar("info", "comando_suprimido", maquina=maquina, acao=acao,
                      motivo="mesmo comando ainda aguardando efeito na telemetria", ultimo=c.get("command_id"))
            return None
    cmd = {"command_id": f"cmd-{uuid.uuid4().hex[:12]}", "machine_id": maquina, "action": acao,
           "reason": motivo, "rule": regra, "origin_event_id": origem, "timestamp": agora_iso()}
    if valor is not None:
        cmd["value"] = valor
    modo = env("COMMAND_MODE", "mqtt").lower()
    status, erro = "SENT", None
    if modo == "mqtt":
        try:
            publicar(f"factory/{maquina.lower()}/command", cmd)
        except Exception as e:  # ex.: AccessDenied no Learner Lab -> contingencia automatica
            status, erro = "PENDING", f"publish falhou: {type(e).__name__}: {e}"[:250]
            registrar("error", "falha_publicar_comando", comando=cmd, erro=erro)
    elif modo == "influx":
        status = "PENDING"
    else:
        status = "DRY_RUN"
    recentes.append({"machine_id": maquina, "action": acao, "command_id": cmd["command_id"], "time": ts_ms})
    pontos.append(("commands", {"machine_id": maquina, "action": acao, "status": status},
                   {"command_id": cmd["command_id"], "reason": motivo, "rule": regra, "origin_event_id": origem,
                    "value": float(valor) if valor is not None else None, "payload": json.dumps(cmd), "error": erro},
                   ts_ms))
    pontos.append(ponto_evento(maquina, "COMMAND", "NORMAL", regra,
                               f"{acao} -> {maquina} ({motivo}) [{status}]", ts_ms + 1, command_id=cmd["command_id"]))
    registrar("info", "comando_emitido", comando=cmd, status=status)
    return cmd


# ----------------------------------------------------------------------------
# Processamento de telemetria
# ----------------------------------------------------------------------------
def processar_telemetria(ev):
    erros, maquina = validar_telemetria(ev)
    agora = agora_ms()
    if erros:
        registrar("warning", "evento_rejeitado", erros=erros, recebido=ev)
        try:
            gravar([ponto_evento(maquina if maquina in VARIAVEIS else "DESCONHECIDA", "REJECTED", "NORMAL",
                                 "VALIDACAO", "; ".join(erros)[:400], agora,
                                 event_id=str(ev.get("event_id", ""))[:80])])
        except InfluxErro as e:
            registrar("error", "falha_gravar_rejeicao", erro=str(e))
        return {"status": "rejected", "errors": erros}

    n_persist = max(2, int(env("PERSIST_SAMPLES", "3")))
    cooldown = int(env("COMMAND_COOLDOWN_S", "60"))
    eid = ev["event_id"]
    consultas = [
        f'SELECT count("state_code") FROM "telemetry" WHERE "event_id" = {q(eid)}',
        f'SELECT * FROM "telemetry" WHERE "machine_id" = {q(maquina)} ORDER BY time DESC LIMIT {n_persist - 1}',
    ]
    if maquina == "M2":
        consultas += [
            'SELECT * FROM "telemetry" WHERE "machine_id" = \'M3\' ORDER BY time DESC LIMIT 1',
            'SELECT * FROM "telemetry" WHERE "machine_id" = \'M1\' ORDER BY time DESC LIMIT 1',
            f'SELECT * FROM "commands" WHERE ("status" = \'SENT\' OR "status" = \'PENDING\') AND time > now() - {cooldown}s',
        ]
    res = consultar(*consultas)

    # 1) Duplicidade: o mesmo event_id nunca e processado duas vezes
    if res[0] and (res[0][0].get("count") or 0) > 0:
        registrar("warning", "evento_duplicado_ignorado", event_id=eid)
        gravar([ponto_evento(maquina, "REJECTED", "NORMAL", "DUPLICADO",
                             f"event_id {eid} repetido: ignorado, sem nova atuacao", agora, event_id=eid)])
        return {"status": "duplicate", "event_id": eid}

    anteriores = res[1]                       # mais recente primeiro
    anterior = anteriores[0] if anteriores else {}
    estado = ev["state"]
    ts_ev = iso_para_ms(ev["timestamp"])

    # 2) Classificacao por variavel (com histerese) e nivel da maquina
    campos = {"event_id": eid, "state": estado, "state_code": ESTADOS[estado],
              "running": 1 if rodando(estado) else 0}
    pontos, eventos_ts = [], agora
    nivel_maquina = 2 if estado == "FALHA" else 0
    for var, lim in LIMITES[maquina].items():
        valor = float(ev[var])
        campos[var] = valor
        if not rodando(estado) and lim[0] == "baixo":
            nivel = 0                         # maquina parada: vazao/pressao baixas sao esperadas
        else:
            nivel = classificar(valor, lim, int(anterior.get(f"lvl_{var}") or 0))
        campos[f"lvl_{var}"] = nivel
        nivel_maquina = max(nivel_maquina, nivel)
        nivel_ant = int(anterior.get(f"lvl_{var}") or 0)
        if nivel != nivel_ant:               # evento so na TRANSICAO (historico limpo, sem spam)
            eventos_ts += 2
            if nivel > nivel_ant:
                limite_txt = lim[2] if nivel == 2 else lim[1]
                sinal = ">=" if lim[0] == "alto" else "<="
                msg = f"{maquina} {var}={valor:.2f} {UNIDADES[var]} {sinal} {limite_txt} -> {NIVEIS[nivel]}"
                pontos.append(ponto_evento(maquina, "ALARM", NIVEIS[nivel], lim[4], msg, eventos_ts,
                                           variable=var, value=valor, event_id=eid))
            else:
                msg = f"{maquina} {var}={valor:.2f} {UNIDADES[var]} voltou para {NIVEIS[nivel]}"
                pontos.append(ponto_evento(maquina, "RECOVERY", NIVEIS[nivel], lim[4], msg, eventos_ts,
                                           variable=var, value=valor, event_id=eid))
    for extra, tipo in (("speed_setpoint_pct", float), ("parts_cycle", float), ("production_rate_ppm", float),
                        ("episode", int), ("seq", int), ("active_faults", str), ("stop_reason", str)):
        if ev.get(extra) is not None:
            try:
                campos[extra] = tipo(ev[extra])
            except (TypeError, ValueError):
                pass
    if maquina == "M2":
        campos["crit_raw"] = 1 if (rodando(estado) and critico_bruto(ev)) else 0
    campos["level_code"] = nivel_maquina
    campos["level"] = NIVEIS[nivel_maquina]

    if anterior and anterior.get("state") != estado:
        eventos_ts += 2
        nivel_estado = "CRITICO" if estado == "FALHA" else ("ATENCAO" if estado == "ALERTA" else "NORMAL")
        motivo = f" ({ev.get('stop_reason')})" if ev.get("stop_reason") else ""
        pontos.append(ponto_evento(maquina, "STATE", nivel_estado, "ESTADO",
                                   f"{maquina}: {anterior.get('state')} -> {estado}{motivo}", eventos_ts, event_id=eid))

    # 3) Regras com decisao de controle (avaliadas na chegada da M2)
    comandos = []
    if maquina == "M2" and rodando(estado):
        ult_m3 = res[2][0] if res[2] else {}
        ult_m1 = res[3][0] if res[3] else {}
        recentes = list(res[4])
        m1_rodando = rodando(ult_m1.get("state", ""))
        setpoint_m1 = float(ult_m1.get("speed_setpoint_pct") or 100)
        ts_m1 = int(ult_m1.get("time") or 0)          # instante do ultimo relato da esteira

        # R3 - persistencia: condicao critica da M2 em N amostras seguidas -> parada da M2 e da esteira
        historico = [campos["crit_raw"]] + [int(a.get("crit_raw") or 0) for a in anteriores]
        persistente = len(historico) >= n_persist and all(historico[:n_persist])
        if persistente:
            eventos_ts += 2
            pontos.append(ponto_evento("M2", "RULE", "CRITICO", "R3",
                                       f"M2 critica por {n_persist} amostras seguidas "
                                       f"(T={ev['temperature_c']:.1f} °C, vib={ev['vibration_mm_s']:.2f} mm/s): parada da linha",
                                       eventos_ts, event_id=eid))
            for alvo, relato in (("M2", ts_ev), ("M1", ts_m1)):
                if alvo == "M1" and not m1_rodando:
                    continue
                c = comando(alvo, "STOP", "PERSISTENT_CRITICAL_M2", "R3", eid, recentes, pontos, eventos_ts + 5, relato)
                eventos_ts += 10
                if c:
                    comandos.append(c)

        # R4 - dependencia: falha no resfriamento (M3) + M2 aquecendo -> reduzir velocidade da esteira (M1)
        nivel_m3 = int(ult_m3.get("level_code") or 0)
        if not persistente and nivel_m3 >= 1 and campos["lvl_temperature_c"] >= 1:
            if m1_rodando and setpoint_m1 > 50:
                c = comando("M1", "REDUCE_SPEED", "COOLING_FAILURE_M3_HEATING_M2", "R4", eid, recentes, pontos,
                            eventos_ts + 5, ts_m1, valor=50)
                eventos_ts += 10
                if c:
                    comandos.append(c)
                    pontos.append(ponto_evento("M2", "RULE", "ATENCAO", "R4",
                                               f"M3 em {NIVEIS[nivel_m3]} e M2 a {ev['temperature_c']:.1f} °C: "
                                               f"reduzir esteira para 50%", eventos_ts, event_id=eid))
                    eventos_ts += 2

        # R5 - recuperacao: M2 e M3 normais por 2 amostras -> restaurar velocidade da esteira
        normal_agora = campos["lvl_temperature_c"] == 0 and nivel_m3 == 0
        normal_antes = bool(anterior) and int(anterior.get("lvl_temperature_c") or 0) == 0
        if normal_agora and normal_antes and m1_rodando and setpoint_m1 < 100:
            c = comando("M1", "RESTORE_SPEED", "PROCESS_BACK_TO_NORMAL", "R5", eid, recentes, pontos,
                        eventos_ts + 5, ts_m1)
            eventos_ts += 10
            if c:
                comandos.append(c)
                pontos.append(ponto_evento("M2", "RULE", "NORMAL", "R5",
                                           "M2 e M3 normais por 2 amostras: restaurar esteira para 100%",
                                           eventos_ts, event_id=eid))
                eventos_ts += 2

    pontos.insert(0, ("telemetry", {"machine_id": maquina}, campos, ts_ev))
    gravar(pontos)
    registrar("info", "telemetria_processada", maquina=maquina, event_id=eid, estado=estado,
              nivel=NIVEIS[nivel_maquina], comandos=[c["command_id"] for c in comandos])
    return {"status": "ok", "machine_id": maquina, "level": NIVEIS[nivel_maquina],
            "commands": [{"command_id": c["command_id"], "action": c["action"], "machine_id": c["machine_id"]}
                         for c in comandos]}


# ----------------------------------------------------------------------------
# Processamento de ACK (confirmacao vinda do Node-RED)
# ----------------------------------------------------------------------------
def processar_ack(ev):
    erros = validar_ack(ev)
    agora = agora_ms()
    if erros:
        registrar("warning", "ack_rejeitado", erros=erros, recebido=ev)
        gravar([ponto_evento("DESCONHECIDA", "REJECTED", "NORMAL", "VALIDACAO_ACK", "; ".join(erros), agora)])
        return {"status": "rejected", "errors": erros}
    maquina = str(ev["machine_id"]).upper()
    cid = ev["command_id"]
    enviado = consultar(f'SELECT * FROM "commands" WHERE "command_id" = {q(cid)} ORDER BY time ASC LIMIT 1')[0]
    latencia = float(agora - enviado[0]["time"]) if enviado else None
    status_ack = str(ev.get("status"))
    pontos = [
        ("commands", {"machine_id": maquina, "action": str(ev["action"]).upper(), "status": "ACK"},
         {"command_id": cid, "ack_status": status_ack, "resulting_state": str(ev.get("resulting_state", "")),
          "detail": str(ev.get("detail", ""))[:300], "latency_ms": latencia,
          "speed_setpoint_pct": float(ev["speed_setpoint_pct"]) if isinstance(ev.get("speed_setpoint_pct"), (int, float)) else None},
         agora),
        ponto_evento(maquina, "ACK", "NORMAL", "ACK",
                     f"ACK {cid}: {ev['action']} -> {status_ack}, estado {ev.get('resulting_state', '?')}",
                     agora + 1, command_id=cid),
    ]
    gravar(pontos)
    registrar("info", "ack_recebido", command_id=cid, status=status_ack, latencia_ms=latencia,
              comando_encontrado=bool(enviado))
    return {"status": "ok", "ack": cid, "ack_status": status_ack, "latency_ms": latencia}


# ----------------------------------------------------------------------------
# Entrada da Lambda
# ----------------------------------------------------------------------------
def lambda_handler(event, context):
    if isinstance(event, (str, bytes)):
        try:
            event = json.loads(event)
        except ValueError:
            event = {"_bruto": str(event)[:200]}
    if not isinstance(event, dict):
        event = {"_bruto": str(event)[:200]}
    tipo = event.get("msg_type") or ("ack" if "command_id" in event and "event_id" not in event else "telemetry")
    try:
        if tipo == "ack":
            return processar_ack(event)
        return processar_telemetria(event)
    except InfluxErro as e:
        # Nao relanca a excecao: evita novas tentativas automaticas (e comandos repetidos).
        registrar("error", "erro_influxdb", erro=str(e), event_id=event.get("event_id"))
        return {"status": "error", "error": str(e)}
