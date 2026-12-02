import base64
import http.client
import json
import math
import os
import re
import time
import urllib.parse
from datetime import datetime, timezone

import boto3

INFLUX_HOST = os.environ["INFLUX_HOST"]
INFLUX_PORT = int(os.environ.get("INFLUX_PORT", "80"))
INFLUX_DB = os.environ["INFLUX_DB"]
INFLUX_USER = os.environ["INFLUX_USER"]
INFLUX_PASS = os.environ["INFLUX_PASS"]
IOT_ENDPOINT = os.environ.get("IOT_ENDPOINT", "")
PERSIST_N = int(os.environ.get("PERSIST_N", "3"))
GRACE_N = int(os.environ.get("GRACE_N", "5"))
AUTO_COMMANDS = os.environ.get("AUTO_COMMANDS", "true").lower() == "true"

# ---------- Contrato de dados ----------
FIELDS = {
    "M1": ["speed_m_min", "motor_temp_c", "current_a"],
    "M2": ["temperature_c", "vibration_mm_s", "power_kw"],
    "M3": ["fluid_temp_c", "pressure_bar", "flow_l_min"],
}
RANGES = {  # faixa fisica plausivel (hipotese didatica)
    "speed_m_min": (0, 100), "motor_temp_c": (-20, 200), "current_a": (0, 50),
    "temperature_c": (-20, 300), "vibration_mm_s": (0, 50), "power_kw": (0, 50),
    "fluid_temp_c": (-20, 200), "pressure_bar": (0, 20), "flow_l_min": (0, 500),
}
STATES = ["DESLIGADA", "OPERANDO", "ALERTA", "FALHA"]
RODANDO = ("OPERANDO", "ALERTA")
ACOES = ["STOP", "REDUCE_SPEED", "RESET"]
NOMES = {0: "NORMAL", 1: "ATENCAO", 2: "CRITICO"}

# (atencao_liga, atencao_desliga, critico_liga, critico_desliga, valor_baixo_e_ruim)
LIMITES = {
    "M1": {"motor_temp_c": (70, 65, 85, 80, False), "current_a": (9, 8, 12, 11, False)},
    "M2": {"temperature_c": (75, 70, 90, 85, False), "vibration_mm_s": (5, 4.5, 7, 6.5, False)},
    "M3": {"flow_l_min": (90, 100, 60, 90, True), "fluid_temp_c": (30, 27, 40, 36, False)},
}
REGRA = {("M2", "temperature_c"): "R1", ("M2", "vibration_mm_s"): "R2"}

_iot = None


def iot():
    global _iot
    if _iot is None:
        url = ("https://" + IOT_ENDPOINT) if IOT_ENDPOINT else None
        _iot = boto3.client("iot-data", region_name="us-east-1", endpoint_url=url)
    return _iot


# ---------- InfluxDB ----------
def _auth():
    t = base64.b64encode(f"{INFLUX_USER}:{INFLUX_PASS}".encode()).decode()
    return {"Authorization": "Basic " + t}


def influx_write(linhas):
    conn = http.client.HTTPConnection(INFLUX_HOST, INFLUX_PORT, timeout=5)
    try:
        conn.request("POST", f"/write?db={INFLUX_DB}", "\n".join(linhas).encode("utf-8"), _auth())
        r = conn.getresponse()
        txt = r.read().decode()
    finally:
        conn.close()
    if r.status != 204:
        raise RuntimeError(f"influx write {r.status}: {txt}")


def influx_query(q):
    conn = http.client.HTTPConnection(INFLUX_HOST, INFLUX_PORT, timeout=5)
    try:
        conn.request("GET", f"/query?db={INFLUX_DB}&q=" + urllib.parse.quote(q), headers=_auth())
        r = conn.getresponse()
        txt = r.read().decode()
    finally:
        conn.close()
    if r.status != 200:
        raise RuntimeError(f"influx query {r.status}: {txt}")
    linhas = []
    for res in json.loads(txt).get("results", []):
        if "error" in res:
            raise RuntimeError(res["error"])
        for s in res.get("series", []):
            for v in s["values"]:
                linhas.append(dict(zip(s["columns"], v)))
    return linhas


def fstr(s):
    return '"' + str(s).replace("\\", "\\\\").replace('"', '\\"') + '"'


def gi(row, chave):
    v = row.get(chave) if row else None
    return int(v) if v is not None else 0


# ---------- Utilidades ----------
def rejeita(msg, ev):
    print(f"[REJEITADO] {msg} | evento={json.dumps(ev, default=str)[:500]}")
    return {"statusCode": 400, "body": msg}


def valida(ev):
    if not isinstance(ev, dict):
        return "evento nao e um objeto"
    m = ev.get("machine_id")
    if not isinstance(m, str) or m not in FIELDS:
        return "machine_id invalido"
    t = ev.get("topic_machine")
    if not isinstance(t, str) or t.upper() != m:
        return "origem invalida: topico diferente de machine_id"
    if ev.get("state") not in STATES:
        return "state invalido"
    eid = ev.get("event_id")
    if not isinstance(eid, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", eid):
        return "event_id invalido"
    ts = ev.get("timestamp")
    if not isinstance(ts, str) or not re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z", ts):
        return "timestamp invalido"
    for c in FIELDS[m]:
        v = ev.get(c)
        if isinstance(v, bool) or not isinstance(v, (int, float)):
            return f"campo {c} ausente ou nao numerico"
        if not math.isfinite(v):
            return f"campo {c} nao finito"
        lo, hi = RANGES[c]
        if v < lo or v > hi:
            return f"campo {c} fora da faixa ({lo} a {hi})"
    return None


def nivel(v, prev, lim):
    """Classifica 0/1/2 com histerese (prev = nivel anterior desta variavel)."""
    a_on, a_off, c_on, c_off, baixo = lim
    if baixo:
        v, a_on, a_off, c_on, c_off = -v, -a_on, -a_off, -c_on, -c_off
    if v >= c_on or (prev >= 2 and v >= c_off):
        return 2
    if v >= a_on or (prev >= 1 and v >= a_off):
        return 1
    return 0


def persiste(hist, chave, n):
    """True so na N-esima amostra critica seguida (atual + N-1 anteriores)."""
    h = hist[:n]
    if len(h) < n - 1:
        return False
    if not all(gi(r, chave) == 2 for r in h[:n - 1]):
        return False
    return len(h) < n or gi(h[n - 1], chave) != 2


def evento(m, sev, regra, metrica, valor, lvl, msg):
    return (f"events,machine={m},severity={sev} rule={fstr(regra)},metric={fstr(metrica)},"
            f"value={float(valor)},level={lvl}i,message={fstr(msg)}")


def causa_m2(pior):
    try:
        r = influx_query("SELECT lv_flow_l_min FROM telemetry WHERE machine='M3' ORDER BY time DESC LIMIT 1")
        if r and gi(r[0], "lv_flow_l_min") == 2:
            return f"M3_PERDA_VAZAO -> M2_{pior}"
    except Exception as e:
        print(f"[AVISO] nao consegui consultar a causa: {e}")
    return f"M2_{pior}"


def publica_comando(alvo, acao, regra, motivo, causa):
    cid = f"cmd-{int(time.time())}-{alvo.lower()}-{acao.lower()}"
    agora = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    payload = {"command_id": cid, "machine_id": alvo, "action": acao, "reason": motivo,
               "caused_by": causa, "rule": regra, "timestamp": agora}
    status, erro = "PUBLICADO", ""
    try:
        iot().publish(topic=f"factory/{alvo.lower()}/command", qos=1,
                      payload=json.dumps(payload).encode("utf-8"))
        print(f"[COMANDO] {json.dumps(payload)}")
    except Exception as e:
        status, erro = "FALHA_PUBLICACAO", str(e)[:200]
        print(f"[ERRO PUBLICACAO] {json.dumps(payload)} erro={e}")
    cmd = (f"commands,machine={alvo},action={acao},kind=COMANDO command_id={fstr(cid)},"
           f"rule={fstr(regra)},reason={fstr(motivo)},caused_by={fstr(causa)},"
           f"status={fstr(status)},detail={fstr(erro)}")
    ev = evento(alvo, "ACAO", regra, acao, 0.0, 0,
                f"{acao} em {alvo} ({motivo}); causa: {causa}; {status}")
    return [cmd, ev]


# ---------- Telemetria ----------
def trata_telemetria(ev):
    erro = valida(ev)
    if erro:
        return rejeita(erro, ev)
    m, state, eid = ev["machine_id"], ev["state"], ev["event_id"]

    dup = influx_query(f"SELECT event_id FROM telemetry WHERE machine='{m}' "
                       f"AND time > now() - 1h AND event_id='{eid}' LIMIT 1")
    if dup:
        print(f"[DUPLICADO] {m} {eid} ignorado")
        return {"statusCode": 200, "body": "duplicado ignorado"}

    hist = influx_query(f"SELECT * FROM telemetry WHERE machine='{m}' "
                        f"ORDER BY time DESC LIMIT {max(PERSIST_N, GRACE_N)}")
    prev = hist[0] if hist else {}
    rodando = state in RODANDO
    partida = any(h.get("state") == "DESLIGADA" for h in hist[:GRACE_N])
    classifica = rodando and not partida

    lvls = {c: 0 for c in LIMITES.get(m, {})}
    nivel_maq, pior = 0, None
    if classifica:
        for campo, lim in LIMITES.get(m, {}).items():
            lv = nivel(float(ev[campo]), gi(prev, "lv_" + campo), lim)
            lvls[campo] = lv
            if lv > nivel_maq:
                nivel_maq, pior = lv, campo
    classe = NOMES[nivel_maq] if classifica else ("PARTIDA" if rodando else "FORA_DE_OPERACAO")

    campos = [f"{c}={float(ev[c])}" for c in FIELDS[m]]
    campos += [f"lv_{c}={v}i" for c, v in lvls.items()]
    campos += [f"lvl={nivel_maq}i", f"classificacao={fstr(classe)}", f"state={fstr(state)}",
               f"event_id={fstr(eid)}", f"ts_origem={fstr(ev['timestamp'])}"]
    linhas = [f"telemetry,machine={m} " + ",".join(campos)]

    # Eventos (alarmes e recuperacoes) so quando o nivel da maquina muda
    if classifica and hist:
        pl = gi(prev, "lvl")
        if nivel_maq != pl:
            metrica = pior or "geral"
            regra = REGRA.get((m, pior), "LIM") if pior else "-"
            sev = NOMES[nivel_maq] if nivel_maq > pl else "RECUPERACAO"
            valor = float(ev[pior]) if pior else 0.0
            msg = f"{m} {metrica}: {NOMES[pl]} -> {NOMES[nivel_maq]}"
            linhas.append(evento(m, sev, regra, metrica, valor, nivel_maq, msg))
            print(f"[EVENTO] {sev} {msg}")

    # Decisoes (R3 e R4)
    comandos = []
    if AUTO_COMMANDS and classifica:
        if m == "M2" and nivel_maq == 2 and persiste(hist, "lvl", PERSIST_N):
            comandos.append(("M2", "STOP", "R3", "CRITICAL_PERSISTENT_" + pior.upper(), causa_m2(pior)))
        if m == "M3":
            lvf = lvls.get("flow_l_min", 0)
            if lvf == 2 and persiste(hist, "lv_flow_l_min", PERSIST_N):
                comandos.append(("M1", "REDUCE_SPEED", "R4", "M3_LOW_FLOW", "M3_PERDA_VAZAO"))
            if gi(prev, "lv_flow_l_min") >= 1 and lvf == 0:
                comandos.append(("M1", "RESET", "R4_RECUP", "M3_FLOW_RECOVERED", "M3_VAZAO_NORMALIZADA"))

    influx_write(linhas)          # grava ANTES de publicar (evita comando repetido se a gravacao falhar)

    cmd_linhas = []
    for c in comandos:
        cmd_linhas += publica_comando(*c)
    if cmd_linhas:
        try:
            influx_write(cmd_linhas)
        except Exception as e:
            print(f"[ERRO] comando publicado mas nao registrado: {e}")

    print(f"[OK] {m} {eid} {classe}")
    return {"statusCode": 200, "body": "gravado " + classe}


# ---------- Confirmacao de comando (ack) ----------
def trata_ack(ev):
    m = ev.get("machine_id")
    if not isinstance(m, str) or m not in FIELDS:
        return rejeita("ack: machine_id invalido", ev)
    t = ev.get("topic_machine")
    if not isinstance(t, str) or t.upper() != m:
        return rejeita("ack: origem invalida", ev)
    cid = ev.get("command_id")
    if not isinstance(cid, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", cid):
        return rejeita("ack: command_id invalido", ev)
    status = ev.get("status")
    if status not in ("EXECUTADO", "REJEITADO", "DUPLICADO"):
        return rejeita("ack: status invalido", ev)
    acao = ev.get("action") if ev.get("action") in ACOES else "OUTRA"
    linha = (f"commands,machine={m},action={acao},kind=ACK command_id={fstr(cid)},"
             f"status={fstr(status)},detail={fstr(str(ev.get('detail', ''))[:200])},"
             f"state_result={fstr(str(ev.get('state', ''))[:20])}")
    influx_write([linha])
    print(f"[ACK] {m} {cid} {status}")
    return {"statusCode": 200, "body": "ack gravado"}


def lambda_handler(event, context):
    try:
        if not isinstance(event, dict):
            return rejeita("evento nao e um objeto", event)
        if "command_id" in event:
            return trata_ack(event)
        return trata_telemetria(event)
    except Exception as e:
        print(f"[ERRO] {type(e).__name__}: {e}")
        return {"statusCode": 500, "body": str(e)}
