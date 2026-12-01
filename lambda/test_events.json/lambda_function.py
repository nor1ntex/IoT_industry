"""Lambda do projeto IoT e Controle Industrial (fabrica simulada).

Recebe, via IoT Rule, a telemetria de M1/M2/M3 (factory/+/telemetry) e os
acks de comando (factory/+/ack). Valida, classifica, aplica as regras de
controle, publica comandos no IoT Core e grava tudo no InfluxDB 1.x.

Variaveis de ambiente (Configuration -> Environment variables):
  INFLUX_HOST     IP publico da EC2 do InfluxDB            (obrigatoria)
  INFLUX_PORT     porta HTTP do InfluxDB (padrao 80)
  INFLUX_DB       banco (padrao fabrica)
  IOT_ENDPOINT    endpoint IoT Core (xxxx-ats.iot.<regiao>.amazonaws.com)
  COMMAND_TOPIC   padrao factory/{machine}/command
  PERSIST_SAMPLES amostras criticas consecutivas p/ a regra R3 (padrao 3)
  STRICT_ORIGIN   true = exige topic_machine (da IoT Rule) igual ao machine_id

Limites e faixas sao hipoteses DIDATICAS, nao especificacoes industriais.
"""
import json
import logging
import math
import os
import re
import time
import urllib.parse
import urllib.request
from datetime import datetime, timezone

logger = logging.getLogger()
logger.setLevel(logging.INFO)

INFLUX_HOST = os.environ.get("INFLUX_HOST", "")
INFLUX_PORT = int(os.environ.get("INFLUX_PORT", "80"))
INFLUX_DB = os.environ.get("INFLUX_DB", "fabrica")
IOT_ENDPOINT = os.environ.get("IOT_ENDPOINT", "")
COMMAND_TOPIC = os.environ.get("COMMAND_TOPIC", "factory/{machine}/command")
PERSIST_SAMPLES = int(os.environ.get("PERSIST_SAMPLES", "3"))
STRICT_ORIGIN = os.environ.get("STRICT_ORIGIN", "false").lower() == "true"

LEVELS = ("NORMAL", "ATENCAO", "CRITICO")
STATES = ("DESLIGADA", "OPERANDO", "ALERTA", "FALHA")
ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")

# Faixas fisicamente plausiveis: fora delas o evento e rejeitado (sensor/dado invalido).
SPEC = {
    "M1": {"speed_m_min": (0, 60), "motor_temp_c": (-20, 200), "current_a": (0, 100)},
    "M2": {"temperature_c": (-20, 300), "vibration_mm_s": (0, 100), "power_kw": (0, 200)},
    "M3": {"fluid_temp_c": (-20, 200), "pressure_bar": (0, 30), "flow_l_min": (0, 1000)},
}
OPTIONAL = {"M2": {"throughput_pcs_min": (0, 10000)}}

# (variavel, direcao, atencao_liga, atencao_desliga, critico_liga, critico_desliga)
# Histerese: sobe de nivel nos limites "liga" e so desce nos limites "desliga".
LIMITS = {
    "M1": [("motor_temp_c", "high", 60, 57, 75, 70),
           ("current_a", "high", 10, 9, 13, 12)],
    "M2": [("temperature_c", "high", 75, 72, 90, 85),
           ("vibration_mm_s", "high", 6, 5, 8, 7)],
    "M3": [("flow_l_min", "low", 25, 28, 10, 13),
           ("fluid_temp_c", "high", 30, 28, 40, 37),
           ("pressure_bar", "low", 1.5, 1.8, 0.9, 1.1)],
}
LIMIT_RULE = {"M1": "R1_LIMITES_M1", "M2": "R2_LIMITES_M2", "M3": "LIMITES_M3"}


# ----------------------------------------------------------------- validacao
def _is_num(v):
    return isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v)


def _parse_ts(ts):
    if not isinstance(ts, str):
        raise ValueError("timestamp nao e texto")
    dt = datetime.fromisoformat(ts.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return int(dt.timestamp() * 1000) * 1_000_000  # ns, resolucao de ms


def validate_telemetry(event):
    """Retorna (erro, registro). erro=None quando o evento e valido."""
    if not isinstance(event, dict):
        return "payload nao e um objeto", None
    for key in ("event_id", "machine_id", "timestamp", "state"):
        if key not in event:
            return "campo ausente: " + key, None
    machine = event["machine_id"]
    if machine not in SPEC:
        return "machine_id desconhecido", None
    event_id = event["event_id"]
    if not isinstance(event_id, str) or not ID_RE.match(event_id) \
            or not event_id.lower().startswith(machine.lower() + "-"):
        return "event_id invalido", None
    origin = event.get("topic_machine")
    if origin is None:
        if STRICT_ORIGIN:
            return "origem (topic_machine) ausente", None
    elif str(origin).upper() != machine:
        return "origem do topico (%s) difere do machine_id (%s)" % (origin, machine), None
    if event["state"] not in STATES:
        return "state invalido", None
    try:
        ts_ns = _parse_ts(event["timestamp"])
    except ValueError:
        return "timestamp invalido", None
    readings = {}
    for name, (lo, hi) in SPEC[machine].items():
        if name not in event:
            return "campo ausente: " + name, None
        value = event[name]
        if not _is_num(value):
            return "%s nao e numerico" % name, None
        if not lo <= value <= hi:
            return "%s fora da faixa fisica [%s, %s]" % (name, lo, hi), None
        readings[name] = float(value)
    for name, (lo, hi) in OPTIONAL.get(machine, {}).items():
        if name in event:
            value = event[name]
            if not _is_num(value) or not lo <= value <= hi:
                return "%s invalido" % name, None
            readings[name] = float(value)
    return None, {"machine": machine, "event_id": event_id, "state": event["state"],
                  "ts_ns": ts_ns, "readings": readings}


# ------------------------------------------------------------ classificacao
def _lvl(value, direction, warn, crit):
    if direction == "high":
        return 2 if value >= crit else 1 if value >= warn else 0
    return 2 if value < crit else 1 if value < warn else 0


def classify(machine, readings, prev_level):
    """Nivel 0/1/2 com histerese. Retorna (nivel, variavel_responsavel)."""
    on = off = 0
    drv_on = drv_off = None
    for field, direction, w_on, w_off, c_on, c_off in LIMITS[machine]:
        value = readings[field]
        lvl_on = _lvl(value, direction, w_on, c_on)
        lvl_off = _lvl(value, direction, w_off, c_off)
        if lvl_on > on:
            on, drv_on = lvl_on, field
        if lvl_off > off:
            off, drv_off = lvl_off, field
    if on >= prev_level:
        return on, drv_on
    level = max(on, min(prev_level, off))
    return level, (drv_on if level == on else drv_off)


# ------------------------------------------------------------------ InfluxDB
def _influx_url(path, params):
    return "http://%s:%d%s?%s" % (INFLUX_HOST, INFLUX_PORT, path, urllib.parse.urlencode(params))


def _influx_query(query):
    with urllib.request.urlopen(_influx_url("/query", {"db": INFLUX_DB, "q": query}), timeout=5) as r:
        data = json.loads(r.read())
    return (data.get("results") or [{}])[0].get("series") or []


def get_state(machine):
    """Ultimo estado de controle gravado para a maquina (ou None)."""
    series = _influx_query('SELECT last("json") FROM "ctrl_state" WHERE "machine"=\'%s\'' % machine)
    if not series:
        return None
    try:
        return json.loads(series[0]["values"][0][1])
    except (KeyError, IndexError, ValueError):
        return None


def has_event(machine, event_id, ts_ns):
    """True se a telemetria com este event_id ja foi gravada (duplicada)."""
    ms = ts_ns // 1_000_000
    query = ('SELECT "event_id" FROM "telemetry" WHERE "machine"=\'%s\' AND time >= %dms '
             'AND time <= %dms AND "event_id"=\'%s\'' % (machine, ms - 60000, ms + 60000, event_id))
    return bool(_influx_query(query))


def _tag(v):
    return str(v).replace("\\", "\\\\").replace(",", "\\,").replace("=", "\\=").replace(" ", "\\ ")


def _field(v):
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, int):
        return "%di" % v
    if isinstance(v, float):
        return repr(v)
    return '"' + str(v).replace("\\", "\\\\").replace('"', '\\"') + '"'


def to_line(point):
    tags = "".join("," + k + "=" + _tag(v) for k, v in point["tags"].items())
    fields = ",".join(k + "=" + _field(v) for k, v in point["fields"].items())
    return "%s%s %s %d" % (point["measurement"], tags, fields, point["ts"])


def write_points(points):
    if not points:
        return
    body = "\n".join(to_line(p) for p in points).encode("utf-8")
    req = urllib.request.Request(_influx_url("/write", {"db": INFLUX_DB, "precision": "ns"}),
                                 data=body, method="POST")
    with urllib.request.urlopen(req, timeout=5) as r:
        if r.status != 204:
            raise RuntimeError("InfluxDB respondeu %s" % r.status)


def pt(measurement, tags, fields, ts):
    return {"measurement": measurement, "tags": tags, "fields": fields, "ts": ts}


# ------------------------------------------------------------------ comandos
_iot = None


def publish_command(cmd):
    global _iot
    if _iot is None:
        import boto3
        kwargs = {"endpoint_url": "https://" + IOT_ENDPOINT} if IOT_ENDPOINT else {}
        _iot = boto3.client("iot-data", **kwargs)
    topic = COMMAND_TOPIC.format(machine=cmd["machine_id"].lower())
    _iot.publish(topic=topic, qos=1, payload=json.dumps(cmd).encode("utf-8"))


def make_command(target, action, reason, event_id):
    # command_id deterministico: reprocessar o mesmo evento gera o MESMO id,
    # e o Node-RED ignora ids ja executados (sem atuacao duplicada).
    return {"command_id": "cmd-%s-%s-%s" % (event_id, target, action), "machine_id": target,
            "action": action, "reason": reason,
            "timestamp": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"}


def _other_latched():
    for machine, key in (("M1", "R1"), ("M2", "R3")):
        st = get_state(machine) or {}
        if st.get("latch", {}).get(key):
            return True
    return False


# --------------------------------------------------------------- telemetria
def process_telemetry(event):
    error, rec = validate_telemetry(event)
    if error:
        logger.warning("EVENTO REJEITADO: %s | %s", error, json.dumps(event, default=str)[:300])
        write_points([pt("rejected", {"reason": error[:60]}, {"detail": json.dumps(event, default=str)[:300]},
                         time.time_ns())])
        return {"status": "rejected", "reason": error}

    machine, event_id, state, ts = rec["machine"], rec["event_id"], rec["state"], rec["ts_ns"]
    readings = rec["readings"]

    if has_event(machine, event_id, ts):
        logger.info("Evento duplicado ignorado: %s", event_id)
        return {"status": "duplicate", "event_id": event_id}

    prev = get_state(machine) or {}
    prev_level = int(prev.get("level", 0))
    latch = dict(prev.get("latch", {}))
    prev_latch = dict(latch)
    level, driver = classify(machine, readings, prev_level)
    streak = prev.get("streak", 0) + 1 if level == 2 else 0
    value = readings.get(driver, 0.0) if driver else 0.0

    points, cmds, triggered = [], [], []

    def alarm(rule, severity, ev, msg):
        points.append(pt("alarms", {"machine": machine, "rule": rule, "severity": severity, "event": ev},
                         {"event_id": event_id, "message": msg, "value": float(value)}, ts))

    if level != prev_level:
        ev = "RAISED" if level > prev_level else "CLEARED"
        alarm(LIMIT_RULE[machine], LEVELS[level], ev,
              "%s: %s -> %s (%s=%.1f)" % (machine, LEVELS[prev_level], LEVELS[level], driver, value))

    # ---- regras de controle -------------------------------------------------
    if machine == "M1":  # R1 - limite critico da esteira: parar M1
        if level == 2 and not latch.get("R1"):
            cmds.append(("R1_LIMITES_M1", make_command("M1", "STOP", "M1_CRITICAL_LIMIT", event_id)))
            latch["R1"] = True
            triggered.append("R1")
        elif latch.get("R1") and level == 0 and state == "OPERANDO":
            latch["R1"] = False
            alarm("R1_LIMITES_M1", "NORMAL", "REARMED", "M1 rearmada e normal")

    if machine == "M2":  # R3 - critico persistente: parar M2 e M1
        if streak >= PERSIST_SAMPLES and not latch.get("R3"):
            why = "M2_CRITICAL_PERSISTENT"
            cmds.append(("R3_CRITICO_PERSISTENTE_M2", make_command("M2", "STOP", why, event_id)))
            cmds.append(("R3_CRITICO_PERSISTENTE_M2", make_command("M1", "STOP", why, event_id)))
            latch["R3"] = True
            triggered.append("R3")
        elif latch.get("R3") and level == 0 and state == "OPERANDO":
            latch["R3"] = False
            alarm("R3_CRITICO_PERSISTENTE_M2", "NORMAL", "REARMED", "M2 rearmada e normal")

    if machine == "M3":  # R4 - dependencia M3 -> M2: resfriamento ruim reduz a carga (M1)
        cause = level >= 1 or state == "DESLIGADA"
        if cause and not latch.get("R4"):
            cmds.append(("R4_DEPENDENCIA_M3_M2", make_command("M1", "REDUCE_SPEED", "COOLING_DEGRADED", event_id)))
            latch["R4"] = True
            triggered.append("R4")
        elif latch.get("R4") and not cause and state == "OPERANDO":
            if not _other_latched():
                cmds.append(("R4_DEPENDENCIA_M3_M2",
                             make_command("M1", "RESTORE_SPEED", "COOLING_RECOVERED", event_id)))
            latch["R4"] = False
            triggered.append("R4")

    # ---- publica comandos (antes de gravar: gravar e o "commit") ---------------
    failed = False
    sent = []
    for rule, cmd in cmds:
        status, err = "SENT", ""
        try:
            publish_command(cmd)
            logger.info("COMANDO %s", json.dumps(cmd))
        except Exception as exc:  # permissao iot:Publish, endpoint, rede...
            status, err, failed = "FAILED", str(exc)[:200], True
            logger.error("FALHA ao publicar %s: %s", cmd["command_id"], exc)
        points.append(pt("commands", {"machine": cmd["machine_id"], "action": cmd["action"], "rule": rule,
                                      "status": status},
                         {"command_id": cmd["command_id"], "reason": cmd["reason"], "event_id": event_id,
                          "error": err}, ts))
        sent.append({"rule": rule, "status": status, **cmd})
    if failed:  # nao trava a regra: tenta de novo na proxima amostra
        for key in triggered:
            latch[key] = prev_latch.get(key, False)

    available = 1 if state in ("OPERANDO", "ALERTA") else 0
    fields = {"event_id": event_id, "state": state, "state_code": STATES.index(state),
              "available": available, "level": level}
    fields.update(readings)
    new_state = {"level": level, "streak": streak, "latch": latch}
    points.append(pt("ctrl_state", {"machine": machine}, {"json": json.dumps(new_state)}, time.time_ns()))
    points.append(pt("telemetry", {"machine": machine}, fields, ts))
    write_points(points)
    return {"status": "ok", "machine": machine, "level": LEVELS[level], "commands": sent}


# --------------------------------------------------------------------- acks
def process_ack(event):
    machine = str(event.get("machine_id", "")).upper()
    cid = event.get("command_id")
    if machine not in SPEC or not isinstance(cid, str) or not ID_RE.match(cid) \
            or not isinstance(event.get("action"), str) or not isinstance(event.get("result"), str):
        logger.warning("ACK REJEITADO: %s", json.dumps(event, default=str)[:300])
        write_points([pt("rejected", {"reason": "ack invalido"}, {"detail": json.dumps(event, default=str)[:300]},
                         time.time_ns())])
        return {"status": "rejected", "reason": "ack invalido"}
    write_points([pt("acks", {"machine": machine, "action": event["action"][:30], "result": event["result"][:30]},
                     {"command_id": cid, "duplicate": bool(event.get("duplicate", False))}, time.time_ns())])
    return {"status": "ack_ok"}


def lambda_handler(event, context):
    if isinstance(event, dict) and "command_id" in event and "result" in event:
        return process_ack(event)
    return process_telemetry(event)
