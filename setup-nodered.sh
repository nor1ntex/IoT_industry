#!/bin/bash
# =====================================================================
# EC2 do Node-RED  ->  acesso web em http://IP_PUBLICO/  (porta 80 -> 1880)
# Uso:  1) edite AWS_IOT_ENDPOINT abaixo   2) sudo bash setup-nodered.sh
# Antes: coloque os 3 arquivos do certificado em ~/certs (nomes originais servem).
# Pode rodar de novo quantas vezes quiser: os fluxos ficam no volume nodered_data.
# =====================================================================
set -euo pipefail

AWS_IOT_ENDPOINT="${AWS_IOT_ENDPOINT:-COLE_AQUI_xxxxxxxxxxxxxx-ats.iot.us-east-1.amazonaws.com}"
# Só para a contingência (buscar comandos PENDING). Use o IP PRIVADO da EC2 do InfluxDB.
INFLUX_URL="${INFLUX_URL:-}"            # ex.: http://172.31.10.20:8086
INFLUX_USER="${INFLUX_USER:-lambda}"
INFLUX_PASSWORD="${INFLUX_PASSWORD:-}"

USUARIO="${SUDO_USER:-ec2-user}"
CASA="$(getent passwd "$USUARIO" | cut -d: -f6)"
CERT_DIR="$CASA/certs"

echo "== 1/4 Docker"
if ! command -v docker >/dev/null 2>&1; then
  if command -v dnf >/dev/null 2>&1; then dnf install -y docker
  elif command -v yum >/dev/null 2>&1; then yum install -y docker
  else apt-get update -y && apt-get install -y docker.io; fi
fi
systemctl enable --now docker
usermod -aG docker "$USUARIO" || true

echo "== 2/4 Certificados em $CERT_DIR"
mkdir -p "$CERT_DIR"
cd "$CERT_DIR"
# aceita os nomes originais baixados do console (xxxx-certificate.pem.crt / xxxx-private.pem.key)
if [ ! -f device.pem.crt ]; then
  f=$(ls ./*certificate.pem.crt 2>/dev/null | head -1 || true)
  if [ -n "$f" ]; then cp "$f" device.pem.crt; fi
fi
if [ ! -f private.pem.key ]; then
  f=$(ls ./*-private.pem.key 2>/dev/null | head -1 || true)
  if [ -n "$f" ]; then cp "$f" private.pem.key; fi
fi
if [ ! -f AmazonRootCA1.pem ]; then
  curl -fsS -o AmazonRootCA1.pem https://www.amazontrust.com/repository/AmazonRootCA1.pem || true
fi
FALTA=0
for f in device.pem.crt private.pem.key AmazonRootCA1.pem; do
  if [ ! -s "$f" ]; then echo "   FALTA: $CERT_DIR/$f"; FALTA=1; fi
done
chown -R 1000:1000 "$CERT_DIR"; chmod 700 "$CERT_DIR"; chmod 600 "$CERT_DIR"/* 2>/dev/null || true
[ "$FALTA" = 0 ] && echo "   certificados OK" || echo "   >> copie os arquivos que faltam e rode o script de novo"

echo "== 3/4 Container do Node-RED"
docker rm -f nodered >/dev/null 2>&1 || true
docker run -d --name nodered --restart unless-stopped \
  -p 80:1880 \
  -v nodered_data:/data \
  -v "$CERT_DIR":/certs:ro \
  -e TZ=America/Sao_Paulo \
  -e AWS_IOT_ENDPOINT="$AWS_IOT_ENDPOINT" \
  -e INFLUX_URL="$INFLUX_URL" -e INFLUX_DB=factory \
  -e INFLUX_USER="$INFLUX_USER" -e INFLUX_PASSWORD="$INFLUX_PASSWORD" \
  nodered/node-red:latest

echo "== 4/4 Teste de saída MQTT (8883 e 443)"
for porta in 8883 443; do
  if timeout 5 bash -c "</dev/tcp/$AWS_IOT_ENDPOINT/$porta" 2>/dev/null; then echo "   porta $porta: OK"; else echo "   porta $porta: BLOQUEADA ou endpoint errado"; fi
done
IP=$(curl -fsS -m 3 http://checkip.amazonaws.com 2>/dev/null || echo "IP_PUBLICO")
echo
echo "Pronto. Abra http://$IP/  (aguarde ~20 s). Logs: sudo docker logs -f nodered"
