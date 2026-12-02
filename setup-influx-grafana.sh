#!/bin/bash
# =====================================================================
# EC2 do InfluxDB 1.8 + Grafana
#   Grafana  -> http://IP_PUBLICO/        (porta 80 -> 3000)
#   InfluxDB -> porta 8086 (só para a Lambda e o Node-RED; COM senha)
# Uso:  1) troque as 4 senhas abaixo   2) sudo bash setup-influx-grafana.sh
# Os dados ficam nos volumes influx_data e grafana_data (sobrevivem a reinícios).
# =====================================================================
set -euo pipefail

INFLUX_ADMIN_PASSWORD="${INFLUX_ADMIN_PASSWORD:-TroqueAdmin_2026}"
INFLUX_LAMBDA_PASSWORD="${INFLUX_LAMBDA_PASSWORD:-TroqueLambda_2026}"   # vai na Lambda (INFLUX_PASSWORD)
INFLUX_GRAFANA_PASSWORD="${INFLUX_GRAFANA_PASSWORD:-TroqueGrafana_2026}" # usuário só de leitura
GRAFANA_ADMIN_PASSWORD="${GRAFANA_ADMIN_PASSWORD:-TroqueGrafanaAdmin_2026}"
GRAFANA_IMAGE="${GRAFANA_IMAGE:-grafana/grafana:latest}"

echo "== 1/4 Docker"
if ! command -v docker >/dev/null 2>&1; then
  if command -v dnf >/dev/null 2>&1; then dnf install -y docker
  elif command -v yum >/dev/null 2>&1; then yum install -y docker
  else apt-get update -y && apt-get install -y docker.io; fi
fi
systemctl enable --now docker
usermod -aG docker "${SUDO_USER:-ec2-user}" || true
docker network create iotnet >/dev/null 2>&1 || true

echo "== 2/4 InfluxDB 1.8 (banco factory, autenticação ligada)"
docker rm -f influxdb >/dev/null 2>&1 || true
docker run -d --name influxdb --restart unless-stopped --network iotnet \
  -p 8086:8086 \
  -v influx_data:/var/lib/influxdb \
  -e INFLUXDB_DB=factory \
  -e INFLUXDB_HTTP_AUTH_ENABLED=true \
  -e INFLUXDB_ADMIN_USER=admin -e INFLUXDB_ADMIN_PASSWORD="$INFLUX_ADMIN_PASSWORD" \
  -e INFLUXDB_USER=lambda -e INFLUXDB_USER_PASSWORD="$INFLUX_LAMBDA_PASSWORD" \
  -e INFLUXDB_READ_USER=grafana -e INFLUXDB_READ_USER_PASSWORD="$INFLUX_GRAFANA_PASSWORD" \
  influxdb:1.8

echo "== 3/4 Grafana com datasource já configurado"
mkdir -p /opt/grafana/provisioning/datasources
cat > /opt/grafana/provisioning/datasources/influx-factory.yaml <<YAML
apiVersion: 1
datasources:
  - name: InfluxDB-Factory
    uid: influx-factory
    type: influxdb
    access: proxy
    url: http://influxdb:8086
    user: grafana
    isDefault: true
    jsonData:
      dbName: factory
      httpMode: GET
    secureJsonData:
      password: "$INFLUX_GRAFANA_PASSWORD"
YAML
chmod 644 /opt/grafana/provisioning/datasources/influx-factory.yaml
docker rm -f grafana >/dev/null 2>&1 || true
docker run -d --name grafana --restart unless-stopped --network iotnet \
  -p 80:3000 \
  -v grafana_data:/var/lib/grafana \
  -v /opt/grafana/provisioning/datasources:/etc/grafana/provisioning/datasources:ro \
  -e GF_SECURITY_ADMIN_PASSWORD="$GRAFANA_ADMIN_PASSWORD" \
  -e TZ=America/Sao_Paulo \
  "$GRAFANA_IMAGE"

echo "== 4/4 Verificação"
sleep 10
docker exec influxdb influx -username admin -password "$INFLUX_ADMIN_PASSWORD" -execute 'SHOW DATABASES; SHOW USERS' \
  || echo "   >> InfluxDB ainda subindo ou volume antigo sem os usuários (veja o guia, Parte 4)"
IP=$(curl -fsS -m 3 http://checkip.amazonaws.com 2>/dev/null || echo "IP_PUBLICO")
PRIV=$(hostname -I 2>/dev/null | awk '{print $1}')
echo
echo "Grafana:  http://$IP/   (admin / senha GRAFANA_ADMIN_PASSWORD)"
echo "Lambda -> INFLUX_URL=http://$IP:8086   INFLUX_USER=lambda"
echo "Node-RED (contingência) -> INFLUX_URL=http://$PRIV:8086"
