# Comandos úteis (copie e cole; não é para rodar inteiro)

# --- diagnóstico geral (em qualquer EC2) ---
sudo docker ps -a                         # containers e status (Up / Restarting / Exited)
sudo docker logs --tail 50 nodered        # erros do Node-RED (TLS, certificados, MQTT)
sudo docker logs --tail 50 grafana
sudo docker logs --tail 50 influxdb
sudo docker restart nodered               # reinicia sem perder fluxos (volume nodered_data)

# --- conectividade MQTT a partir da EC2 do Node-RED ---
EP=xxxxxxxxxxxxxx-ats.iot.us-east-1.amazonaws.com
timeout 5 bash -c "</dev/tcp/$EP/8883" && echo 8883 OK
openssl s_client -connect $EP:8883 -CAfile ~/certs/AmazonRootCA1.pem \
  -cert ~/certs/device.pem.crt -key ~/certs/private.pem.key -brief </dev/null
openssl s_client -connect $EP:443 -alpn x-amzn-mqtt-ca -CAfile ~/certs/AmazonRootCA1.pem \
  -cert ~/certs/device.pem.crt -key ~/certs/private.pem.key -brief </dev/null

# --- InfluxDB (na EC2 do Influx) ---
sudo docker exec -it influxdb influx -username admin -password 'SENHA_ADMIN' -database factory
#   SHOW MEASUREMENTS
#   SELECT * FROM telemetry ORDER BY time DESC LIMIT 5
#   SELECT machine_id, kind, level, message FROM events ORDER BY time DESC LIMIT 20
#   SELECT machine_id, action, status, command_id, ack_status, latency_ms FROM commands ORDER BY time DESC LIMIT 20
#   SELECT count(message) FROM events WHERE kind = 'ALARM' AND level = 'CRITICO'
# Criar usuários na mão (volume antigo, script não criou):
#   CREATE DATABASE factory
#   CREATE USER lambda WITH PASSWORD 'SENHA_LAMBDA'
#   GRANT ALL ON factory TO lambda
#   CREATE USER grafana WITH PASSWORD 'SENHA_GRAFANA'
#   GRANT READ ON factory TO grafana
# Apagar dados de teste e começar limpo (CUIDADO):
#   DROP SERIES FROM telemetry; DROP SERIES FROM events; DROP SERIES FROM commands

# --- teste do InfluxDB a partir do seu computador ou de outra EC2 ---
curl -i -u lambda:SENHA_LAMBDA "http://IP_INFLUX:8086/query?db=factory" --data-urlencode "q=SHOW MEASUREMENTS"

# --- exportar CSV para a parte opcional (SageMaker) ---
sudo docker exec influxdb influx -username admin -password 'SENHA_ADMIN' -database factory -format csv \
  -execute "SELECT * FROM telemetry" > telemetria.csv

# --- backup rápido dos volumes ---
sudo docker run --rm -v nodered_data:/d -v "$PWD":/b alpine tar czf /b/nodered_backup.tgz -C /d .
