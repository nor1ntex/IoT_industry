-- IoT Rule: factory_to_lambda   (versão do SQL: 2016-03-23)
-- Encaminha TELEMETRIA e ACK para a Lambda. Comandos (factory/+/command) NÃO entram
-- (a Lambda não processa as próprias mensagens).
SELECT *, topic() AS mqtt_topic, topic(3) AS msg_type, clientid() AS client_id, timestamp() AS iot_received_ms
FROM 'factory/+/+'
WHERE topic(3) = 'telemetry' OR topic(3) = 'ack'
