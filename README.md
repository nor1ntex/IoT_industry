# Fábrica Simulada: IoT e Controle Industrial

Projeto final da disciplina Tecnologia Aplicada à Manufatura Avançada (Fatec Sorocaba).
Uma linha de produção simulada com três máquinas, monitorada e controlada em ciclo fechado
na nuvem: o Node-RED gera os dados, a AWS decide e o Node-RED executa o comando de volta.

**Integrantes:** Vinicius Andrade, Thiago Godoy e João
**Professor:** Glauco Todesco

## Arquitetura

```
Node-RED → AWS IoT Core (MQTT/TLS) → Regras IoT → Lambda (Python) → InfluxDB → Grafana
     ↑                                                  |
     └────────── factory/m1..m3/command ←───────────────┘
```

- **M1:** esteira transportadora
- **M2:** máquina de processamento
- **M3:** sistema de resfriamento
- Estados: DESLIGADA, OPERANDO, ALERTA e FALHA
- Falhas manuais: perda de resfriamento (M3), vibração excessiva (M2) e sobrecorrente (M1)
- Quatro regras de controle com histerese (R1 a R4), que enviam comandos automáticos
  (STOP, REDUCE_SPEED e RESTORE_SPEED)

## Estrutura do repositório

| Pasta | Conteúdo |
|---|---|
| `node-red/` | Fluxo do simulador manual e tratamento de comandos (`flows.json`) |
| `lambda/` | Função Lambda (`lambda_function.py`) e eventos de teste (`test_events.json`) |
| `grafana/` | Painel para importação (`grafana_dashboard_fabrica.json`) |
| `docs/` | Relatório do projeto e capturas de tela |

## Como executar

1. Suba o Node-RED, o InfluxDB 1.8 e o Grafana em Docker (uma EC2 para cada).
2. No AWS IoT Core, crie a Thing, o certificado e a política, e as duas Regras IoT
   (`factory/+/telemetry` e `factory/+/ack`) apontando para a Lambda.
3. Crie a Lambda com as variáveis de ambiente `INFLUX_HOST`, `INFLUX_PORT`, `INFLUX_DB`,
   `IOT_ENDPOINT`, `PERSIST_SAMPLES` e `STRICT_ORIGIN`.
4. Importe o `flows.json` no Node-RED, configure
