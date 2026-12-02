# IoT e Controle Industrial — Linha de produção simulada

Linha de produção **inteiramente simulada no Node-RED** (M1 esteira, M2 processamento, M3 resfriamento), conectada à AWS em ciclo fechado:

```
Node-RED (EC2) --MQTT/TLS--> AWS IoT Core --IoT Rule--> Lambda (validação, regras, decisão) --> InfluxDB 1.8 (EC2) --> Grafana (EC2)
      ^                                                        |
      +------------- factory/mX/command (comandos) <-----------+        ACK: factory/mX/ack -> IoT Rule -> Lambda -> InfluxDB
```

## Integrantes e responsabilidades

| Integrante | Responsabilidade principal | Componente compartilhado |
| --- | --- | --- |
| A — J. G. C. Paulino | Simulador Node-RED (`node-red/`) | Testes T1–T5 |
| B — Thiago Godoi | IoT Core, Rule, Lambda e comandos (`aws/`) | Documento de dados |
| C — Vinícius Andrade | InfluxDB, Grafana e indicadores (`grafana/`, `ec2/`) | Relatório e apresentação |

## Estrutura

| Caminho | Conteúdo |
| --- | --- |
| `node-red/flows.json` | Simulador, painel de cliques, falhas F1–F4, MQTT, executor de comandos com ACK e deduplicação, contingência |
| `aws/lambda/lambda_function.py` | Validação, classificação com histerese, regras R1–R5, gravação no InfluxDB, publicação de comandos |
| `aws/lambda/eventos-teste/` | Eventos para testar a Lambda no console |
| `aws/iot-rule.sql` | SQL da IoT Rule `factory_to_lambda` |
| `aws/iot-policy.json` | Política do certificado (sem coringa `*` geral) |
| `ec2/setup-nodered.sh` | Docker + Node-RED (porta 80 → 1880) |
| `ec2/setup-influx-grafana.sh` | Docker + InfluxDB 1.8 com autenticação + Grafana (porta 80 → 3000) com datasource provisionado |
| `ec2/comandos-uteis.sh` | Diagnóstico, consultas InfluxQL, backup |
| `grafana/dashboard-fabrica.json` | Dashboard (importar no Grafana) |
| `docs/documento-de-dados.md` | Máquinas, variáveis, unidades, estados, regras, tópicos, contratos |
| `docs/roteiro-testes.md` | Procedimento e evidências T1–T5 + testes extras |
| `docs/relatorio-final.md` | Relatório curto |
| `sagemaker/` | Extensão opcional (dataset + notebook) |

## Como subir o ambiente

1. **EC2-B (InfluxDB + Grafana):** troque as senhas no topo de `ec2/setup-influx-grafana.sh` e rode `sudo bash ec2/setup-influx-grafana.sh`.
2. **IoT Core:** crie a política (`aws/iot-policy.json`, trocando `ACCOUNT_ID`), a thing `factory-node-red` com certificado e copie o *Device data endpoint*.
3. **EC2-A (Node-RED):** coloque os certificados em `~/certs`, edite `AWS_IOT_ENDPOINT` em `ec2/setup-nodered.sh` e rode `sudo bash ec2/setup-nodered.sh`. Importe `node-red/flows.json` e faça Deploy.
4. **Lambda** `factory-processor` (Python 3.12, role **LabRole**, timeout 15 s) com o código de `aws/lambda/lambda_function.py` e as variáveis de ambiente abaixo.
5. **IoT Rule** `factory_to_lambda` com o SQL de `aws/iot-rule.sql` e ação Lambda.
6. **Grafana:** importe `grafana/dashboard-fabrica.json`.

### Variáveis de ambiente da Lambda

| Variável | Exemplo | Descrição |
| --- | --- | --- |
| `INFLUX_URL` | `http://54.x.x.x:8086` | IP público da EC2-B |
| `INFLUX_DB` | `factory` | Banco |
| `INFLUX_USER` / `INFLUX_PASSWORD` | `lambda` / *(não versionar)* | Usuário com escrita |
| `IOT_DATA_ENDPOINT` | `https://xxxx-ats.iot.us-east-1.amazonaws.com` | Endpoint de dados do IoT Core |
| `COMMAND_MODE` | `mqtt` | `mqtt`, `influx` (contingência) ou `off` |
| `ALLOWED_CLIENT_IDS` | `factory-node-red` | Validação de origem |
| `PERSIST_SAMPLES` | `3` | Amostras seguidas para a regra de persistência |
| `COMMAND_COOLDOWN_S` | `60` | Janela de consulta de comandos recentes |

## Como operar (sem temporizador automático)

Nenhum inject do fluxo tem repetição (orientação do professor). Cada clique em **Gerar 1 amostra** publica 3 mensagens. A **Rajada** envia no máximo 10 amostras e para sozinha.

- Iniciar: **Ligar / rearmar linha** (ordem M3 → M2 → M1).
- Falhas: **F1** perda de vazão (M3), **F2** superaquecimento (M2), **F3** vibração (M2), **F4** sobrecarga (M1).
- Recuperar: **Remover todas as falhas** → gerar amostras até a M2 esfriar → **Ligar / rearmar linha**.
- Parar: **Desligar linha**; depois desligar as EC2 no console.

## Diagnóstico

`sudo docker ps -a`, `sudo docker logs --tail 50 nodered`, logs da Lambda no CloudWatch e consultas em `ec2/comandos-uteis.sh`.

## Limitações conhecidas

- Valores e limites são **didáticos**; não usar em sistemas reais sem engenharia de segurança.
- Porta 8086 aberta para a internet porque a Lambda não tem IP fixo; mitigação: autenticação obrigatória no InfluxDB e usuário do Grafana só com leitura.
- Regras que dependem de outra máquina (R4, R5) usam a última amostra gravada dela; em um mesmo ciclo pode haver 1 amostra de atraso.
- IP público da EC2 muda quando o Learner Lab reinicia (atualizar `INFLUX_URL` ou usar Elastic IP).
- Contexto do simulador fica em memória: após reiniciar o Node-RED a linha volta DESLIGADA (estado seguro).
- *(Preencher)* bloqueios encontrados no Learner Lab.
