# Grupo 17: Parquet → Alarik → Airflow → Kafka

## Integrantes

| Nome | Matrícula |
|---|---|
| Gabriel Carlos Rigo Agostinho | 1136351 |

## Como rodar

Ambiente: Windows com Docker no WSL (Ubuntu). Os três repositórios ficam lado a lado em `~/dev`.

```bash
# 1. Kafka e Kafbat (cria a rede bigdata_docker_default)
cd ~/dev/bigdata_docker
docker compose up -d --pull=always kafka
docker compose up -d --pull=always --no-deps kafbat-ui   # ver "Problemas que enfrentamos"

# 2. Alarik
cd ~/dev/bigdata_datalake_docker
docker compose up -d --pull=always --force-recreate

# 3. Airflow
cd ~/dev/bigdata_airflow
cp atividade/.env.exemplo .env      # GRUPO_ID=17 e a CHAVE_GRUPO do grupo
chmod -R a+rwX airflow/logs atividade   # necessário no WSL (ver "Problemas")
docker compose pull
docker compose up -d --force-recreate

# 4. DAG
cp <este repositório>/airflow/dags/dag_grupo.py airflow/dags/dag_grupo.py
# ligar a DAG parquet_para_kafka_g17 em http://localhost:8086

# 5. Enviar um Parquet para entrada/
docker compose exec airflow-scheduler python /opt/airflow/atividade/gerar_parquet.py --upload

# 6. Depois da execução final, gerar a amostra
docker compose exec airflow-scheduler python /opt/airflow/atividade/exportar_amostra.py
```

## O que a DAG faz

A DAG `parquet_para_kafka_g17` fica vigiando a pasta `entrada/` do bucket `default` no Alarik. Quando chega um arquivo `.parquet`, o `S3KeySensor` o detecta e a task `parquet_para_kafka_task` lê o arquivo com PyArrow, em lotes, transformando cada linha num JSON publicado no tópico Kafka `g17_parquet` (chave da mensagem = `id_evento`). Depois do `flush`, o arquivo é movido para `processados/`. Por fim, o `PythonSensor` `confirma_kafka` verifica no Kafka se as mensagens realmente chegaram. Em seguida o `@continuous` inicia uma nova execução, que volta a esperar o próximo arquivo.

## Decisões e justificativas

- **S3KeySensor:** `bucket_key="entrada/*.parquet"` com `wildcard_match=True`, `mode="reschedule"`, `poke_interval=15`, `timeout=3600`, `soft_fail=True`. Como a DAG vigia o tempo todo, o modo `poke` ocuparia uma vaga de execução do Airflow permanentemente; o `reschedule` libera a vaga entre as verificações. 15 s é um equilíbrio entre detectar o arquivo rápido e não sobrecarregar o Alarik com consultas. Depois de 1 h sem arquivo, o `soft_fail` encerra a execução como *skipped* (e não como falha), e o `@continuous` começa outra, sem deixar a interface cheia de execuções vermelhas.
- **Agendamento (`schedule`):** `"@continuous"` com `max_active_runs=1`. Uma execução termina e a próxima começa logo, então a DAG está sempre de vigia, sem depender de horários fixos. O `max_active_runs=1` (obrigatório com `@continuous`) impede duas execuções simultâneas de processarem o mesmo arquivo.
- **Leitura com PyArrow:** `ParquetFile(...).iter_batches(batch_size=500)`, entregando uma linha por vez com `yield`. A memória usada fica limitada a um lote de 500 linhas, independentemente do tamanho do arquivo; um arquivo de 1000 linhas é lido em 2 lotes.
- **Serialização:** `json.dumps(linha, default=_para_texto)`, em que `Decimal` e `datetime` são convertidos com `str()`. A assinatura de cada linha é calculada pelo `gerar_parquet.py` sobre `str(valor)` (linha 56 do gerador), então usamos exatamente a mesma conversão: `float()` poderia arredondar o valor e `isoformat()` trocaria o espaço da data por `T`, o que quebraria as assinaturas. Resultado: `"valor": "86.53"` e `"criado_em": "2026-11-13 21:25:00"`.
- **Idempotência:** o arquivo só é movido de `entrada/` para `processados/` depois do `flush()`. Assim, uma nova execução sem arquivo novo não encontra nada para publicar (testado: o tópico ficou parado em 1000 mensagens até o segundo arquivo chegar). Se a task falhar no meio, o arquivo continua em `entrada/` e é reprocessado na próxima execução, o que pode repetir as linhas já enviadas daquele arquivo (garantia "pelo menos uma vez"). Por isso usamos o `id_evento` como chave da mensagem, o que permite a um consumidor (ou à compactação do Kafka) identificar e descartar repetidas.
- **PythonSensor:** antes de publicar, a task conta as mensagens do tópico (soma de `end_offsets - beginning_offsets` de todas as partições) e devolve via XCom `antes + publicadas`. O sensor só fica verde quando o tópico atinge esse total. Comparar apenas com o número de linhas publicadas daria verdadeiro sempre a partir da segunda execução, porque o tópico acumula mensagens; desta forma ele confirma que as mensagens **desta** execução chegaram.

## Evidências

Vídeo no Google Drive, compartilhado com fahad.kalil@atitus.edu.br:
https://drive.google.com/drive/folders/1smKVdxZiAKEVmlsTkbVjJ1l6lRZgkjSZ?usp=sharing

O vídeo mostra: (1) o upload de `g17_lote03.parquet` em `entrada/` pelo console do Alarik, (2) a DAG no Airflow com o sensor esperando e as três tarefas ficando verdes, e (3) as mensagens no tópico `g17_parquet` no Kafbat e o arquivo em `processados/`.

Observação: o tópico terminou com 3300 mensagens (lote 1 com 1000, lote 2 com 300 e o lote 3, com 1000, enviado duas vezes durante a gravação do vídeo). As 1000 linhas repetidas vêm de dois envios do mesmo arquivo, e não de reprocessamento pela DAG.

## Problemas que enfrentamos

1. **Porta 8083 ocupada:** o `kafbat-ui` depende do `kafka-connect`, que publica a porta 8083, já usada por outro projeto na máquina. Como o Kafka Connect não é usado na atividade, subimos o Kafka e o Kafbat separadamente, este com `--no-deps`.
2. **Permissão no WSL:** o `airflow-init` falhava com `PermissionError: '/opt/airflow/logs/scheduler'`, porque o usuário do contêiner não podia escrever nas pastas montadas, que pertencem ao usuário do WSL. Resolvido com `chmod -R a+rwX airflow/logs atividade` (`atividade/` também, pois o gerador e o exportador gravam ali).
3. **Formato da data:** a primeira versão usava `isoformat()` nas datas. Antes de publicar, conferimos no `gerar_parquet.py` que a assinatura usa `str()` e trocamos a conversão, evitando assinaturas inválidas.
4. **Pasta `entrada/` sumindo no console:** no S3 as pastas são só prefixos e desaparecem quando ficam vazias. Criamos `entrada/.keep` para poder fazer o upload pelo console; o sensor procura `*.parquet`, então esse arquivo não dispara a DAG.

## Divisão do trabalho

Trabalho feito individualmente por Gabriel Carlos Rigo Agostinho: ambiente, DAG, testes, vídeo e README.