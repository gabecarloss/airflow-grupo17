"""
DAG do Grupo 17: Parquet no Alarik (S3) -> Kafka, orquestrado pelo Airflow.

   aguarda_parquet (S3KeySensor) -> parquet_para_kafka_task (@task) -> confirma_kafka (PythonSensor)
"""
import io
import json
import os
from datetime import date, datetime
from decimal import Decimal

import pyarrow.parquet as pq
from kafka import KafkaConsumer, KafkaProducer, TopicPartition

from airflow.decorators import dag, task
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor
from airflow.sensors.python import PythonSensor

# ---------------------------------------------------------------- configuração do grupo
GRUPO = os.environ.get("GRUPO_ID", "00")
CONEXAO_S3 = "alarik_s3"
BUCKET = "default"
PREFIXO_ENTRADA = "entrada/"
PREFIXO_PROCESSADOS = "processados/"
TOPICO = f"g{GRUPO}_parquet"
KAFKA = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
TAMANHO_LOTE = 500


# ---------------------------------------------------------------- funções de apoio
def criar_producer():
    """Producer do Kafka; acks='all' só confirma depois que a mensagem foi gravada."""
    return KafkaProducer(bootstrap_servers=KAFKA, acks="all", retries=3)


def linhas_do_parquet(conteudo: bytes, tamanho_lote: int = TAMANHO_LOTE):
    """Lê o Parquet em lotes e devolve uma linha (dict) por vez."""
    arquivo = pq.ParquetFile(io.BytesIO(conteudo))
    for lote in arquivo.iter_batches(batch_size=tamanho_lote):
        for linha in lote.to_pylist():
            yield linha


def _para_texto(valor):
    """Chamada pelo json.dumps só para tipos que ele não conhece."""
    if isinstance(valor, Decimal):
        return str(valor)              # mantém todas as casas, sem arredondar
    if isinstance(valor, (datetime, date)):
        return str(valor)              # mesmo formato usado na assinatura (str)
    raise TypeError(f"tipo não suportado: {type(valor)}")


def serializar(linha: dict) -> bytes:
    """dict -> JSON em bytes UTF-8, sem alterar nenhum valor."""
    return json.dumps(linha, default=_para_texto, ensure_ascii=False).encode("utf-8")


def mover_para_processados(hook: S3Hook, chave: str) -> None:
    """entrada/x.parquet -> processados/x.parquet (copia e depois apaga a original)."""
    destino = PREFIXO_PROCESSADOS + chave[len(PREFIXO_ENTRADA):]
    hook.copy_object(
        source_bucket_key=chave,
        dest_bucket_key=destino,
        source_bucket_name=BUCKET,
        dest_bucket_name=BUCKET,
    )
    hook.delete_objects(bucket=BUCKET, keys=[chave])


def contar_mensagens() -> int:
    """Soma (offset final - offset inicial) de todas as partições do tópico."""
    consumer = KafkaConsumer(bootstrap_servers=KAFKA)
    try:
        particoes = consumer.partitions_for_topic(TOPICO)
        if not particoes:              # tópico ainda não existe
            return 0
        tps = [TopicPartition(TOPICO, p) for p in particoes]
        fim = consumer.end_offsets(tps)
        inicio = consumer.beginning_offsets(tps)
        return sum(fim[tp] - inicio[tp] for tp in tps)
    finally:
        consumer.close()


def kafka_recebeu(esperado: int, **_) -> bool:
    """PythonSensor: True quando o tópico já tem pelo menos `esperado` mensagens."""
    atual = contar_mensagens()
    print(f"tópico {TOPICO}: {atual} mensagens (esperado >= {esperado})")
    return atual >= esperado


# ---------------------------------------------------------------- a DAG
@dag(
    dag_id=f"parquet_para_kafka_g{GRUPO}",
    start_date=datetime(2026, 11, 1),
    schedule="@continuous",    # sempre vigiando: termina uma execução, começa outra
    catchup=False,
    max_active_runs=1,         # obrigatório com @continuous: uma execução por vez
    tags=["atividade", f"grupo{GRUPO}"],
)
def parquet_para_kafka():

    aguarda_parquet = S3KeySensor(
        task_id="aguarda_parquet",
        bucket_name=BUCKET,
        bucket_key=f"{PREFIXO_ENTRADA}*.parquet",
        wildcard_match=True,       # habilita o curinga *
        aws_conn_id=CONEXAO_S3,
        mode="reschedule",         # libera a vaga de execução entre as verificações
        poke_interval=15,          # verifica a cada 15 s
        timeout=60 * 60,           # desiste depois de 1 h sem arquivo...
        soft_fail=True,            # ...como "skipped", e o @continuous recomeça
    )

    @task
    def parquet_para_kafka_task() -> int:
        """Publica cada linha dos .parquet de entrada/ e move os arquivos.

        Devolve quantas mensagens o tópico deve ter ao final (antes + publicadas),
        para o PythonSensor confirmar que as desta execução chegaram.
        """
        hook = S3Hook(aws_conn_id=CONEXAO_S3)
        chaves = [
            c for c in (hook.list_keys(bucket_name=BUCKET, prefix=PREFIXO_ENTRADA) or [])
            if c.endswith(".parquet")
        ]

        antes = contar_mensagens()
        producer = criar_producer()
        publicadas = 0
        try:
            for chave in chaves:
                conteudo = hook.get_key(chave, bucket_name=BUCKET).get()["Body"].read()
                n = 0
                for linha in linhas_do_parquet(conteudo):
                    producer.send(
                        TOPICO,
                        key=str(linha["id_evento"]).encode("utf-8"),
                        value=serializar(linha),
                    )
                    n += 1
                producer.flush()                      # garante que tudo saiu...
                mover_para_processados(hook, chave)   # ...antes de mover o arquivo
                publicadas += n
                print(f"{chave}: {n} mensagens publicadas em {TOPICO}")
        finally:
            producer.close()

        return antes + publicadas

    total = parquet_para_kafka_task()

    confirma_kafka = PythonSensor(
        task_id="confirma_kafka",
        python_callable=kafka_recebeu,
        op_kwargs={"esperado": total},   # valor devolvido pela task (XCom)
        poke_interval=5,
        timeout=120,
    )

    aguarda_parquet >> total >> confirma_kafka


parquet_para_kafka()