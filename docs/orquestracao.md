# 5. Orquestração (Airflow)

DAG: `airflow/dags/pipeline_eleicao_2026.py`

```mermaid
flowchart LR
    A[listar_tabelas] --> B["extracao_landing<br/>(1 task por tabela)"]
    B --> C[landing_para_bronze]
    C --> D[bronze_para_silver]
    D --> E[validar_qualidade_silver]
    E --> F[silver_para_gold]
```

> **Em poucas palavras:** é o maestro. Ele não toca nenhum instrumento, mas diz a cada etapa a hora de começar, espera a anterior terminar e avisa quando algo desafina. Todo dia, às 02h, ele rege o pipeline inteiro sozinho.

| Condição | O que significa |
|---|---|
| Ferramenta de orquestração | As etapas são executadas pelo Apache Airflow, sem cron nem Agendador do Windows |
| Agendamento | A DAG roda sozinha todo dia às 02h |
| Dependência entre etapas | Uma etapa só começa quando a anterior terminou com sucesso |

## O que é uma DAG

No Airflow, uma DAG é o roteiro de um processo: quais tarefas existem e em que ordem rodam. Cada tarefa (task) é uma etapa do pipeline. O Airflow agenda, executa, repete em caso de falha e guarda o histórico e os logs de cada execução.

## A DAG pipeline_eleicao_2026

Todas as etapas do pipeline estão em uma única DAG:

```
listar_tabelas → extracao_landing → landing_para_bronze → bronze_para_silver → validar_qualidade_silver → silver_para_gold
```

| Tarefa | Módulo | Etapa |
|---|---|---|
| `listar_tabelas` | `extracao.py` | Lista as tabelas da origem |
| `extracao_landing` | `extracao.py` | [1. Extração (Landing)](extracao.md) |
| `landing_para_bronze` | `bronze.py` | [2. Ingestão (Bronze)](bronze.md) |
| `bronze_para_silver` | `silver.py` | [3. Data Quality (Silver)](silver.md) |
| `validar_qualidade_silver` | `qualidade.py` | [3. Data Quality (Silver)](silver.md) |
| `silver_para_gold` | `gold.py` | [4. Modelagem (Gold)](gold.md) |

A `extracao_landing` é uma **task mapeada**: o Airflow cria uma instância para cada tabela devolvida por `listar_tabelas`, e até 4 rodam em paralelo.

```python
@dag(
    dag_id="pipeline_eleicao_2026",
    schedule="0 2 * * *",  # todo dia às 02:00 (horário de Brasília)
    start_date=pendulum.datetime(2026, 11, 1, tz="America/Sao_Paulo"),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=pendulum.duration(hours=2),
    default_args={
        "retries": 2,
        "retry_delay": pendulum.duration(minutes=1),
        "execution_timeout": pendulum.duration(minutes=45),
    },
)
def pipeline_eleicao_2026():
    ...
    (
        extracao_landing.expand(item=listar_tabelas())
        >> landing_para_bronze()
        >> bronze_para_silver()
        >> validar_qualidade_silver()
        >> silver_para_gold()
    )
```

| Parâmetro | Valor | Efeito |
|---|---|---|
| `schedule` | `0 2 * * *` | Execução diária às 02h |
| `catchup` | `False` | Não executa datas passadas ao ativar a DAG |
| `max_active_runs` | 1 | Nunca há duas cargas ao mesmo tempo |
| `dagrun_timeout` | 2 horas | Tempo máximo da execução completa |
| `execution_timeout` | 45 minutos | Tempo máximo de cada task |
| `retries` | 2, com 1 minuto de intervalo | Repete sozinho em caso de falha passageira |

## Spark dentro do Airflow

O Airflow roda pelo **Astro CLI**, em containers Docker. A imagem base usa Python 3.14, que não é compatível com o PySpark 3.5. Por isso a imagem do projeto (`airflow/Dockerfile`) traz um segundo ambiente: **Java 17** e um **Python 3.11** com PySpark 3.5.3 e Delta Lake 3.2.1.

As tasks usam `@task.external_python`: o Airflow orquestra, e o código roda nesse Python 3.11. A sessão do Spark já nasce apontada para o MinIO:

```python
SparkSession.builder.appName(nome_app)
    .master(f"local[{os.getenv('SPARK_CORES', '2')}]")
    .config("spark.jars.packages", "io.delta:delta-spark_2.12:3.2.1,org.apache.hadoop:hadoop-aws:3.3.4")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .config("spark.hadoop.fs.s3a.endpoint", os.environ["MINIO_ENDPOINT"])
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
```

## Monitoramento

O módulo `monitoramento.py` registra o fim de cada task e de cada execução, com sucesso ou falha. Cada evento vira uma linha de log, fácil de localizar pelo marcador `[MONITORAMENTO]`:

```
[MONITORAMENTO] {"evento": "task_falha", "dag_id": "pipeline_eleicao_2026",
 "task_id": "bronze_para_silver", "tentativa": 1, "duracao_seg": 12.5,
 "estado": "failed", "erro_tipo": "ValueError", "erro_mensagem": "..."}
```

| Evento | Quando acontece |
|---|---|
| `task_sucesso` / `task_falha` | Ao fim de cada task, com duração, tentativa e, na falha, o erro |
| `dag_sucesso` / `dag_falha` | Ao fim da execução completa |

## Execução

Para rodar fora do horário agendado, basta abrir o Airflow (`http://localhost:8080`), ativar a DAG `pipeline_eleicao_2026` e clicar em **Trigger**. Na visão **Grid**, cada instância de `extracao_landing` aparece com o nome da tabela.

Além dos logs, cada task devolve um resumo da carga, visível na aba **XCom**:

| Tarefa | Resumo devolvido |
|---|---|
| `extracao_landing` | tabela, tipo (completa ou incremental), linhas, arquivo gerado e checkpoint anterior |
| `landing_para_bronze` | tabela, modo (append ou overwrite), arquivos e linhas carregadas |
| `bronze_para_silver` | linhas na bronze, linhas na silver e duplicadas removidas |
| `validar_qualidade_silver` | tabelas validadas, total de linhas, falhas e status |
| `silver_para_gold` | caminho das tabelas publicadas na gold |

## Resultado no Data Lake

Ao fim de uma execução, o MinIO (console em `http://localhost:9021`) fica assim:

| Bucket | Conteúdo |
|---|---|
| `landing` | 14 pastas com os CSVs de cada carga e a pasta `_checkpoint` |
| `bronze` | 14 tabelas Delta |
| `silver` | 14 tabelas Delta |
| `gold` | 7 tabelas Delta: 5 dimensões e 2 fatos |

O teste `airflow/tests/test_pipeline_ponta_a_ponta.py` confere esse resultado depois de uma execução real: bronze com as mesmas linhas da origem, silver nunca maior que a bronze, dimensões com uma única versão atual por chave e fatos sem duplicidade.
