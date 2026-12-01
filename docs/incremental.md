# 6. Carga incremental

Roteiro da demonstração prática. Os comandos SQL rodam no **PostgreSQL de origem**.

```mermaid
flowchart LR
    O["mudança na origem<br/>(dt_carga = agora)"] --> L["landing<br/>CSV só com a diferença"]
    L --> B["bronze<br/>append"]
    B --> S["silver<br/>fica a versão mais recente"]
    S --> G["gold<br/>MERGE: nova versão na dimensão,<br/>linhas atualizadas no fato"]
```

> **Em poucas palavras:** é como atualizar um caderno de anotações. Em vez de copiar o caderno inteiro toda vez, anota-se só o que mudou desde a última página marcada. O marcador de página é o checkpoint.

| Condição | O que significa |
|---|---|
| Só a diferença trafega | Uma mudança em 500 linhas gera um arquivo de 500 linhas, e não a tabela inteira |
| Reexecutar não duplica | Rodar o pipeline de novo, sem mudanças, não altera nada |
| O histórico é preservado | A dimensão guarda a versão antiga e a nova |

## O que é carga incremental

Carga incremental é levar para o destino apenas o que é **novo** ou **mudou** desde a última carga. O contrário é a carga completa, que apaga e recria tudo a cada execução. Cada camada do projeto tem o seu mecanismo:

| Etapa | Mecanismo |
|---|---|
| Origem → Landing | Checkpoint por tabela (`dt_carga`), gravado em `landing/_checkpoint/` |
| Landing → Bronze | Controle dos arquivos já carregados, pela coluna `nome_arquivo` |
| Bronze → Silver | Deduplicação pela chave primária, mantendo a versão mais recente |
| Silver → Gold (dimensões) | SCD tipo 2 com `MERGE` |
| Silver → Gold (fatos) | Seleção do que é novo ou corrigido, seguida de `MERGE` |

## Como funciona

O pipeline precisa ter rodado ao menos uma vez (carga inicial). A demonstração tem três passos.

### 1. Reexecução sem mudanças

Dispare a DAG `pipeline_eleicao_2026` sem alterar nada na origem.

| Etapa | Resultado esperado |
|---|---|
| `extracao_landing` (tabelas incrementais) | `tipo: incremental`, `linhas: 0`, nenhum arquivo novo |
| `landing_para_bronze` | tabelas incrementais com `arquivos: 0` |
| `silver_para_gold` | dimensões sem novas versões; fatos não são tocados |

### 2. Mudança em uma dimensão (SCD tipo 2)

Altere a situação de um candidato na origem e dispare a DAG:

```sql
UPDATE candidato
   SET ds_sit_tot_turno = 'ELEITO',
       dt_atualizacao   = now()
 WHERE nr_candidato = <número do candidato>;
```

Na `dim_candidato`, a versão anterior fica com `registro_atual = false` e `vigencia_fim` preenchida, e surge uma nova linha com a nova situação e outra `sk_candidato`. A tabela ganha exatamente uma linha.

### 3. Mudança em um fato

Corrija a apuração de 500 seções do 2º turno e dispare a DAG. O comando move um voto nulo para abstenção, respeitando as regras de conferência do banco, e atualiza a `dt_carga`:

```sql
UPDATE apuracao_secao
   SET qt_comparecimento = qt_comparecimento - 1,
       qt_abstencoes     = qt_abstencoes + 1,
       qt_votos_nulos    = qt_votos_nulos - 1,
       dt_carga          = now()
 WHERE (id_turno, id_secao) IN (
        SELECT id_turno, id_secao
          FROM apuracao_secao
         WHERE id_turno = 2
           AND st_secao_instalada
           AND qt_votos_nulos > 0
         ORDER BY id_secao
         LIMIT 500);
```

## Resultado

O que conferir em cada etapa depois do passo 3:

| Etapa | Resultado esperado |
|---|---|
| `extracao_landing` → `apuracao_secao` | `tipo: incremental`, `linhas: 500`, um CSV novo só com essas linhas |
| Checkpoint | `landing/_checkpoint/apuracao_secao.json` com o novo `ultimo_valor` |
| `landing_para_bronze` | `modo: append`, `arquivos: 1`, `linhas: 500` |
| `bronze_para_silver` | `duplicadas_removidas` sobe 500; a silver mantém uma linha por seção |
| `validar_qualidade_silver` | aprovado |
| `silver_para_gold` | o `MERGE` atualiza 500 linhas da `fato_apuracao_secao`; o total de linhas não muda |
| Dashboard | comparecimento e abstenção do 2º turno mudam levemente |

O dashboard guarda os dados em cache por 10 minutos. Para ver a mudança na hora, use a opção *Clear cache* no menu do Streamlit.

## Conferência pelo histórico do Delta

O Delta Lake registra cada operação feita na tabela. O histórico mostra que a última carga foi um `MERGE` e quantas linhas ele tocou. O comando roda dentro do container do Airflow (o nome aparece em `docker ps`):

```bash
docker exec -i <container-scheduler> /opt/spark-venv/bin/python - <<'EOF'
import sys
sys.path.insert(0, "/usr/local/airflow/include")
from delta.tables import DeltaTable
from pipeline.spark import criar_spark

spark = criar_spark("historico")
spark.sparkContext.setLogLevel("ERROR")

spark.read.format("delta").load("s3a://gold/dim_candidato") \
    .select("sq_candidato", "nm_urna_candidato", "ds_sit_tot_turno",
            "vigencia_inicio", "vigencia_fim", "registro_atual") \
    .orderBy("sq_candidato", "vigencia_inicio").show(30, truncate=False)

for tabela in ("dim_candidato", "fato_apuracao_secao"):
    print(tabela)
    DeltaTable.forPath(spark, f"s3a://gold/{tabela}").history(5) \
        .select("version", "timestamp", "operation", "operationMetrics") \
        .show(truncate=False)
spark.stop()
EOF
```

Em `operationMetrics`, os campos `numTargetRowsUpdated` e `numTargetRowsInserted` mostram as linhas atualizadas e inseridas.

| O que olhar | Onde |
|---|---|
| Resumo de cada task | Airflow → task → XCom ou Logs |
| Arquivos da landing e checkpoints | Console do MinIO → bucket `landing` |
| Histórico das tabelas (`_delta_log`) | Console do MinIO → buckets `bronze`, `silver` e `gold` |
| Efeito final | Dashboard |
