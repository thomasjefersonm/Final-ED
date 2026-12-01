# 2. Ingestão → BRONZE

Módulo: `airflow/include/pipeline/bronze.py` · Task: `landing_para_bronze`

```mermaid
flowchart LR
    L[("landing<br/>CSV")] -- "Spark lê os CSVs novos" --> T["landing_para_bronze"]
    T -- "append ou overwrite" --> B[("bronze<br/>Delta Lake")]
    B -. "nome_arquivo: o que já foi carregado" .-> T
```

> **Em poucas palavras:** é o livro de registro. Tudo o que chegou é anotado do jeito que veio, com a indicação de qual arquivo trouxe cada linha e quando. Nada é corrigido ainda.

| Condição | O que significa |
|---|---|
| Formato Delta Lake | Os CSVs viram tabelas com histórico e transações |
| Dado bruto | Todas as colunas entram como texto, sem conversão |
| Colunas de auditoria | Cada linha sabe de qual arquivo veio e quando foi carregada |

## O que é a camada bronze

A bronze guarda os mesmos dados da landing, agora em **Delta Lake**. O conteúdo não muda: a tipagem e a limpeza ficam para a silver. O ganho está no formato, que permite consultar, acrescentar e sobrescrever com segurança, e mantém o histórico das cargas.

## Como funciona

1. A task lista os arquivos CSV de cada tabela na landing, em ordem cronológica (o carimbo no nome garante a ordem).
2. Consulta na própria tabela Delta quais arquivos já foram carregados (coluna `nome_arquivo`).
3. Decide o modo de gravação:
    - tabelas incrementais: cada CSV novo é **acrescentado** (`append`);
    - tabelas de cadastro: a tabela é **substituída** pelo CSV mais recente (`overwrite`).
4. Lê os CSVs com o Spark, acrescenta as colunas de auditoria e grava em Delta.

```python
df = (
    spark.read.option("header", True)
    .option("inferSchema", False)  # bronze guarda o dado bruto, como texto
    .option("multiLine", True)
    .option("escape", '"')
    .csv([f"{landing}/{a}" for a in novos])
    .withColumn("nome_arquivo", F.element_at(F.split(F.input_file_name(), "/"), -1))
    .withColumn("data_hora_bronze", F.current_timestamp())
)
df.write.format("delta").mode(modo).save(destino)
```

Se não há arquivo novo, a tabela não é tocada. Rodar a task duas vezes seguidas não duplica nenhuma linha.

## Resultado

O bucket `bronze` fica com uma tabela Delta por tabela da origem (`s3a://bronze/<tabela>`). Na primeira carga, cada uma tem o mesmo número de linhas da origem, o que é conferido pelo teste ponta a ponta.

| Tabela | Linhas | Modo |
|---|---:|---|
| `votacao_secao` | 138.278 | append |
| `totalizacao_candidato` | 46.300 | overwrite |
| `apuracao_secao` | 34.652 | append |
| `secao` | 17.326 | overwrite |
| `totalizacao` | 8.685 | append |
| `local_votacao` | 3.452 | overwrite |
| demais (8 tabelas de cadastro) | 443 | overwrite |

Estrutura da `bronze.votacao_secao` (todas as colunas da origem como texto, mais a auditoria):

| Coluna | Tipo | Origem |
|---|---|---|
| `id_turno` | string | CSV |
| `id_secao` | string | CSV |
| `sq_candidato` | string | CSV |
| `qt_votos` | string | CSV |
| `dt_carga` | string | CSV |
| `nome_arquivo` | string | auditoria: CSV que trouxe a linha |
| `data_hora_bronze` | timestamp | auditoria: momento da carga |

Nas tabelas incrementais, uma linha corrigida na origem aparece **duas vezes** na bronze: a versão antiga e a nova, em arquivos diferentes. Isso é esperado; quem escolhe a versão válida é a silver.
