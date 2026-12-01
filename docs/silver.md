# 3. Data Quality → SILVER

Módulos: `airflow/include/pipeline/silver.py` e `qualidade.py` · Tasks: `bronze_para_silver` e `validar_qualidade_silver`

```mermaid
flowchart LR
    B[("bronze<br/>texto bruto")] --> T["bronze_para_silver<br/>limpa, tipa, deduplica"]
    T --> S[("silver<br/>Delta Lake")]
    S --> Q{"validar_qualidade_silver"}
    Q -- "aprovado" --> G["segue para a gold"]
    Q -- "reprovado" --> X["pipeline para"]
```

> **Em poucas palavras:** é a conferência dos boletins. Cada dado é passado a limpo, colocado no formato certo, e as repetições são retiradas. Depois um fiscal confere tudo; se encontrar erro, nada segue adiante.

| Condição | O que significa |
|---|---|
| Dado limpo | Sem espaços sobrando nem marcadores como `#NULO#` |
| Dado tipado | Número é número, data é data |
| Sem repetição | Uma linha por chave, sempre a mais recente |
| Dado conferido | Uma task de qualidade valida tudo antes da gold |

## O que é a camada silver

A silver é a camada de **qualidade de dados**. Ela recebe o texto bruto da bronze e entrega tabelas confiáveis, com os mesmos tipos e as mesmas regras do banco de origem. É a partir dela que a gold é montada.

## Regras de Data Quality aplicadas

| Regra | O que faz | Exemplo |
|---|---|---|
| Limpeza de texto | Remove espaços nas pontas e espaços repetidos | `"  JOÃO   SILVA "` → `"JOÃO SILVA"` |
| Marcadores de vazio | Converte vazio, `#NULO#`, `#NE#`, `NULL` e `NONE` em nulo | `"#NULO#"` → `NULL` |
| Padronização | Siglas em maiúsculas | `"sc"` → `"SC"` |
| Tipagem | Converte cada coluna para o tipo do contrato | `"138"` → `138` (int) |
| Booleanos | Aceita `t/f`, `true/false`, `1/0`, `s/n`, `sim/não` | `"t"` → `true` |
| Deduplicação | Mantém uma linha por chave primária, a mais recente | duas versões da mesma seção → fica a de maior `dt_carga` |
| Auditoria | Mantém `nome_arquivo` e `data_hora_bronze`; acrescenta `data_hora_silver` | – |

## Como funciona

Cada tabela tem um **contrato** com colunas, tipos, chave primária, colunas obrigatórias e chaves únicas, espelhando o DDL da origem:

```python
"votacao_secao": {
    "colunas": {
        "id_turno": "smallint",
        "id_secao": "int",
        "sq_candidato": "bigint",
        "qt_votos": "int",
        "dt_carga": "timestamp",
    },
    "pk": ["id_turno", "id_secao", "sq_candidato"],
    "not_null": ["id_turno", "id_secao", "sq_candidato", "qt_votos", "dt_carga"],
    "ordenacao_dedup": "dt_carga",
},
```

A limpeza é uma função aplicada a todas as colunas:

```python
def _limpar_texto(col: Column) -> Column:
    """Remove espaços extras e converte vazios/sentinelas do TSE para NULL."""
    limpo = F.trim(F.regexp_replace(col.cast("string"), r"\s+", " "))
    return F.when(F.upper(limpo).isin(list(_SENTINELAS_NULO)), F.lit(None)).otherwise(limpo)
```

A deduplicação numera as linhas de cada chave, da mais recente para a mais antiga, e fica com a primeira:

```python
janela = Window.partitionBy(*spec["pk"]).orderBy(
    F.col("dt_carga").desc_nulls_last(),
    F.col("data_hora_bronze").desc_nulls_last(),
)
df_tratado = (
    df_tratado.withColumn("_rn", F.row_number().over(janela))
    .filter(F.col("_rn") == 1)
    .drop("_rn")
)
```

É esse passo que consolida a carga incremental: a bronze guarda todas as versões de uma linha, e a silver fica só com a última.

## Validação de qualidade

Depois de gravar a silver, a task `validar_qualidade_silver` confere as 14 tabelas:

| # | Verificação | Exemplo |
|---|---|---|
| 1 | A tabela existe e não está vazia | – |
| 2 | Os tipos conferem com o contrato | `qt_votos` precisa ser `int` |
| 3 | Colunas obrigatórias sem nulos | `id_turno`, `id_secao`, `qt_aptos` |
| 4 | Sem duplicidade em chave primária e chaves únicas | `(id_turno, id_secao)` |
| 5 | Regras de negócio | comparecimento + abstenções = aptos; soma dos votos = comparecimento; nenhuma quantidade negativa |
| 6 | Integridade referencial (19 relacionamentos) | toda `votacao_secao` tem `apuracao_secao` e `candidato` correspondentes |

Se qualquer verificação falhar, a task termina com erro listando cada problema, e a gold **não é atualizada**. O dashboard continua mostrando a última carga válida.

## Resultado – silver.votacao_secao

| Coluna | Tipo na bronze | Tipo na silver |
|---|---|---|
| `id_turno` | string | smallint |
| `id_secao` | string | int |
| `sq_candidato` | string | bigint |
| `qt_votos` | string | int |
| `dt_carga` | string | timestamp |
| `nome_arquivo` | string | string |
| `data_hora_bronze` | timestamp | timestamp |
| `data_hora_silver` | – | timestamp |

## Resultado – resumo da carga e da validação

Cada tabela devolve um resumo, visível nos logs e no XCom da task:

```python
{"tabela": "votacao_secao", "status": "ok", "linhas_bronze": 138278,
 "linhas_silver": 138278, "duplicadas_removidas": 0, "destino": "s3a://silver/votacao_secao"}
```

Na primeira carga não há duplicadas. Depois de uma carga incremental com 500 linhas corrigidas, por exemplo, `linhas_bronze` sobe 500 e `duplicadas_removidas` passa a 500: a silver continua com uma linha por chave.

A validação devolve o relatório final:

```python
{"tabelas_validadas": 14, "total_linhas": {...}, "falhas": {}, "status": "aprovado"}
```

As regras da silver e cada verificação de qualidade têm testes de integração em `airflow/tests/test_silver_qualidade.py`.
