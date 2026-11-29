# Dashboard: KPIs e métricas

Os indicadores do dashboard (One Page View) são calculados **somente** com a camada **Gold**
(tabelas Delta no bucket `gold` do MinIO). Todos são apresentados **por turno** (`nr_turno`,
da `dim_turno`), porque somar os dois turnos contaria os mesmos eleitores duas vezes.

!!! info "Regra de junção"
    Os fatos guardam as chaves substitutas das dimensões (`sk_turno`, `sk_secao`, `sk_candidato`,
    `sk_partido`). Fatos e dimensões são ligados por essas chaves, e não pelas chaves de negócio,
    para não duplicar linhas quando uma dimensão tem versões antigas (SCD tipo 2).

## Os 4 KPIs

Fonte comum: `fato_apuracao_secao`, ligada à `dim_turno` por `sk_turno`.

| # | KPI | Fórmula | Colunas |
|---|---|---|---|
| 1 | Eleitores aptos | Σ `qt_aptos` | `qt_aptos` |
| 2 | Comparecimento (%) | Σ `qt_comparecimento` ÷ Σ `qt_aptos` × 100 | `qt_comparecimento`, `qt_aptos` |
| 3 | Abstenção (%) | Σ `qt_abstencoes` ÷ Σ `qt_aptos` × 100 | `qt_abstencoes`, `qt_aptos` |
| 4 | Votos brancos e nulos (%) | (Σ `qt_votos_brancos` + Σ `qt_votos_nulos`) ÷ Σ `qt_comparecimento` × 100 | `qt_votos_brancos`, `qt_votos_nulos`, `qt_comparecimento` |

## As 2 métricas

| # | Métrica | Fórmula | Fontes |
|---|---|---|---|
| 1 | Votos por candidato (com partido) | Σ `qt_votos` agrupado por `nr_turno`, `nm_urna_candidato` e `sg_partido`, em ordem decrescente | `fato_votacao_secao` + `dim_turno` + `dim_candidato` (`sk_candidato`) + `dim_partido` (`sk_partido`) |
| 2 | Votos válidos por município | Σ `qt_votos_validos` agrupado por `nr_turno` e `nm_municipio`, em ordem decrescente | `fato_apuracao_secao` + `dim_turno` + `dim_secao` (`sk_secao`) |

## Conferências de consistência

Usadas para validar os resultados do dashboard (Issue #25):

- Comparecimento + abstenções = eleitores aptos (por turno).
- Votos válidos + brancos + nulos = comparecimento (por turno).
- A soma de `qt_votos` da `fato_votacao_secao` deve ser compatível com a soma de `qt_votos_validos`
  da `fato_apuracao_secao` no mesmo turno.

## Como foi verificado

Os KPIs e as métricas foram calculados com Spark diretamente sobre a Gold, no ambiente do
Airflow, a partir da execução completa do pipeline. As duas primeiras conferências deram
diferença zero nos dois turnos.

## Validação (Issue #25)

Os números do dashboard foram conferidos contra um cálculo independente: o script
`dashboard/tests/validar_contra_gold.py` lê a mesma camada Gold com **Spark SQL** e compara
com as funções do dashboard (`dashboard/indicadores.py`, pandas), para cada turno.

Como rodar (ambiente do Airflow no ar):

```bash
docker cp dashboard/indicadores.py airflow_50cda5-scheduler-1:/tmp/indicadores.py
docker cp dashboard/tests/validar_contra_gold.py airflow_50cda5-scheduler-1:/tmp/validar_contra_gold.py
docker exec airflow_50cda5-scheduler-1 /opt/spark-venv/bin/python /tmp/validar_contra_gold.py
```

Conferências por turno:

- 4 KPIs: eleitores aptos, comparecimento, abstenção, votos brancos e nulos.
- Métrica 1: votos por candidato (13 candidatos no 1º turno, 2 no 2º).
- Métrica 2: votos válidos por município (295 municípios).
- Consistência: soma dos votos dos candidatos = votos válidos; soma dos municípios = votos válidos;
  comparecimento + abstenções = aptos.

Resultado: **APROVADO** nos dois turnos (1º turno: 4.501.081 votos válidos; 2º turno: 4.638.385).

**Divergência encontrada e corrigida:** um candidato do 1º turno (PRTB, 184 votos) tem
`nm_urna_candidato` nulo na `dim_candidato`. O `groupby` do pandas descartava essa chave e o
dashboard perdia esses votos. Agora eles aparecem como `(SEM NOME DE URNA)`.
