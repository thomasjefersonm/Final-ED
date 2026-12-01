# 7. Dashboard

Aplicação: `dashboard/app.py` · Container: `final-ed-dashboard`

```mermaid
flowchart LR
    G[("gold<br/>Delta Lake no MinIO")] -- "deltalake (sem Spark)" --> P["pandas<br/>indicadores.py"]
    P --> D["Streamlit<br/>4 KPIs + 2 métricas"]
```

> **Em poucas palavras:** é o painel do resultado. Em uma única tela, quem não é técnico vê quantos eleitores votaram, quantos faltaram e quem recebeu mais votos, escolhendo o turno com um clique.

| Condição | O que significa |
|---|---|
| One Page View | Todos os indicadores cabem em uma única página |
| 4 KPIs e 2 métricas | Quatro números de destaque e dois gráficos |
| Lê a camada gold | Os dados vêm direto das tabelas Delta, sem banco intermediário |

## O que é o dashboard

É a ponta final do pipeline: uma página feita em **Streamlit** que mostra os indicadores da eleição. Todos são apresentados **por turno**, porque somar os dois turnos contaria os mesmos eleitores duas vezes.

## Como funciona

1. O módulo `gold.py` abre cada tabela Delta do bucket `gold` com a biblioteca `deltalake` e a entrega como DataFrame do pandas.
2. O módulo `indicadores.py` calcula os KPIs e as métricas, ligando fatos e dimensões pelas chaves substitutas (`sk_`).
3. O `app.py` monta a página. Os dados ficam em cache por 10 minutos.

```python
def carregar(tabela: str) -> pd.DataFrame:
    """Carrega uma tabela da Gold como DataFrame do pandas."""
    bucket = os.getenv("MINIO_GOLD_BUCKET", "gold")
    return DeltaTable(f"s3://{bucket}/{tabela}", storage_options=_opcoes_s3()).to_pandas()
```

```python
def kpis(apuracao: pd.DataFrame, dim_turno: pd.DataFrame, turno: int) -> dict:
    """KPIs 1 a 4 de um turno, a partir da fato_apuracao_secao."""
    df = _no_turno(apuracao, dim_turno, turno)
    aptos = int(df["qt_aptos"].sum())
    comparecimento = int(df["qt_comparecimento"].sum())
    ...
    return {
        "aptos": aptos,
        "comparecimento_pct": _percentual(comparecimento, aptos),
        "abstencao_pct": _percentual(abstencoes, aptos),
        "brancos_nulos_pct": _percentual(brancos + nulos, comparecimento),
    }
```

Tabelas lidas: `dim_turno`, `dim_secao`, `dim_candidato`, `dim_partido`, `fato_apuracao_secao` e `fato_votacao_secao`.

## Os 4 KPIs

Fonte: `fato_apuracao_secao`, ligada à `dim_turno` por `sk_turno`.

| # | KPI | Fórmula |
|---|---|---|
| 1 | Eleitores aptos | Σ `qt_aptos` |
| 2 | Comparecimento (%) | Σ `qt_comparecimento` ÷ Σ `qt_aptos` × 100 |
| 3 | Abstenção (%) | Σ `qt_abstencoes` ÷ Σ `qt_aptos` × 100 |
| 4 | Votos brancos e nulos (%) | (Σ `qt_votos_brancos` + Σ `qt_votos_nulos`) ÷ Σ `qt_comparecimento` × 100 |

## As 2 métricas

| # | Métrica | Fórmula | Fontes |
|---|---|---|---|
| 1 | Votos por candidato (com partido) | Σ `qt_votos` por `nm_urna_candidato` e `sg_partido`, em ordem decrescente | `fato_votacao_secao`, `dim_turno`, `dim_candidato`, `dim_partido` |
| 2 | Votos válidos por município | Σ `qt_votos_validos` por `nm_municipio`, em ordem decrescente | `fato_apuracao_secao`, `dim_turno`, `dim_secao` |

## Resultado

**1º turno**

![Dashboard no 1º turno: 4 KPIs, votos por candidato e votos válidos por município](img/dashboard_1_turno.jpeg)

**2º turno**

![Dashboard no 2º turno: 4 KPIs, votos por candidato e votos válidos por município](img/dashboard_2_turno.jpeg)

Valores dos KPIs nas duas telas:

| KPI | 1º turno | 2º turno |
|---|---:|---:|
| Eleitores aptos | 5.734.651 | 5.734.687 |
| Comparecimento | 81,05% | 83,04% |
| Abstenção | 18,95% | 16,96% |
| Votos brancos e nulos | 3,16% | 2,60% |

O dashboard fica em `http://localhost:8501` e sobe com:

```bash
docker compose --profile dashboard up -d --build dashboard
```

## Validação dos números

Os números do dashboard foram conferidos contra um cálculo independente: o script `dashboard/tests/validar_contra_gold.py` lê a mesma gold com **Spark SQL** e compara com as funções do dashboard, turno a turno.

| Conferência | 1º turno | 2º turno |
|---|---|---|
| 4 KPIs iguais nos dois cálculos | aprovado | aprovado |
| Votos por candidato | 13 candidatos | 2 candidatos |
| Votos válidos por município | 295 municípios | 295 municípios |
| Soma dos candidatos = votos válidos | 4.501.081 | 4.638.385 |
| Comparecimento + abstenções = aptos | diferença zero | diferença zero |

A validação encontrou uma divergência, já corrigida: um candidato do 1º turno (PRTB, 184 votos) tem `nm_urna_candidato` nulo, e o agrupamento do pandas descartava esses votos. Agora eles aparecem como `(SEM NOME DE URNA)`.

Os cálculos também têm testes em `dashboard/tests/test_indicadores.py`, incluindo o caso em que uma dimensão tem versão antiga (SCD tipo 2) sem duplicar votos.
