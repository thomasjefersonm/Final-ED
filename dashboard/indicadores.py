"""Cálculo dos 4 KPIs e das 2 métricas do dashboard (definidos em docs/dashboard.md).

Funções puras sobre DataFrames da Gold: não dependem do Streamlit nem do MinIO, por isso
podem ser testadas e conferidas separadamente. Fatos e dimensões são ligados pelas chaves
substitutas (sk_*), para não duplicar linhas quando uma dimensão tem versões antigas (SCD2).
"""

import pandas as pd


def _no_turno(fato: pd.DataFrame, dim_turno: pd.DataFrame, turno: int) -> pd.DataFrame:
    ligado = fato.merge(dim_turno[["sk_turno", "nr_turno"]], on="sk_turno", how="inner", validate="many_to_one")
    return ligado[ligado["nr_turno"] == turno]


def _percentual(parte: float, total: float) -> float:
    return 100 * parte / total if total else 0.0


def kpis(apuracao: pd.DataFrame, dim_turno: pd.DataFrame, turno: int) -> dict:
    """KPIs 1 a 4 de um turno, a partir da fato_apuracao_secao."""
    df = _no_turno(apuracao, dim_turno, turno)
    aptos = int(df["qt_aptos"].sum())
    comparecimento = int(df["qt_comparecimento"].sum())
    abstencoes = int(df["qt_abstencoes"].sum())
    brancos = int(df["qt_votos_brancos"].sum())
    nulos = int(df["qt_votos_nulos"].sum())
    return {
        "aptos": aptos,
        "comparecimento_pct": _percentual(comparecimento, aptos),
        "abstencao_pct": _percentual(abstencoes, aptos),
        "brancos_nulos_pct": _percentual(brancos + nulos, comparecimento),
    }


def votos_por_candidato(
    votacao: pd.DataFrame,
    dim_turno: pd.DataFrame,
    dim_candidato: pd.DataFrame,
    dim_partido: pd.DataFrame,
    turno: int,
) -> pd.DataFrame:
    """Métrica 1: votos por candidato (com partido), do mais votado para o menos votado."""
    df = _no_turno(votacao, dim_turno, turno)
    df = df.merge(dim_candidato[["sk_candidato", "nm_urna_candidato"]], on="sk_candidato", how="inner", validate="many_to_one")
    df = df.merge(dim_partido[["sk_partido", "sg_partido"]], on="sk_partido", how="inner", validate="many_to_one")
    # groupby descarta chave nula: sem isso, votos de candidato sem nome de urna sumiriam
    df["nm_urna_candidato"] = df["nm_urna_candidato"].fillna("(SEM NOME DE URNA)")
    return (
        df.groupby(["nm_urna_candidato", "sg_partido"], as_index=False)["qt_votos"].sum()
        .rename(columns={"qt_votos": "votos"})
        .sort_values(["votos", "nm_urna_candidato"], ascending=[False, True])
        .reset_index(drop=True)
    )


def votos_por_municipio(
    apuracao: pd.DataFrame,
    dim_turno: pd.DataFrame,
    dim_secao: pd.DataFrame,
    turno: int,
) -> pd.DataFrame:
    """Métrica 2: votos válidos por município, do maior para o menor."""
    df = _no_turno(apuracao, dim_turno, turno)
    df = df.merge(dim_secao[["sk_secao", "nm_municipio"]], on="sk_secao", how="inner", validate="many_to_one")
    return (
        df.groupby("nm_municipio", as_index=False)["qt_votos_validos"].sum()
        .rename(columns={"qt_votos_validos": "votos"})
        .sort_values(["votos", "nm_municipio"], ascending=[False, True])
        .reset_index(drop=True)
    )
