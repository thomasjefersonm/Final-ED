"""Dashboard One Page View da eleição presidencial 2026 (4 KPIs + 2 métricas).

Lê as tabelas Delta da camada Gold direto do MinIO (gold.py) e calcula os
indicadores definidos em docs/dashboard.md (indicadores.py).
"""

import plotly.express as px
import streamlit as st

from gold import carregar
from indicadores import kpis, votos_por_candidato, votos_por_municipio

TABELAS_USADAS = (
    "dim_turno", "dim_secao", "dim_candidato", "dim_partido",
    "fato_apuracao_secao", "fato_votacao_secao",
)
MUNICIPIOS_NO_GRAFICO = 15

st.set_page_config(page_title="Eleição Presidencial 2026", page_icon="🗳️", layout="wide")


@st.cache_data(ttl=600, show_spinner="Carregando dados da Gold...")
def carregar_gold() -> dict:
    return {tabela: carregar(tabela) for tabela in TABELAS_USADAS}


def inteiro_br(valor: float) -> str:
    return f"{valor:,.0f}".replace(",", ".")


def percentual_br(valor: float) -> str:
    return f"{valor:.2f}".replace(".", ",") + "%"


def grafico_barras(tabela, eixo_y: str, altura: int):
    figura = px.bar(tabela.iloc[::-1], x="votos", y=eixo_y, orientation="h")
    figura.update_layout(
        height=altura, yaxis_title=None, xaxis_title="Votos", margin={"l": 0, "r": 10, "t": 10, "b": 0}
    )
    return figura


dados = carregar_gold()
dim_turno = dados["dim_turno"]

st.title("Eleição Presidencial 2026")
st.caption("Fonte: camada Gold (Delta Lake no MinIO) · pipeline Airflow + Spark")

turnos = sorted(int(t) for t in dim_turno["nr_turno"].unique())
turno = st.radio("Turno", turnos, horizontal=True, format_func=lambda t: f"{t}º turno")

indicadores = kpis(dados["fato_apuracao_secao"], dim_turno, turno)
col1, col2, col3, col4 = st.columns(4)
col1.metric("Eleitores aptos", inteiro_br(indicadores["aptos"]))
col2.metric("Comparecimento", percentual_br(indicadores["comparecimento_pct"]))
col3.metric("Abstenção", percentual_br(indicadores["abstencao_pct"]))
col4.metric("Votos brancos e nulos", percentual_br(indicadores["brancos_nulos_pct"]))

st.divider()
esquerda, direita = st.columns(2)

with esquerda:
    st.subheader("Votos por candidato")
    candidatos = votos_por_candidato(
        dados["fato_votacao_secao"], dim_turno, dados["dim_candidato"], dados["dim_partido"], turno
    )
    candidatos["candidato"] = candidatos["nm_urna_candidato"] + " (" + candidatos["sg_partido"] + ")"
    st.plotly_chart(grafico_barras(candidatos, "candidato", 460))

with direita:
    st.subheader(f"Votos válidos por município (top {MUNICIPIOS_NO_GRAFICO})")
    municipios = votos_por_municipio(dados["fato_apuracao_secao"], dim_turno, dados["dim_secao"], turno)
    st.plotly_chart(grafico_barras(municipios.head(MUNICIPIOS_NO_GRAFICO), "nm_municipio", 460))
    with st.expander("Ver todos os municípios"):
        st.dataframe(municipios, hide_index=True)
