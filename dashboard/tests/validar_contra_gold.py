"""Validação do dashboard (Issue #25).

Confere os valores calculados pelo dashboard (pandas, dashboard/indicadores.py)
contra o Spark SQL lendo a mesma camada Gold. Sai com código 1 se algo divergir.

Uso (na raiz do repositório, com o ambiente do Airflow no ar):
    docker cp dashboard/indicadores.py <scheduler>:/tmp/indicadores.py
    docker cp dashboard/tests/validar_contra_gold.py <scheduler>:/tmp/validar_contra_gold.py
    docker exec <scheduler> /opt/spark-venv/bin/python /tmp/validar_contra_gold.py
"""

import math
import os
import sys
from pathlib import Path

sys.path.insert(0, "/usr/local/airflow/include")
sys.path.insert(0, str(Path(__file__).resolve().parent))

from indicadores import kpis, votos_por_candidato, votos_por_municipio  # noqa: E402
from pipeline.spark import criar_spark  # noqa: E402

TABELAS = (
    "dim_turno", "dim_secao", "dim_candidato", "dim_partido",
    "fato_apuracao_secao", "fato_votacao_secao",
)
falhas = []


def conferir(rotulo, spark_valor, dashboard_valor):
    if isinstance(spark_valor, float) or isinstance(dashboard_valor, float):
        ok = math.isclose(spark_valor, dashboard_valor, rel_tol=1e-9, abs_tol=1e-9)
    else:
        ok = spark_valor == dashboard_valor
    status = "OK   " if ok else "FALHA"
    print(f"== {status} {rotulo}: spark={spark_valor} dashboard={dashboard_valor}")
    if not ok:
        falhas.append(rotulo)


def pct(parte, total):
    return 100 * parte / total if total else 0.0


def validar_turno(spark, tabelas, turno):
    kpi = spark.sql(f"""
        SELECT SUM(a.qt_aptos) aptos, SUM(a.qt_comparecimento) comp,
               SUM(a.qt_abstencoes) abst, SUM(a.qt_votos_brancos) br,
               SUM(a.qt_votos_nulos) nu, SUM(a.qt_votos_validos) val
        FROM fato_apuracao_secao a JOIN dim_turno t ON a.sk_turno = t.sk_turno
        WHERE t.nr_turno = {turno}""").first()
    dash = kpis(tabelas["fato_apuracao_secao"], tabelas["dim_turno"], turno)
    conferir(f"turno {turno} KPI1 aptos", int(kpi.aptos), dash["aptos"])
    conferir(f"turno {turno} KPI2 comparecimento %", pct(kpi.comp, kpi.aptos), dash["comparecimento_pct"])
    conferir(f"turno {turno} KPI3 abstenção %", pct(kpi.abst, kpi.aptos), dash["abstencao_pct"])
    conferir(f"turno {turno} KPI4 brancos+nulos %", pct(kpi.br + kpi.nu, kpi.comp), dash["brancos_nulos_pct"])

    candidatos = {
        (r.nome, r.sigla): int(r.votos)
        for r in spark.sql(f"""
            SELECT COALESCE(c.nm_urna_candidato, '(SEM NOME DE URNA)') nome, p.sg_partido sigla, SUM(v.qt_votos) votos
            FROM fato_votacao_secao v
            JOIN dim_turno t ON v.sk_turno = t.sk_turno
            JOIN dim_candidato c ON v.sk_candidato = c.sk_candidato
            JOIN dim_partido p ON v.sk_partido = p.sk_partido
            WHERE t.nr_turno = {turno} GROUP BY 1, 2""").collect()
    }
    dash_cand = votos_por_candidato(
        tabelas["fato_votacao_secao"], tabelas["dim_turno"],
        tabelas["dim_candidato"], tabelas["dim_partido"], turno,
    )
    dash_cand = {(r.nm_urna_candidato, r.sg_partido): int(r.votos) for r in dash_cand.itertuples()}
    conferir(f"turno {turno} métrica 1 ({len(candidatos)} candidatos)", candidatos, dash_cand)

    municipios = {
        r.municipio: int(r.votos)
        for r in spark.sql(f"""
            SELECT s.nm_municipio municipio, SUM(a.qt_votos_validos) votos
            FROM fato_apuracao_secao a
            JOIN dim_turno t ON a.sk_turno = t.sk_turno
            JOIN dim_secao s ON a.sk_secao = s.sk_secao
            WHERE t.nr_turno = {turno} GROUP BY 1""").collect()
    }
    dash_mun = votos_por_municipio(
        tabelas["fato_apuracao_secao"], tabelas["dim_turno"], tabelas["dim_secao"], turno,
    )
    dash_mun = {r.nm_municipio: int(r.votos) for r in dash_mun.itertuples()}
    conferir(f"turno {turno} métrica 2 ({len(municipios)} municípios)", municipios, dash_mun)

    conferir(f"turno {turno} soma candidatos = votos válidos", int(kpi.val), sum(candidatos.values()))
    conferir(f"turno {turno} soma municípios = votos válidos", int(kpi.val), sum(municipios.values()))
    conferir(f"turno {turno} comparecimento + abstenções = aptos", int(kpi.aptos), int(kpi.comp + kpi.abst))


def main():
    bucket = os.getenv("MINIO_GOLD_BUCKET", "gold")
    spark = criar_spark("validar_dashboard")
    spark.sparkContext.setLogLevel("ERROR")
    tabelas = {}
    for tabela in TABELAS:
        df = spark.read.format("delta").load(f"s3a://{bucket}/{tabela}")
        df.createOrReplaceTempView(tabela)
        tabelas[tabela] = df.toPandas()
    for turno in sorted(int(t) for t in tabelas["dim_turno"]["nr_turno"].unique()):
        validar_turno(spark, tabelas, turno)
    spark.stop()
    resultado = "APROVADO" if not falhas else "REPROVADO: " + "; ".join(falhas)
    print(f"== RESULTADO: {resultado}")
    return 1 if falhas else 0


if __name__ == "__main__":
    sys.exit(main())
