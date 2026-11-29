"""Validação ponta a ponta do pipeline (Issue #21): origem -> bronze -> silver -> gold.

Confere o que ficou em cada camada DEPOIS de uma execução do DAG
`pipeline_eleicao_2026`. Lê o Postgres de origem e o MinIO reais, por isso só
roda quando pedido (RUN_E2E_TESTS=1), dentro do container do Airflow:

    docker exec -e RUN_E2E_TESTS=1 <container-scheduler> \
        /opt/spark-venv/bin/python /usr/local/airflow/tests/test_pipeline_ponta_a_ponta.py -v

Verificações:
- Bronze: cada tabela tem o mesmo número de linhas da origem.
- Silver: cada tabela tem linhas e nunca mais que a bronze (só remove duplicadas).
- Gold: dimensões com exatamente uma versão atual por chave; fatos sem chave
  duplicada, com dados e com todas as chaves substitutas existindo nas dimensões.
"""

import os
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "include"))

E2E = os.getenv("RUN_E2E_TESTS") == "1"

if E2E:
    from delta.tables import DeltaTable
    from pyspark.sql import functions as F

    from pipeline.extracao import _conectar_postgres, listar_tabelas
    from pipeline.gold import CHAVE_APURACAO, CHAVE_VOTACAO, CHAVES_DIMENSOES
    from pipeline.spark import criar_spark

FATOS = {
    "fato_apuracao_secao": ("apuracao_secao", CHAVE_APURACAO if E2E else (), ("turno", "secao")),
    "fato_votacao_secao": (
        "votacao_secao",
        CHAVE_VOTACAO if E2E else (),
        ("turno", "secao", "candidato", "partido", "cargo"),
    ),
}


def _caminho(camada: str, nome: str) -> str:
    return f"s3a://{os.getenv(f'MINIO_{camada.upper()}_BUCKET', camada)}/{nome}"


@unittest.skipUnless(E2E, "requer MinIO, Postgres e uma execução prévia do DAG")
class TestPipelinePontaAPonta(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
        cls.spark = criar_spark("test_pipeline_ponta_a_ponta")
        cls.addClassCleanup(cls.spark.stop)
        cls.spark.conf.set("spark.sql.shuffle.partitions", "4")
        cls.tabelas = listar_tabelas()

    def _delta(self, camada: str, nome: str):
        caminho = _caminho(camada, nome)
        self.assertTrue(DeltaTable.isDeltaTable(self.spark, caminho), f"{caminho} não existe")
        return self.spark.read.format("delta").load(caminho)

    @staticmethod
    def _contar_origem(tabela: str) -> int:
        schema = os.getenv("PG_SCHEMA", "public")
        con = _conectar_postgres()
        try:
            cur = con.cursor()
            cur.execute(f'SELECT count(*) FROM "{schema}"."{tabela}"')
            return cur.fetchone()[0]
        finally:
            con.close()

    def test_origem_tem_tabelas(self):
        self.assertGreater(len(self.tabelas), 0)

    def test_bronze_tem_as_mesmas_linhas_da_origem(self):
        for tabela in self.tabelas:
            with self.subTest(tabela=tabela):
                origem = self._contar_origem(tabela)
                bronze = self._delta("bronze", tabela).count()
                print(f"  bronze {tabela}: origem={origem} bronze={bronze}")
                self.assertEqual(bronze, origem)

    def test_silver_tem_dados_e_nao_excede_a_bronze(self):
        for tabela in self.tabelas:
            with self.subTest(tabela=tabela):
                bronze = self._delta("bronze", tabela).count()
                silver = self._delta("silver", tabela).count()
                print(f"  silver {tabela}: bronze={bronze} silver={silver}")
                self.assertGreater(silver, 0)
                self.assertLessEqual(silver, bronze)

    def test_gold_dimensoes_tem_uma_versao_atual_por_chave(self):
        for nome, chave in CHAVES_DIMENSOES.items():
            with self.subTest(dimensao=nome):
                dim = self._delta("gold", f"dim_{nome}")
                self.assertGreater(dim.count(), 0)
                invalidas = (
                    dim.groupBy(*chave)
                    .agg(F.sum(F.col("registro_atual").cast("int")).alias("atuais"))
                    .filter(F.col("atuais") != 1)
                    .count()
                )
                self.assertEqual(invalidas, 0, f"chaves sem exatamente 1 versão atual em dim_{nome}")

    def test_gold_fatos_sem_duplicidade_e_com_dimensoes_validas(self):
        for fato, (fonte_silver, chaves, dimensoes) in FATOS.items():
            with self.subTest(fato=fato):
                df = self._delta("gold", fato)
                total = df.count()
                silver = self._delta("silver", fonte_silver).count()
                print(f"  gold {fato}: silver={silver} gold={total}")
                self.assertGreater(total, 0)
                self.assertLessEqual(total, silver)
                duplicadas = df.groupBy(*chaves).count().filter("count > 1").count()
                self.assertEqual(duplicadas, 0, "chave de negócio duplicada no fato")
                for dim in dimensoes:
                    sk = f"sk_{dim}"
                    orfas = (
                        df.select(sk).dropna()
                        .join(self._delta("gold", f"dim_{dim}").select(sk).distinct(), sk, "left_anti")
                        .count()
                    )
                    self.assertEqual(orfas, 0, f"{sk} do fato sem correspondente em dim_{dim}")


if __name__ == "__main__":
    unittest.main()
