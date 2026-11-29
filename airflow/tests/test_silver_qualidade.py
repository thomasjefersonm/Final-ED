"""Testes de integração da Silver e da Qualidade (Spark local, sem MinIO).

Execute no ambiente Spark do Airflow:
    RUN_SPARK_TESTS=1 /opt/spark-venv/bin/python /usr/local/airflow/tests/test_silver_qualidade.py
"""

import os
import sys
import unittest
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "include"))

if os.getenv("RUN_SPARK_TESTS") == "1":
    from pipeline.qualidade import (
        _checar_dominio,
        _checar_duplicidades,
        _checar_fks,
        _checar_nulos,
        _checar_tipos,
    )
    from pipeline.silver import transformar_dataframe
    from pipeline.spark import criar_spark

T1 = datetime(2026, 1, 1, tzinfo=timezone.utc)
T2 = datetime(2026, 1, 2, tzinfo=timezone.utc)


@unittest.skipUnless(os.getenv("RUN_SPARK_TESTS") == "1", "requer Spark e Delta Lake")
class TestSilver(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
        cls.spark = criar_spark("test_silver")
        cls.addClassCleanup(cls.spark.stop)
        cls.spark.conf.set("spark.sql.shuffle.partitions", "2")

    def _bronze(self, linhas, colunas):
        schema = f"{colunas}, nome_arquivo string, data_hora_bronze timestamp"
        return self.spark.createDataFrame(linhas, schema)

    def test_limpa_sentinelas_espacos_e_padroniza_maiusculas(self):
        df = self._bronze(
            [("1", "  joao   da silva ", "#NULO#", "a.csv", T1), ("2", "#NE#", "  ", "a.csv", T1)],
            "id string, nome string, obs string",
        )
        spec = {"colunas": {"id": "int", "nome": "string", "obs": "string"}, "pk": ["id"], "upper": ["nome"]}
        linhas = {r.id: r for r in transformar_dataframe(df, spec).collect()}
        self.assertEqual(linhas[1].nome, "JOAO DA SILVA")
        self.assertIsNone(linhas[1].obs)
        self.assertIsNone(linhas[2].nome)
        self.assertIsNone(linhas[2].obs)

    def test_converte_tipos_e_booleanos(self):
        df = self._bronze(
            [("1", "t", "10", "a.csv", T1), ("2", "Sim", "x", "a.csv", T1),
             ("3", "0", "30", "a.csv", T1), ("4", "talvez", "40", "a.csv", T1)],
            "id string, ativo string, qtd string",
        )
        spec = {"colunas": {"id": "int", "ativo": "boolean", "qtd": "int"}, "pk": ["id"]}
        linhas = {r.id: r for r in transformar_dataframe(df, spec).collect()}
        self.assertTrue(linhas[1].ativo)
        self.assertTrue(linhas[2].ativo)
        self.assertFalse(linhas[3].ativo)
        self.assertIsNone(linhas[4].ativo)
        self.assertEqual(linhas[1].qtd, 10)
        self.assertIsNone(linhas[2].qtd)  # texto inválido vira NULL

    def test_deduplica_mantendo_o_registro_mais_recente(self):
        df = self._bronze(
            [("1", "antigo", "a.csv", T1), ("1", "novo", "b.csv", T2), ("2", "unico", "a.csv", T1)],
            "id string, nome string",
        )
        spec = {"colunas": {"id": "int", "nome": "string"}, "pk": ["id"]}
        resultado = transformar_dataframe(df, spec)
        linhas = {r.id: r.nome for r in resultado.collect()}
        self.assertEqual(resultado.count(), 2)
        self.assertEqual(linhas, {1: "novo", 2: "unico"})
        self.assertIn("data_hora_silver", resultado.columns)

    def test_coluna_ausente_na_bronze_gera_erro(self):
        df = self._bronze([("1", "a.csv", T1)], "id string")
        spec = {"colunas": {"id": "int", "nome": "string"}, "pk": ["id"]}
        with self.assertRaises(ValueError):
            transformar_dataframe(df, spec)


@unittest.skipUnless(os.getenv("RUN_SPARK_TESTS") == "1", "requer Spark e Delta Lake")
class TestQualidade(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
        cls.spark = criar_spark("test_qualidade")
        cls.addClassCleanup(cls.spark.stop)
        cls.spark.conf.set("spark.sql.shuffle.partitions", "2")

    def test_tipos_detecta_tipo_incorreto_e_coluna_ausente(self):
        df = self.spark.createDataFrame([("1",)], "id string")
        erros = _checar_tipos(df, {"colunas": {"id": "int", "nome": "string"}})
        self.assertEqual(len(erros), 2)
        self.assertTrue(any("tipo incorreto em 'id'" in e for e in erros))
        self.assertTrue(any("coluna ausente: nome" in e for e in erros))

    def test_tipos_aprova_schema_correto(self):
        df = self.spark.createDataFrame([(1,)], "id int")
        self.assertEqual(_checar_tipos(df, {"colunas": {"id": "int"}}), [])

    def test_nulos_em_colunas_obrigatorias(self):
        df = self.spark.createDataFrame([(1, "a"), (None, "b"), (3, None)], "id int, nome string")
        erros = _checar_nulos(df, ["id"])
        self.assertEqual(len(erros), 1)
        self.assertIn("'id'", erros[0])
        self.assertEqual(_checar_nulos(df, []), [])

    def test_duplicidade_em_chave(self):
        df = self.spark.createDataFrame([(1, "a"), (1, "b"), (2, "c")], "id int, nome string")
        erros = _checar_duplicidades(df, [("PK", ["id"])])
        self.assertEqual(len(erros), 1)
        self.assertIn("1 chave(s)", erros[0])
        self.assertEqual(_checar_duplicidades(df, [("UNIQUE", ["nome"])]), [])

    def test_regra_de_dominio(self):
        df = self.spark.createDataFrame([(1, 5), (2, -3)], "id int, qt_votos int")
        erros = _checar_dominio(df, [("qt_votos_nao_negativo", "qt_votos < 0")])
        self.assertEqual(len(erros), 1)
        self.assertIn("1 linha(s)", erros[0])

    def test_integridade_referencial_detecta_orfaos_e_ignora_nulos(self):
        eleicao = self.spark.createDataFrame([(1,), (2,)], "id_eleicao int")
        turno = self.spark.createDataFrame([(1, 1), (2, 99), (3, None)], "id_turno int, id_eleicao int")
        erros = _checar_fks({"turno": turno, "eleicao": eleicao})
        self.assertEqual(len(erros), 1)
        self.assertIn("turno(id_eleicao) -> eleicao(id_eleicao)", erros[0])
        self.assertIn("1 registro(s)", erros[0])

    def test_integridade_referencial_aprova_dados_consistentes(self):
        eleicao = self.spark.createDataFrame([(1,)], "id_eleicao int")
        turno = self.spark.createDataFrame([(1, 1)], "id_turno int, id_eleicao int")
        self.assertEqual(_checar_fks({"turno": turno, "eleicao": eleicao}), [])


if __name__ == "__main__":
    unittest.main()
