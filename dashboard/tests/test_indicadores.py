"""Testes dos cálculos do dashboard (pandas puro, sem MinIO nem Streamlit).

Execute a partir da raiz do repositório:
    python -m unittest discover -s dashboard/tests -v
"""

import sys
import unittest
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from indicadores import kpis, votos_por_candidato, votos_por_municipio  # noqa: E402

DIM_TURNO = pd.DataFrame({"sk_turno": ["t1", "t2"], "nr_turno": [1, 2]})
DIM_SECAO = pd.DataFrame({"sk_secao": ["s1", "s2", "s3"], "nm_municipio": ["A", "A", "B"]})
DIM_CANDIDATO = pd.DataFrame({"sk_candidato": ["c1", "c2"], "nm_urna_candidato": ["ANA", "BIA"]})
DIM_PARTIDO = pd.DataFrame({"sk_partido": ["p1", "p2"], "sg_partido": ["XX", "YY"]})

APURACAO = pd.DataFrame({
    "sk_turno": ["t1", "t1", "t1", "t2"],
    "sk_secao": ["s1", "s2", "s3", "s1"],
    "qt_aptos": [100, 100, 200, 100],
    "qt_comparecimento": [80, 90, 150, 70],
    "qt_abstencoes": [20, 10, 50, 30],
    "qt_votos_brancos": [4, 3, 8, 1],
    "qt_votos_nulos": [6, 7, 12, 2],
    "qt_votos_validos": [70, 80, 130, 67],
})
VOTACAO = pd.DataFrame({
    "sk_turno": ["t1", "t1", "t1", "t2"],
    "sk_candidato": ["c1", "c2", "c1", "c2"],
    "sk_partido": ["p1", "p2", "p1", "p2"],
    "qt_votos": [100, 40, 50, 67],
})


class TestIndicadores(unittest.TestCase):
    def test_kpis_do_turno(self):
        r = kpis(APURACAO, DIM_TURNO, 1)
        self.assertEqual(r["aptos"], 400)
        self.assertAlmostEqual(r["comparecimento_pct"], 100 * 320 / 400)
        self.assertAlmostEqual(r["abstencao_pct"], 100 * 80 / 400)
        self.assertAlmostEqual(r["brancos_nulos_pct"], 100 * 40 / 320)

    def test_kpis_nao_misturam_turnos(self):
        self.assertEqual(kpis(APURACAO, DIM_TURNO, 2)["aptos"], 100)

    def test_kpis_de_turno_sem_dados_nao_dividem_por_zero(self):
        r = kpis(APURACAO, DIM_TURNO, 3)
        self.assertEqual(r["aptos"], 0)
        self.assertEqual(r["comparecimento_pct"], 0.0)
        self.assertEqual(r["brancos_nulos_pct"], 0.0)

    def test_votos_por_candidato_soma_e_ordena(self):
        r = votos_por_candidato(VOTACAO, DIM_TURNO, DIM_CANDIDATO, DIM_PARTIDO, 1)
        self.assertEqual(list(r["nm_urna_candidato"]), ["ANA", "BIA"])
        self.assertEqual(list(r["votos"]), [150, 40])
        self.assertEqual(list(r["sg_partido"]), ["XX", "YY"])

    def test_votos_por_municipio_agrupa_secoes(self):
        r = votos_por_municipio(APURACAO, DIM_TURNO, DIM_SECAO, 1)
        self.assertEqual(list(r["nm_municipio"]), ["A", "B"])
        self.assertEqual(list(r["votos"]), [150, 130])

    def test_versao_antiga_de_dimensao_nao_duplica_votos(self):
        # duas versões (SCD2) da mesma seção têm sk diferentes: o fato usa só a sua
        dim = pd.concat([DIM_SECAO, pd.DataFrame({"sk_secao": ["s1_antiga"], "nm_municipio": ["A"]})])
        r = votos_por_municipio(APURACAO, DIM_TURNO, dim, 1)
        self.assertEqual(int(r.loc[r["nm_municipio"] == "A", "votos"].iloc[0]), 150)


if __name__ == "__main__":
    unittest.main()
