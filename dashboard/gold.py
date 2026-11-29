"""Acesso do dashboard à camada Gold (tabelas Delta no MinIO).

Lê direto do bucket gold com a biblioteca `deltalake` (sem Spark).
Variáveis de ambiente (as mesmas do .env do projeto):
    MINIO_ENDPOINT, MINIO_ROOT_USER, MINIO_ROOT_PASSWORD, MINIO_GOLD_BUCKET
"""

import os

import pandas as pd
from deltalake import DeltaTable

TABELAS = (
    "dim_turno", "dim_secao", "dim_candidato", "dim_partido", "dim_cargo",
    "fato_apuracao_secao", "fato_votacao_secao",
)


def _opcoes_s3() -> dict[str, str]:
    return {
        "AWS_ENDPOINT_URL": os.environ["MINIO_ENDPOINT"],
        "AWS_ACCESS_KEY_ID": os.environ["MINIO_ROOT_USER"],
        "AWS_SECRET_ACCESS_KEY": os.environ["MINIO_ROOT_PASSWORD"],
        "AWS_REGION": os.getenv("MINIO_REGION", "us-east-1"),
        "AWS_ALLOW_HTTP": "true",
    }


def carregar(tabela: str) -> pd.DataFrame:
    """Carrega uma tabela da Gold como DataFrame do pandas."""
    bucket = os.getenv("MINIO_GOLD_BUCKET", "gold")
    return DeltaTable(f"s3://{bucket}/{tabela}", storage_options=_opcoes_s3()).to_pandas()


if __name__ == "__main__":
    for nome in TABELAS:
        print(f"== {nome}: {len(carregar(nome))} linhas")
