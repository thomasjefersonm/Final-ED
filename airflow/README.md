# Airflow (Astro CLI)

Projeto do Apache Airflow que orquestra o pipeline do Final-ED. A visão geral está no
[README da raiz](../README.md) e na [documentação](https://thomasjefersonm.github.io/Final-ED/orquestracao/).

## Conteúdo

| Caminho | O que é |
|---|---|
| `Dockerfile` | Astro Runtime 3.4 (Airflow 3) + Java 17 + Python 3.11 com PySpark 3.5.3 e Delta Lake 3.2.1 em `/opt/spark-venv` |
| `spark-requirements.txt` | Bibliotecas do ambiente Spark |
| `docker-compose.override.yml` | Liga os containers do Airflow à rede do MinIO e ao `.env` da raiz |
| `dags/pipeline_eleicao_2026.py` | Pipeline completo, agendado para todo dia às 02h |
| `dags/teste_ambiente.py` | Teste manual de PostgreSQL, MinIO e Spark/Delta |
| `include/pipeline/` | Código de cada etapa: `extracao`, `bronze`, `silver`, `qualidade`, `gold`, `monitoramento`, `spark` |
| `tests/` | Testes de integração e ponta a ponta |

## Uso

O MinIO precisa estar no ar antes (na raiz: `docker compose up -d`).

```bash
astro dev start      # sobe o Airflow em http://localhost:8080
astro dev restart    # reinicia (após mudar Dockerfile ou requirements)
astro dev stop       # para
astro dev pytest     # testes das DAGs e do monitoramento
```
