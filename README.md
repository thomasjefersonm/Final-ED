# Final-ED · Eleição Presidencial 2026

[![Docs](https://img.shields.io/badge/docs-mkdocs-blue)](https://thomasjefersonm.github.io/Final-ED/)
[![Build](https://github.com/thomasjefersonm/Final-ED/actions/workflows/build.yml/badge.svg)](https://github.com/thomasjefersonm/Final-ED/actions/workflows/build.yml)
[![Quality Gate](https://sonarcloud.io/api/project_badges/measure?project=thomasjefersonm_Final-ED&metric=alert_status)](https://sonarcloud.io/summary/new_code?id=thomasjefersonm_Final-ED)
[![License](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

Pipeline de dados completo com **Data Lake em arquitetura medalhão**, **Apache Airflow**, **Apache Spark** e **Delta Lake**,
do banco de origem até um dashboard com 4 KPIs e 2 métricas.

Trabalho final da disciplina de Engenharia de Dados · Engenharia de Software · UNISATC · Prof. Jorge Luiz da Silva

> 📚 **Documentação completa (MkDocs):** https://thomasjefersonm.github.io/Final-ED/

## Sobre o projeto

Os resultados da **eleição presidencial de 2026** (1º e 2º turno, recorte de Santa Catarina), publicados no
[Portal de Dados Abertos do TSE](https://dadosabertos.tse.jus.br/dataset/resultados-2026), foram normalizados em um
banco PostgreSQL de 14 tabelas. A partir dele, uma DAG do Airflow extrai os dados para o Data Lake (MinIO),
o Spark os transforma camada a camada e a camada Gold entrega um modelo dimensional consumido pelo dashboard.

## Desenho de arquitetura

```mermaid
flowchart LR
    PG[("PostgreSQL<br/>origem OLTP<br/>14 tabelas")]

    subgraph AF["Apache Airflow (Astro CLI) · DAG pipeline_eleicao_2026 · todo dia às 02h"]
        direction LR
        subgraph LAKE["MinIO · object storage S3"]
            direction LR
            L["landing<br/>CSV bruto"] --> B["bronze<br/>Delta Lake"] --> S["silver<br/>Delta Lake"] --> G["gold<br/>Delta Lake<br/>5 dimensões + 2 fatos"]
        end
    end

    PG -- "extração incremental<br/>(checkpoint)" --> L
    G --> D["Dashboard Streamlit<br/>4 KPIs + 2 métricas"]
```

| Camada | Formato | O que acontece |
|---|---|---|
| **Landing** | CSV | Cópia bruta das tabelas da origem; tabelas grandes com extração incremental por checkpoint |
| **Bronze** | Delta Lake | Dado bruto como texto + colunas de auditoria (`nome_arquivo`, `data_hora_bronze`) |
| **Silver** | Delta Lake | Limpeza, tipagem, padronização, deduplicação e validação de qualidade |
| **Gold** | Delta Lake | Modelo dimensional: dimensões com **SCD tipo 2** e fatos com **carga incremental** |

## Atendimento às premissas

| Premissa do trabalho | Como foi atendida |
|---|---|
| Origem com no mínimo 10 tabelas e 10.000 linhas nas principais | PostgreSQL com **14 tabelas** normalizadas; principais com 17 mil a 138 mil linhas |
| Dataset de utilidade pública | Resultados da eleição presidencial de 2026 (TSE) |
| Orquestração sem cron / Agendador do Windows | **Apache Airflow 3** (Astro CLI, em Docker), agendado para todo dia às 02h |
| Data Lake em object storage, arquitetura medalhão | **MinIO** com os buckets `landing`, `bronze`, `silver` e `gold` |
| Landing em formato bruto; demais camadas em Delta Lake | CSV na landing; **Delta Lake** na bronze, silver e gold |
| Transformação com Apache Spark | **PySpark 3.5.3** |
| Gold em formato dimensional | 5 dimensões (`dim_turno`, `dim_secao`, `dim_candidato`, `dim_partido`, `dim_cargo`) e 2 fatos (`fato_apuracao_secao`, `fato_votacao_secao`) |
| Dimensões com SCD tipo 2 e fatos incrementais | `MERGE` do Delta com vigência nas dimensões; checkpoint + `MERGE` do que mudou nos fatos |
| 4 KPIs e 2 métricas em One Page View | Dashboard **Streamlit** |
| Dashboard consumindo a Gold | Lê as tabelas Delta direto do bucket `gold` |
| Pull Requests, `main` protegida e issues | Todo o código entrou por PR revisado; tarefas em [issues](https://github.com/thomasjefersonm/Final-ED/issues) |
| Documentação no MkDocs | https://thomasjefersonm.github.io/Final-ED/ |

## Ferramentas utilizadas

| Ferramenta | Versão | Para que serve |
|---|---|---|
| PostgreSQL | 18 | Banco relacional de origem (OLTP normalizado, dados do TSE) |
| Apache Airflow (Astro CLI) | 3.x (Astro Runtime 3.4) | Orquestração e agendamento do pipeline |
| MinIO (`pgsty/minio`) | RELEASE.2026-08-04T00-00-00Z | Object storage S3 do Data Lake |
| Apache Spark (PySpark) | 3.5.3 | Motor de transformação |
| Delta Lake (delta-spark) | 3.2.1 | Formato das camadas bronze, silver e gold |
| hadoop-aws (conector S3A) | 3.3.4 | Leitura e gravação do Spark no MinIO |
| Java (Temurin) | 17 | Necessário para o Spark (dentro da imagem do Airflow) |
| Streamlit + Plotly | 1.67 / 7.2 | Dashboard |
| deltalake (delta-rs) | 1.7 | Leitura da Gold pelo dashboard, sem Spark |
| Docker e Docker Compose | v2+ | Executam MinIO, Airflow e dashboard em containers |
| Python + UV + Taskipy | 3.11 | Ambiente, dependências e atalhos de comandos |
| MkDocs + Material | 1.6 / 9.x | Documentação publicada no GitHub Pages |
| SonarQube Cloud | – | Análise de qualidade do código em cada Pull Request |

> **Sobre a imagem do MinIO:** a imagem `minio/minio` usada em aula deixou de ser publicada pela MinIO Inc. Usamos o fork da comunidade `pgsty/minio` (mesmo binário AGPLv3, mesmas variáveis e portas), com versão fixada.

> **Sobre o Spark no Airflow:** o Astro Runtime usa Python 3.14, incompatível com o PySpark 3.5. Por isso as tasks de Spark rodam em um Python 3.11 separado dentro da imagem (`@task.external_python`).

## Pré-requisitos

| Item | Versão |
|---|---|
| Linux ou WSL (Ubuntu) | 24.04 |
| Docker e Docker Compose | v2+ |
| Astro CLI | `curl -sSL install.astronomer.io \| sudo bash -s` |
| Python | 3.11 |
| UV | https://docs.astral.sh/uv/ |
| Git | – |

Memória recomendada: 16 GB de RAM (com 8 GB funciona, reduzindo `SPARK_CORES` e `SPARK_DRIVER_MEMORY` no `.env`).

## Instalação

1. Clonar o repositório:
   ```bash
   git clone https://github.com/thomasjefersonm/Final-ED.git
   cd Final-ED
   ```

2. Criar o arquivo de variáveis de ambiente e preencher a conexão do PostgreSQL de origem:
   ```bash
   cp .env.example .env
   ```

3. Criar o ambiente Python:
   ```bash
   uv sync
   ```

4. Subir o MinIO (cria os buckets automaticamente):
   ```bash
   uv run task up
   docker compose ps -a      # minio = healthy, minio-init = Exited (0)
   ```

5. Subir o Airflow (**sempre depois do MinIO**, porque ele entra na rede do MinIO):
   ```bash
   uv run task airflow_up
   ```
   A primeira execução demora alguns minutos (monta a imagem com Java, Spark e Delta).

6. Testar o ambiente: no Airflow, abrir a DAG **`teste_ambiente`** e clicar em **Trigger**. As 3 tasks devem ficar verdes (PostgreSQL → MinIO → Spark/Delta).

| Serviço | Endereço | Usuário / senha |
|---|---|---|
| Airflow | http://localhost:8080 | – |
| Console do MinIO | http://localhost:9021 | `minioadmin` / `minioadmin` |
| API S3 do MinIO | http://localhost:9020 | `minioadmin` / `minioadmin` |
| Dashboard | http://localhost:8501 | – |

> ⚠️ Projeto acadêmico executado localmente. As credenciais do MinIO acima servem **apenas** para este ambiente de estudo. As credenciais do banco de origem ficam no `.env`, que **não** é versionado.

### Variáveis de ambiente (`.env`)

| Variável | Padrão | Uso |
|---|---|---|
| `PG_HOST`, `PG_PORT`, `PG_DATABASE`, `PG_USER`, `PG_PASSWORD`, `PG_SCHEMA` | – | Conexão com o PostgreSQL de origem |
| `MINIO_ROOT_USER`, `MINIO_ROOT_PASSWORD` | `minioadmin` | Credenciais do MinIO |
| `MINIO_API_PORT`, `MINIO_CONSOLE_PORT` | `9020`, `9021` | Portas publicadas na máquina |
| `MINIO_ENDPOINT` | `http://localhost:9020` | Endereço da API S3 (nos containers é `http://minio:9000`) |
| `MINIO_BUCKETS` | `landing bronze silver gold` | Buckets criados pelo `minio-init` |
| `MINIO_LANDING_BUCKET` ... `MINIO_GOLD_BUCKET` | nome da camada | Nome do bucket de cada camada |
| `SPARK_CORES`, `SPARK_DRIVER_MEMORY` | `2`, `2g` | Recursos do Spark |
| `DASHBOARD_PORT` | `8501` | Porta do dashboard |

## Como usar

### 1. Executar o pipeline

No Airflow (http://localhost:8080), ative a DAG **`pipeline_eleicao_2026`** e clique em **Trigger** (ou aguarde o agendamento diário das 02h).

```mermaid
flowchart LR
    A[listar_tabelas] --> B["extracao_landing<br/>(1 task por tabela)"]
    B --> C[landing_para_bronze] --> D[bronze_para_silver] --> E[validar_qualidade_silver] --> F[silver_para_gold]
```

| Task | O que faz |
|---|---|
| `listar_tabelas` | Lista as tabelas do schema de origem |
| `extracao_landing` | Extrai cada tabela para CSV na landing (incremental nas tabelas grandes, via checkpoint em `landing/_checkpoint/`) |
| `landing_para_bronze` | Carrega os CSVs novos nas tabelas Delta da bronze |
| `bronze_para_silver` | Limpa, tipa, padroniza e remove duplicidades |
| `validar_qualidade_silver` | Confere tipos, nulos, duplicidades, regras de negócio e chaves estrangeiras; se falhar, a gold não é atualizada |
| `silver_para_gold` | Atualiza as dimensões (SCD tipo 2) e os fatos (carga incremental) |

### 2. Abrir o dashboard

```bash
docker compose --profile dashboard up -d --build dashboard
```

Acesse http://localhost:8501.

| 4 KPIs (por turno) | 2 métricas (por turno) |
|---|---|
| Eleitores aptos | Votos por candidato (com partido) |
| Comparecimento (%) | Votos válidos por município |
| Abstenção (%) | |
| Votos brancos e nulos (%) | |

### 3. Demonstrar a carga incremental

Altere um dado na origem, dispare a DAG de novo e veja só a diferença percorrer o pipeline. O roteiro completo,
com os comandos SQL e o que conferir em cada etapa, está em
[Carga incremental (demonstração)](https://thomasjefersonm.github.io/Final-ED/incremental/).

### Comandos

| Comando | O que faz |
|---|---|
| `uv run task up` / `down` | Sobe / para o MinIO (mantém os dados) |
| `uv run task destruir` | Para o MinIO e **apaga** os dados |
| `uv run task airflow_up` / `airflow_down` | Sobe / para o Airflow |
| `uv run task testar` | Teste rápido do MinIO e do PostgreSQL pelo terminal |
| `uv run task docs` | Documentação em http://127.0.0.1:8000 |

## Testes

```bash
# Silver, qualidade e carga incremental da gold (dentro do container do Airflow; nome em `docker ps`)
docker exec -e RUN_SPARK_TESTS=1 <container-scheduler> /opt/spark-venv/bin/python /usr/local/airflow/tests/test_silver_qualidade.py -v
docker exec -e RUN_SPARK_TESTS=1 <container-scheduler> /opt/spark-venv/bin/python /usr/local/airflow/tests/test_gold_incremental.py -v

# Ponta a ponta, depois de uma execução da DAG
docker exec -e RUN_E2E_TESTS=1 <container-scheduler> /opt/spark-venv/bin/python /usr/local/airflow/tests/test_pipeline_ponta_a_ponta.py -v

# Cálculos do dashboard
python -m unittest discover -s dashboard/tests -v
```

## Documentação (MkDocs)

Toda a documentação está em `docs/` e publicada em https://thomasjefersonm.github.io/Final-ED/.

```bash
uv run task docs     # visualizar em http://127.0.0.1:8000
uv run task build    # gerar o site (mkdocs build --strict)
uv run task deploy   # publicar no GitHub Pages (mkdocs gh-deploy)
```

## Estrutura do projeto

```
Final-ED/
├── README.md
├── LICENSE
├── docker-compose.yml          # MinIO, criação dos buckets e dashboard
├── .env.example                # modelo das variáveis de ambiente (o .env não é versionado)
├── pyproject.toml              # dependências (UV) e atalhos (taskipy)
├── mkdocs.yml
├── sonar-project.properties    # SonarQube Cloud
├── .github/workflows/          # análise do Sonar em cada PR
├── Banco_normalizado/          # DDL (01_schema.sql) e diagrama (origem.dbml) do banco de origem
├── airflow/                    # projeto do Airflow (Astro CLI)
│   ├── Dockerfile              # Airflow + Java 17 + Python 3.11 com PySpark/Delta
│   ├── spark-requirements.txt  # bibliotecas do ambiente Spark
│   ├── docker-compose.override.yml  # liga o Airflow à rede do MinIO e ao .env
│   ├── dags/
│   │   ├── teste_ambiente.py
│   │   └── pipeline_eleicao_2026.py
│   ├── include/pipeline/
│   │   ├── extracao.py         # PostgreSQL → landing (CSV, incremental)
│   │   ├── bronze.py           # landing → bronze (Delta)
│   │   ├── silver.py           # bronze → silver (limpeza, tipagem, deduplicação)
│   │   ├── qualidade.py        # validações da silver
│   │   ├── gold.py             # silver → gold (SCD tipo 2 + fatos incrementais)
│   │   ├── monitoramento.py    # callbacks e logs estruturados
│   │   └── spark.py            # SparkSession com Delta e S3A
│   └── tests/                  # testes de integração e ponta a ponta
├── dashboard/                  # Streamlit: app.py, gold.py, indicadores.py e testes
├── scripts/
│   └── testar_ambiente.py      # teste rápido do MinIO e do PostgreSQL
└── docs/                       # páginas do MkDocs
```

## Colaboração

1. Abra uma **issue** para a tarefa.
2. Crie uma **branch** a partir da `main`:
   ```bash
   git checkout -b feature/nome-da-feature
   ```
3. Faça os commits seguindo o [Conventional Commits](https://www.conventionalcommits.org/pt-br/v1.0.0/).
4. Abra um **Pull Request** para a `main` (a `main` é protegida e exige **2 aprovações**).

## Versão

O projeto segue o [Versionamento Semântico (SemVer)](https://semver.org/lang/pt-BR/), no formato `MAJOR.MINOR.PATCH`.

## Autores

| Integrante | GitHub | Principais contribuições |
|---|---|---|
| **Artur Bristot Rocha** | [@arturbristot](https://github.com/arturbristot) | Estrutura inicial do repositório, revisão de Pull Requests, README e documentação (MkDocs) |
| **Bruno Ghisi da Silva** | [@brunoghisii](https://github.com/brunoghisii) | Ambiente (MinIO, Airflow, Spark/Delta), extração para a landing e camada bronze |
| **Jean Vitor Vieira** | [@jeanvitorvieira](https://github.com/jeanvitorvieira) | Camada silver, validações de qualidade, agendamento e monitoramento |
| **Mateus Salles Melo** | [@Mateus-Salles](https://github.com/Mateus-Salles) | Camada gold: SCD tipo 2 e carga incremental dos fatos |
| **Thomas Jeferson da Silva Maggi** | [@thomasjefersonm](https://github.com/thomasjefersonm) | Banco de origem, SonarQube, testes de integração, KPIs e dashboard |

## Licença

Este projeto está sob a licença MIT – veja o arquivo [LICENSE](LICENSE).

## Referências

- [Portal de Dados Abertos do TSE – Resultados 2026](https://dadosabertos.tse.jus.br/dataset/resultados-2026)
- [Repositório modelo da disciplina (jlsilva01/projeto-ed-satc)](https://github.com/jlsilva01/projeto-ed-satc)
- [Apache Airflow](https://airflow.apache.org/docs/) · [Astro CLI](https://www.astronomer.io/docs/astro/cli/overview)
- [Apache Spark – PySpark](https://spark.apache.org/docs/3.5.3/api/python/) · [Delta Lake](https://docs.delta.io/3.2.1/) · [delta-rs](https://delta-io.github.io/delta-rs/)
- [MinIO](https://min.io/docs/minio/linux/index.html) · [pgsty/minio](https://github.com/pgsty/minio)
- [Streamlit](https://docs.streamlit.io/) · [MkDocs](https://www.mkdocs.org/) · [Material for MkDocs](https://squidfunk.github.io/mkdocs-material/)
- KIMBALL, Ralph; ROSS, Margy. *The Data Warehouse Toolkit*. 3. ed. Wiley, 2013.
