# Contextualização do Trabalho

Trabalho final da disciplina de **Engenharia de Dados**, da 5ª fase de **Engenharia de Software** da **UNISATC**, com o professor **Jorge Luiz da Silva**.

Nos trabalhos anteriores o grupo montou o pipeline em partes (Spark local e depois Databricks). Aqui o caminho inteiro foi construído do zero, em containers Docker: do banco de origem até o dashboard. O código está no repositório [thomasjefersonm/Final-ED](https://github.com/thomasjefersonm/Final-ED), e as instruções de instalação ficam no [README](https://github.com/thomasjefersonm/Final-ED#instalação).

## Objetivo

Construir um **pipeline de dados** completo: ler os dados de um banco de origem, copiar para um **Data Lake** com a **arquitetura medalhão** (Landing, Bronze, Silver e Gold), transformar com **Apache Spark**, gravar em **Delta Lake** e entregar um **modelo dimensional** consumido por um **dashboard** com 4 KPIs e 2 métricas. Tudo orquestrado e agendado pelo **Apache Airflow**.

## Cenário e conjunto de dados

O cenário é a **eleição presidencial de 2026** (1º e 2º turno), com os resultados publicados no [Portal de Dados Abertos do TSE](https://dadosabertos.tse.jus.br/dataset/resultados-2026). Os arquivos usados foram a votação por seção eleitoral, o detalhe da apuração por seção e o histórico de totalização dos dois turnos.

Os CSVs do TSE foram normalizados em um banco **PostgreSQL** (`eleicao_2026_arq`) com **14 tabelas**. Para o pipeline rodar em máquinas comuns, o banco foi recortado para o estado de **Santa Catarina**.

| Tabela | Linhas | Conteúdo |
|---|---:|---|
| `votacao_secao` | 138.278 | votos de cada candidato por seção e turno |
| `totalizacao_candidato` | 46.300 | evolução da apuração por candidato |
| `apuracao_secao` | 34.652 | aptos, comparecimento, abstenções, brancos e nulos por seção e turno |
| `secao` | 17.326 | seções eleitorais |
| `totalizacao` | 8.685 | evolução da apuração por município e zona |
| `local_votacao` | 3.452 | locais de votação |
| `municipio` | 295 | municípios |
| `zona` | 100 | zonas eleitorais |
| `partido` | 30 | partidos |
| `candidato` | 13 | candidatos |
| `turno` | 2 | 1º e 2º turno |
| `uf` | 1 | Santa Catarina |
| `cargo` | 1 | Presidente |
| `eleicao` | 1 | Eleição geral de 2026 |

### Modelo ER

```mermaid
erDiagram
    eleicao ||--o{ turno : possui
    uf ||--o{ municipio : contem
    uf ||--o{ zona : contem
    municipio ||--o{ local_votacao : tem
    zona ||--o{ local_votacao : atende
    zona ||--o{ secao : agrupa
    municipio ||--o{ secao : sedia
    cargo ||--o{ candidato : disputado_por
    partido ||--o{ candidato : filia
    turno ||--o{ apuracao_secao : apura
    secao ||--o{ apuracao_secao : apurada_em
    local_votacao ||--o{ apuracao_secao : funciona_em
    apuracao_secao ||--o{ votacao_secao : detalha
    candidato ||--o{ votacao_secao : recebe
    turno ||--o{ totalizacao : totaliza
    municipio ||--o{ totalizacao : de
    zona ||--o{ totalizacao : de
    totalizacao ||--o{ totalizacao_candidato : detalha
    candidato ||--o{ totalizacao_candidato : recebe
```

O modelo está na terceira forma normal: cada informação fica em um só lugar, e as tabelas se ligam por chaves estrangeiras.

### DDL (PostgreSQL)

Trecho das duas tabelas principais. O script completo está em [`Banco_normalizado/01_schema.sql`](https://github.com/thomasjefersonm/Final-ED/blob/main/Banco_normalizado/01_schema.sql).

```sql
CREATE TABLE apuracao_secao (
    id_turno            smallint  NOT NULL REFERENCES turno (id_turno),
    id_secao            integer   NOT NULL REFERENCES secao (id_secao),
    id_local_votacao    integer   NOT NULL REFERENCES local_votacao (id_local_votacao),
    qt_aptos            integer   NOT NULL CHECK (qt_aptos >= 0),
    qt_comparecimento   integer   NOT NULL CHECK (qt_comparecimento >= 0),
    qt_abstencoes       integer   NOT NULL CHECK (qt_abstencoes >= 0),
    qt_votos_nominais   integer   NOT NULL CHECK (qt_votos_nominais >= 0),
    qt_votos_brancos    integer   NOT NULL CHECK (qt_votos_brancos >= 0),
    qt_votos_nulos      integer   NOT NULL CHECK (qt_votos_nulos >= 0),
    -- ... demais colunas
    dt_carga            timestamp NOT NULL DEFAULT now(),
    PRIMARY KEY (id_turno, id_secao),
    CONSTRAINT ck_apuracao_aptos CHECK (
        NOT st_secao_instalada OR qt_comparecimento + qt_abstencoes = qt_aptos)
);

CREATE TABLE votacao_secao (
    id_turno      smallint  NOT NULL,
    id_secao      integer   NOT NULL,
    sq_candidato  bigint    NOT NULL REFERENCES candidato (sq_candidato),
    qt_votos      integer   NOT NULL CHECK (qt_votos >= 0),
    dt_carga      timestamp NOT NULL DEFAULT now(),
    PRIMARY KEY (id_turno, id_secao, sq_candidato),
    FOREIGN KEY (id_turno, id_secao) REFERENCES apuracao_secao (id_turno, id_secao)
);
```

A coluna `dt_carga` registra quando a linha foi gravada ou corrigida. É ela que permite a carga incremental.

## Arquitetura

```mermaid
flowchart LR
    PG[("PostgreSQL<br/>origem<br/>14 tabelas")]
    subgraph AF["Apache Airflow · DAG pipeline_eleicao_2026 · todo dia às 02h"]
        direction LR
        subgraph LAKE["MinIO · Data Lake"]
            direction LR
            L["landing<br/>CSV"] --> B["bronze<br/>Delta"] --> S["silver<br/>Delta"] --> G["gold<br/>Delta"]
        end
    end
    PG --> L
    G --> D["Dashboard<br/>Streamlit"]
```

> **Em poucas palavras:** é como uma apuração feita em etapas. Primeiro as urnas chegam fechadas (landing), depois os boletins são copiados para o livro oficial sem alterar nada (bronze), em seguida são conferidos e corrigidos (silver) e, por fim, viram o resultado organizado que todo mundo consegue ler (gold).

| Camada | Pergunta que responde | Em linguagem simples |
|---|---|---|
| Origem | Onde os dados nascem? | Banco PostgreSQL com as 14 tabelas da eleição |
| Landing | O que chegou? | Arquivos CSV, cópia fiel da origem |
| Bronze | O que foi registrado? | Os mesmos dados, agora em tabelas Delta, com o nome do arquivo de onde vieram |
| Silver | O que está correto? | Dados limpos, com os tipos certos e sem repetição |
| Gold | O que o negócio quer ver? | Fatos e dimensões prontos para o dashboard |

### Ferramentas

| Ferramenta | Versão | Papel no projeto |
|---|---|---|
| PostgreSQL | 18 | Banco de origem |
| Apache Airflow (Astro CLI) | 3.x | Orquestração e agendamento |
| MinIO | `pgsty/minio` 2026-08-04 | Object storage do Data Lake |
| Apache Spark (PySpark) | 3.5.3 | Motor de transformação |
| Delta Lake | 3.2.1 | Formato das camadas bronze, silver e gold |
| Streamlit | 1.67 | Dashboard |
| Docker e Docker Compose | v2+ | Executam todos os serviços |

## Requisitos do trabalho

| Requisito | Como foi atendido | Página |
|---|---|---|
| Origem com no mínimo 10 tabelas e 10.000 linhas nas principais | PostgreSQL com 14 tabelas; as principais têm de 17 mil a 138 mil linhas | esta |
| Dataset de utilidade pública, normalizado | Resultados da eleição de 2026 (TSE), em terceira forma normal | esta |
| Ingestão por ferramenta de orquestração, sem cron | Apache Airflow em Docker | [5. Orquestração](orquestracao.md) |
| Data Lake em object storage com arquitetura medalhão | MinIO com os buckets `landing`, `bronze`, `silver` e `gold` | [1](extracao.md) a [4](gold.md) |
| Landing em CSV; bronze, silver e gold em Delta Lake | CSV na landing e Delta nas demais | [1](extracao.md) a [4](gold.md) |
| Transformação com Apache Spark | PySpark em todas as transformações | [2](bronze.md) a [4](gold.md) |
| Atividades orquestradas e agendadas | Uma DAG com todas as etapas, todo dia às 02h | [5. Orquestração](orquestracao.md) |
| Gold em formato dimensional | 5 dimensões e 2 fatos | [4. Modelagem](gold.md) |
| Dimensões com SCD tipo 2 e fatos com carga incremental | `MERGE` do Delta Lake | [4. Modelagem](gold.md) e [6. Carga incremental](incremental.md) |
| 4 KPIs e 2 métricas em One Page View, lendo a gold | Streamlit lendo as tabelas Delta direto do MinIO | [7. Dashboard](dashboard.md) |
| GitHub com Pull Requests, `main` protegida e issues | [Issues](https://github.com/thomasjefersonm/Final-ED/issues) e [Pull Requests](https://github.com/thomasjefersonm/Final-ED/pulls?q=is%3Apr) do repositório | – |

## Termos em linguagem simples

| Termo | Significado |
|---|---|
| Pipeline | Sequência de etapas que leva o dado da origem até o destino |
| Data Lake | Lugar onde os arquivos de dados ficam guardados, em todas as fases |
| Object storage | Tipo de armazenamento que guarda arquivos em "baldes" (buckets), como o Amazon S3; aqui é o MinIO |
| Arquitetura medalhão | Organização do Data Lake em camadas, da mais bruta à mais refinada |
| Delta Lake | Formato de tabela que guarda os dados e o histórico de tudo o que mudou nela |
| Spark | Motor que processa grandes volumes de dados |
| DAG | O "roteiro" do Airflow: quais tarefas rodam e em que ordem |
| Carga incremental | Levar só o que é novo ou mudou, em vez de copiar tudo de novo |
| Checkpoint | Anotação de até onde a última carga chegou |
| Fato | Tabela com os números que se quer medir (votos, comparecimento) |
| Dimensão | Tabela com o contexto dos números (candidato, seção, turno) |
| SCD tipo 2 | Forma de guardar o histórico de uma dimensão: quando algo muda, a versão antiga é fechada e uma nova é criada |
| MERGE | Comando que insere o que é novo e atualiza o que mudou, de uma só vez |
| KPI | Indicador principal, acompanhado de perto |

## Páginas

A documentação segue a ordem em que o dado caminha: [1. Extração (Landing)](extracao.md), [2. Ingestão (Bronze)](bronze.md), [3. Data Quality (Silver)](silver.md) e [4. Modelagem (Gold)](gold.md). Em seguida vêm a [5. Orquestração](orquestracao.md), que junta todas as etapas em uma DAG, a [6. Carga incremental](incremental.md), com o roteiro da demonstração, e o [7. Dashboard](dashboard.md).

## Integrantes

- Artur Bristot Rocha
- Bruno Ghisi da Silva
- Jean Vitor Vieira
- Mateus Salles Melo
- Thomas Jeferson da Silva Maggi
