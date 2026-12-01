# 1. Extração → LANDING

Módulo: `airflow/include/pipeline/extracao.py` · Task: `extracao_landing`

```mermaid
flowchart LR
    PG[("PostgreSQL<br/>14 tabelas")] -- "SELECT em blocos" --> T["extracao_landing<br/>(1 task por tabela)"]
    T -- "CSV" --> L[("bucket landing")]
    T -- "último dt_carga" --> C["landing/_checkpoint/"]
    C -. "lido na próxima carga" .-> T
```

> **Em poucas palavras:** é uma fotocópia. O pipeline tira uma cópia das tabelas do banco e guarda no Data Lake, sem mudar nada. Nas tabelas grandes, ele copia só as páginas novas desde a última vez.

| Condição | O que significa |
|---|---|
| Formato bruto | O dado é gravado em CSV, como veio da origem |
| Um arquivo por carga | O nome do arquivo leva a data e a hora da extração |
| Incremental nas tabelas grandes | Só entram as linhas com `dt_carga` maior que a da última carga |
| Completa nos cadastros | Tabelas pequenas são copiadas inteiras a cada carga |

## O que é a camada landing

A landing é a porta de entrada do Data Lake. Ela recebe os dados no **formato bruto original**: como a origem é um banco SQL, o formato é **CSV**.

Nada é corrigido nem convertido aqui. Se algum dia for preciso refazer as camadas seguintes, os arquivos originais continuam guardados.

## Como funciona

1. A task `listar_tabelas` pergunta ao próprio banco quais tabelas existem e gera o carimbo da carga (`aaaammdd_hhmmss`).
2. O Airflow cria uma task `extracao_landing` para cada tabela, com até 4 rodando ao mesmo tempo.
3. Nas tabelas incrementais (`apuracao_secao`, `votacao_secao` e `totalizacao`), a task lê o checkpoint e busca só as linhas mais novas.
4. As linhas são lidas em blocos de 100.000, gravadas em um CSV e enviadas ao MinIO.
5. Depois do envio, o checkpoint é atualizado com o maior `dt_carga` extraído.

```python
# tabela -> coluna usada como controle da carga incremental
TABELAS_INCREMENTAIS = {
    "apuracao_secao": "dt_carga",
    "votacao_secao": "dt_carga",
    "totalizacao": "dt_carga",
}

coluna = TABELAS_INCREMENTAIS.get(tabela)
checkpoint = ler_checkpoint(s3, tabela) if coluna else None

sql = f'SELECT * FROM "{schema}"."{tabela}"'
if coluna and checkpoint:
    sql += f' WHERE "{coluna}" > %s'      # só o que mudou desde a última carga

# leitura em blocos, com cursor no servidor
cur.execute(f"DECLARE cur_extracao NO SCROLL CURSOR FOR {sql}", params)
while True:
    cur.execute(f"FETCH FORWARD {TAMANHO_BLOCO} FROM cur_extracao")
    bloco = cur.fetchall()
    if not bloco:
        break
    escritor.writerows(bloco)

s3.upload_file(caminho_tmp, "landing", f"{tabela}/{tabela}_{carimbo}.csv")
gravar_checkpoint(s3, tabela, coluna, maior_valor, carimbo)
```

O checkpoint só é gravado depois que o arquivo chegou ao MinIO. Se o envio falhar, a próxima execução refaz a mesma carga, sem perder linhas.

## Resultado

Estrutura do bucket `landing`:

```
landing/
├── _checkpoint/
│   ├── apuracao_secao.json
│   ├── totalizacao.json
│   └── votacao_secao.json
├── apuracao_secao/apuracao_secao_<aaaammdd_hhmmss>.csv
├── candidato/candidato_<aaaammdd_hhmmss>.csv
├── ...
└── votacao_secao/votacao_secao_<aaaammdd_hhmmss>.csv
```

Linhas extraídas na primeira carga (carga completa de todas as tabelas):

| Arquivo | Linhas | Tipo de extração |
|---|---:|---|
| `votacao_secao_*.csv` | 138.278 | incremental |
| `totalizacao_candidato_*.csv` | 46.300 | completa |
| `apuracao_secao_*.csv` | 34.652 | incremental |
| `secao_*.csv` | 17.326 | completa |
| `totalizacao_*.csv` | 8.685 | incremental |
| `local_votacao_*.csv` | 3.452 | completa |
| `municipio_*.csv` | 295 | completa |
| `zona_*.csv` | 100 | completa |
| `partido_*.csv` | 30 | completa |
| `candidato_*.csv` | 13 | completa |
| `turno_*.csv` | 2 | completa |
| `uf_*.csv`, `cargo_*.csv`, `eleicao_*.csv` | 1 cada | completa |

Formato do checkpoint (valores de exemplo):

```json
{
  "tabela": "votacao_secao",
  "coluna": "dt_carga",
  "ultimo_valor": "2026-11-12T00:05:41.118204",
  "carga": "20261128_020003"
}
```

Nas cargas seguintes, se nada mudou na origem, as tabelas incrementais não geram arquivo novo.
