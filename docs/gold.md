# 4. Modelagem dimensional → GOLD

Módulo: `airflow/include/pipeline/gold.py` · Task: `silver_para_gold`

```mermaid
flowchart LR
    S[("silver")] --> D["dimensões<br/>MERGE · SCD tipo 2"]
    S --> F["fatos<br/>só o que é novo ou mudou"]
    D -- "chaves substitutas (sk_)" --> F
    D --> G[("gold<br/>Delta Lake")]
    F -- "MERGE" --> G
```

> **Em poucas palavras:** é o resultado oficial publicado. Os números ficam no centro (os fatos) e, em volta, as fichas que explicam cada número (as dimensões): qual candidato, qual seção, qual turno. Quando uma ficha muda, a antiga é arquivada e não apagada.

| Condição | O que significa |
|---|---|
| Modelo dimensional | Os dados são organizados em fatos e dimensões (esquema estrela) |
| SCD tipo 2 nas dimensões | Toda mudança cria uma nova versão e preserva a anterior |
| Carga incremental nos fatos | Só entram linhas novas ou corrigidas |

## O que é a camada gold

A gold é a camada de consumo. Ela junta as tabelas normalizadas da silver em um formato pensado para análise: poucas tabelas, fáceis de cruzar e somar. O dashboard lê somente esta camada.

## Modelagem dimensional (Ralph Kimball)

O modelo segue a abordagem de Ralph Kimball, com dois tipos de tabela:

- **Fato**: guarda as medidas, os números que serão somados (votos, comparecimento, abstenções).
- **Dimensão**: guarda o contexto, por onde os números serão filtrados e agrupados (turno, seção, candidato, partido, cargo).

Conceitos aplicados:

- **Chave substituta** (`sk_`): identificador próprio da gold. Cada versão de um registro tem a sua.
- **SCD tipo 2**: quando um atributo muda, a versão anterior é encerrada e uma nova é inserida.
- **Dimensão desnormalizada**: a `dim_secao` reúne seção, zona, município, UF e local de votação em uma só tabela.
- **Grão**: o nível de detalhe de cada fato (uma linha por seção e turno, ou por seção, turno e candidato).

```
                 dim_turno                     dim_candidato
                     │                               │
   dim_secao ── fato_apuracao_secao      fato_votacao_secao ── dim_partido
        │                                  │         │
        └──────────────────────────────────┘     dim_cargo
                                (dim_turno também liga a fato_votacao_secao)
```

| Tabela | Tipo | Chave de negócio | Colunas |
|---|---|---|---|
| `dim_turno` | Dimensão | `id_turno` | `nr_turno`, `dt_pleito`, `cd_eleicao_tse`, `cd_pleito`, `ano_eleicao`, `nm_tipo_eleicao`, `ds_eleicao`, `tp_abrangencia` |
| `dim_secao` | Dimensão | `id_secao`, `id_local_votacao` | `nr_secao`, `nr_zona`, `cd_municipio`, `nm_municipio`, `sg_uf`, `nm_uf`, `nm_regiao`, `nr_local_votacao`, `nm_local_votacao`, `ds_endereco` |
| `dim_candidato` | Dimensão | `sq_candidato` | `nr_candidato`, `nm_candidato`, `nm_urna_candidato`, `tp_agremiacao`, `nm_coligacao`, `ds_composicao_coligacao`, `ds_situacao_julgamento`, `ds_sit_tot_turno` |
| `dim_partido` | Dimensão | `nr_partido` | `sg_partido`, `nm_partido`, `nm_federacao` |
| `dim_cargo` | Dimensão | `cd_cargo` | `ds_cargo` |
| `fato_apuracao_secao` | Fato | `id_turno`, `id_secao` | `sk_turno`, `sk_secao`, `qt_aptos`, `qt_comparecimento`, `qt_abstencoes`, `qt_votos_brancos`, `qt_votos_nulos`, `qt_votos_validos`, `dt_carga` |
| `fato_votacao_secao` | Fato | `id_turno`, `id_secao`, `sq_candidato` | `sk_turno`, `sk_secao`, `sk_candidato`, `sk_partido`, `sk_cargo`, `qt_votos`, `dt_carga` |

Toda dimensão tem ainda as colunas de controle do SCD tipo 2:

| Coluna | Significado |
|---|---|
| `sk_<nome>` | Chave substituta: hash SHA-256 da chave de negócio com o início da vigência |
| `vigencia_inicio` | Quando a versão passou a valer |
| `vigencia_fim` | Quando deixou de valer (nulo na versão atual) |
| `registro_atual` | `true` na versão vigente |

## Carga das dimensões (MERGE / SCD2)

A cada execução, os atributos vindos da silver são comparados com a versão atual de cada chave:

| Situação | O que acontece |
|---|---|
| Chave nova | Insere a primeira versão |
| Atributos iguais | Nada muda |
| Algum atributo mudou | Encerra a versão anterior e insere uma nova, com outra chave substituta |

Tudo acontece em **um único `MERGE`**. As linhas alteradas entram duas vezes: uma cópia casa com a versão atual e a encerra; a outra não casa com nada e é inserida como nova versão.

```python
novas = (
    origem.withColumn("vigencia_inicio", F.lit(instante))
    .withColumn("vigencia_fim", F.lit(None).cast("timestamp"))
    .withColumn("registro_atual", F.lit(True))
    .withColumn(sk, F.sha2(F.to_json(F.struct(*chaves, "vigencia_inicio")), 256))
)

# a segunda cópia das linhas alteradas força a inserção da nova versão
preparadas = novas.withColumn("_inserir_versao", F.lit(False)).unionByName(
    alteradas.withColumn("_inserir_versao", F.lit(True))
)

(
    delta.alias("atual").merge(preparadas.alias("nova"), correspondencia)
    .whenMatchedUpdate(
        condition=~iguais,
        set={"registro_atual": "false", "vigencia_fim": "nova.vigencia_inicio"},
    )
    .whenNotMatchedInsert(values={coluna: f"nova.{coluna}" for coluna in novas.columns})
    .execute()
)
```

## Carga da fato

Os fatos recebem apenas o que é novo ou foi corrigido:

1. A silver é comparada com a gold pela chave de negócio.
2. Seguem adiante as linhas que ainda não existem e as que têm alguma medida diferente, desde que a `dt_carga` seja igual ou mais recente.
3. Se nada sobrou, o fato não é tocado.
4. As linhas selecionadas recebem as chaves substitutas das versões atuais das dimensões.
5. Um `MERGE` insere as novas e atualiza as corrigidas.

```python
incremento = (
    origem.alias("nova").join(atual.alias("atual"), list(chaves), "left")
    .where(f"atual.{chaves[0]} IS NULL OR ({_condicao_atualizacao(medidas)})")
    .select("nova.*")
)

(
    delta.alias("atual").merge(fato.alias("nova"), correspondencia)
    .whenMatchedUpdate(condition=_condicao_atualizacao(medidas), set={...})
    .whenNotMatchedInsertAll()
    .execute()
)
```

Antes de gravar, a carga confere se toda linha encontrou as suas dimensões. Se alguma chave substituta ficar nula, a task falha e nada é gravado.

## Resultado

O bucket `gold` fica com sete tabelas Delta. Linhas após a primeira carga:

| Tabela | Linhas | Observação |
|---|---:|---|
| `dim_turno` | 2 | 1º e 2º turno |
| `dim_candidato` | 13 | uma versão por candidato |
| `dim_partido` | 30 | – |
| `dim_cargo` | 1 | Presidente |
| `dim_secao` | uma por seção e local de votação | – |
| `fato_apuracao_secao` | 34.652 | uma por seção e turno |
| `fato_votacao_secao` | 138.278 | uma por seção, turno e candidato |

**dim_candidato** depois de uma mudança de situação (valores ilustrativos):

| sk_candidato | sq_candidato | ds_sit_tot_turno | vigencia_inicio | vigencia_fim | registro_atual |
|---|---|---|---|---|---|
| `a1f3…` | 280001 | 2º TURNO | 2026-11-28 02:00 | 2026-11-29 02:00 | false |
| `9c7e…` | 280001 | ELEITO | 2026-11-29 02:00 | – | true |

A carga incremental tem testes de integração em `airflow/tests/test_gold_incremental.py`: a dimensão preserva o histórico e não cria versão repetida ao reexecutar; o fato seleciona só linhas novas e corrigidas e não duplica.

## Consulta no modelo estrela

Com o modelo pronto, uma pergunta de negócio vira uma consulta curta. Total de votos por candidato e turno:

```sql
SELECT t.nr_turno, c.nm_urna_candidato, p.sg_partido, SUM(f.qt_votos) AS votos
FROM fato_votacao_secao f
JOIN dim_turno     t ON t.sk_turno     = f.sk_turno
JOIN dim_candidato c ON c.sk_candidato = f.sk_candidato
JOIN dim_partido   p ON p.sk_partido   = f.sk_partido
GROUP BY t.nr_turno, c.nm_urna_candidato, p.sg_partido
ORDER BY t.nr_turno, votos DESC;
```

A junção é sempre pelas chaves substitutas (`sk_`). Um fato gravado na vigência da versão 1 de um candidato continua apontando para ela; juntar pela chave de negócio traria as duas versões e duplicaria os votos.
