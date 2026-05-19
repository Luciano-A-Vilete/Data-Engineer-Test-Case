# Desafio Técnico — Engenheiro de Dados
## Pipeline Medallion · Beneficiários de Planos de Saúde (ANS · SP)

Pipeline de dados em arquitetura **Medallion** (Bronze → Silver → Gold) sobre
o dataset público da **ANS** de operadoras e beneficiários de planos de saúde
do estado de **São Paulo**, construído em **PySpark + Delta Lake** no
**Databricks**.

---

## 1. Fonte dos dados

| | |
|---|---|
| Origem | ANS — Informações Consolidadas de Beneficiários (PDA-024-ICB) |
| Arquivo | `pda-024-icb-SP-2025_08.zip` → `pda-024-icb-SP-2025_08.csv` |
| Competência | 2025-08 (agosto/2025) |
| Volume | ~1,4 GB CSV · **4.823.092 linhas de dados** · 22 colunas |
| Encoding | UTF-8 · delimitador `;` · campos entre aspas duplas |

> **Nota sobre a URL do enunciado.** O PDF aponta para
> `...pda-024-icb-TO-2025_08.zip`. A ANS publica **um ZIP por estado**; `TO` é
> Tocantins. Como o enunciado pede explicitamente São Paulo, foi usado o
> arquivo correto, `pda-024-icb-SP-2025_08.zip`. (Provável typo no enunciado.)

> **Nota sobre o download.** O Databricks Free Edition (serverless) tem egress
> de rede restrito, então o download direto da URL não funciona no cluster. O
> ZIP foi carregado manualmente no Volume via Catalog UI — que é, na prática, o
> padrão de produção: o arquivo bruto chega a uma *landing zone* por um
> processo externo e o pipeline apenas o lê.

---

## 2. Arquitetura

```
                    ANS (.zip)  ──upload──►  Volume  act_digital.bronze.raw
                                                  │
                                                  ▼
   ┌─────────────────────── BRONZE ────────────────────────┐
   │  act_digital.bronze.beneficiarios_sp   (Delta)        │
   │  22 colunas STRING + _ingested_at, _source_file       │
   │  Regra: "as-is", nenhuma transformação                │
   └───────────────────────────────────────────────────────┘
                                                  │
                                                  ▼
   ┌─────────────────────── SILVER ────────────────────────┐
   │  act_digital.silver.beneficiarios_sp   (Delta)        │
   │  Tipado (DATE/BIGINT/STRING) · TRIM · snake_case      │
   │  Lossless · validado · sem mascaramento (sem PII)     │
   └───────────────────────────────────────────────────────┘
                                                  │
                                                  ▼
   ┌─────────────────────────── GOLD ──────────────────────────────┐
   │  fato_beneficiarios   (Delta, CLUSTER BY, OPTIMIZE, ANALYZE)  │
   │        │                                                      │
   │        ├──► top5_operadoras              (mart Q-a)           │
   │        ├──► faixa_etaria_ranking         (mart Q-b)           │
   │        └──► beneficiarios_por_municipio  (mart Q-c)           │
   └───────────────────────────────────────────────────────────────┘
```

Um **schema por camada** dentro do catálogo `act_digital`. Os marts derivam do
**fato**, não da Silver — a dependência aponta numa só direção, que é o que
distingue Medallion real de "três pastas".

---

## 3. As camadas e o porquê de cada decisão

### Bronze — `01_bronze`
Ingestão *as-is*. **Todas as 22 colunas são lidas como `STRING`**, de
propósito. Casting em Bronze arriscaria perda silenciosa (zeros à esquerda em
códigos, datas ambíguas). Queremos que erros de tipo falhem **alto** na Silver,
onde são recuperáveis, e não silenciosamente na Bronze, onde seriam
permanentes. Duas colunas de proveniência (`_ingested_at`, `_source_file`) são
acrescentadas. O ZIP original fica preservado no Volume.

### Silver — `02_silver`
Tipagem e normalização, **lossless** em relação à Bronze.

| Coluna | Tipo | Justificativa |
|---|---|---|
| `dt_competencia` | `DATE` | "2025-08" → 1º do mês; permite funções de data |
| `cd_operadora`, `nr_cnpj`, `cd_municipio`, `cd_plano` | `STRING` | São **identificadores**, não números. Cast destruiria zeros à esquerda |
| `qt_beneficiario_*` | `BIGINT` | Números reais que serão somados |
| descritivas | `STRING` + `TRIM` | Trim defensivo contra espaços ocultos do CSV |

**Mascaramento — nenhum, deliberadamente.** O inventário de colunas foi
auditado: **não há PII**. Não existe nome de beneficiário, CPF nem data de
nascimento — todos os identificadores são em nível de operadora, informação
pública e regulada. Mascarar dado que não precisa seria teatro. Se houvesse
dado individual, aplicaríamos hashing/tokenização em CPF/nome/nascimento sob a
LGPD; aqui, a decisão consciente é **não mascarar**, documentada.

**Particionamento na Silver — não.** A fonte tem competência única (2025-08);
particionar por ela criaria uma só partição. Adiado para estado-futuro.

Cada execução passa por **portões de qualidade**: contagem == Bronze, zero
NULL em qualquer cast numérico, UF única (`SP`), competência única
(`2025-08-01`).

### Gold — `03_gold`
**Fato curado + 3 marts.** O fato (`fato_beneficiarios`) descarta a
proveniência (plumbing não pertence à camada de consumo) e serve como base
flexível; os três marts respondem diretamente às consultas.

**Decisão central de performance — por que NÃO particionar por município.**
Perfilamento da fonte: São Paulo tem **9.819.893** beneficiários ativos; o
menor município (Barão de Antonina) tem **53**. Razão ~185.000:1 sobre 646
municípios. `PARTITION BY cd_municipio` geraria 646 diretórios — um com
gigabytes, centenas com poucos KB: o anti-padrão clássico de *small files /
skew*, que torna a leitura **mais lenta**. A escolha é **Liquid Clustering**
(`CLUSTER BY (cd_operadora, cd_municipio)`), que co-localiza dados relacionados
sem o risco de partições enviesadas.

| Alavanca de performance | Decisão |
|---|---|
| Agregações | 3 marts pré-agregados — a consulta lê dezenas/centenas de linhas, não 4,8M. **É a principal história de performance** |
| Clustering | `CLUSTER BY` no fato (em vez de partição enviesada) |
| Compactação | `OPTIMIZE` colapsa arquivos pequenos |
| Estatísticas | `ANALYZE` melhora o planejador de consultas |
| Caching | `CACHE TABLE` **intencionalmente omitido** — não suportado no serverless e desnecessário (serverless cacheia resultado automaticamente; marts são minúsculos) |

**Chave dos marts:** agrupados pelo **código** (`cd_operadora`,
`cd_municipio`) com `MAX(nome)` para exibição — código é a identidade estável;
variantes de grafia do nome poderiam dividir uma entidade real em duas linhas e
corromper um "top 5".

---

## 4. Qualidade de dados — observações

- **Contagem de linhas.** `wc -l` no CSV retorna 4.823.093 (1 cabeçalho +
  4.823.092 dados). Bronze e Silver têm **4.823.092** linhas de dados; o
  validador confirma que concordam entre si.
- **Faixa etária `"Informada Incorr"`** (texto truncado de "Informada
  Incorretamente"): bucket nativo da ANS para registros com idade preenchida
  errado, com **190** beneficiários. **Mantido de propósito**: nunca será o
  máximo (190 vs milhões) e removê-lo tornaria a Gold não-reconciliável com a
  fonte. Filtrar invisivelmente quebraria a rastreabilidade.
- **Reconciliação ponta a ponta.** O total de beneficiários ativos é idêntico
  na Silver, no fato Gold e somado em cada mart: **29.894.300**. É a prova de
  que o pipeline não perdeu nem duplicou um único beneficiário em quatro
  transformações.

---

## 5. Resultados das consultas

### a) 5 operadoras com maior número de beneficiários ativos

| # | Operadora | Beneficiários ativos |
|---|---|---:|
| 1 | NOTRE DAME INTERMÉDICA SAÚDE S.A. | 4.339.281 |
| 2 | ODONTOPREV S/A | 2.844.891 |
| 3 | AMIL ASSISTÊNCIA MÉDICA INTERNACIONAL S.A. | 2.668.852 |
| 4 | SUL AMERICA COMPANHIA DE SEGURO SAÚDE | 2.112.018 |
| 5 | PORTO SEGURO - SEGURO SAÚDE S/A | 1.392.422 |

### b) Faixa etária com mais beneficiários

**`40 a 44 anos` — 3.099.160 beneficiários ativos.**

### c) Beneficiários por município (decrescente)

646 municípios no total. Topo e cauda:

| Município | Beneficiários ativos |
|---|---:|
| São Paulo | 9.819.893 |
| Campinas | 1.033.156 |
| Guarulhos | 1.014.915 |
| São Bernardo do Campo | 747.585 |
| Santo André | 703.793 |
| … | … |
| Barão de Antonina | 53 |

Ranking completo em `results/q_c_beneficiarios_por_municipio.csv`.

---

## 6. Estrutura do repositório

```
deliverable/
├── README.md                          este arquivo
├── notebooks/                         notebooks Databricks (formato source .py)
│   ├── 01_bronze.py
│   ├── 02_silver.py
│   └── 03_gold.py
├── sql/                               SQL puro, executável independente
│   ├── 02_silver.sql
│   ├── 03_gold.sql
│   └── 04_consultas.sql
└── results/                           resultados das 3 consultas (CSV)
    ├── q_a_top5_operadoras.csv
    ├── q_b_faixa_etaria_ranking.csv
    └── q_c_beneficiarios_por_municipio.csv
```

## 7. Como executar

1. **Databricks Free Edition** (Unity Catalog). Ajuste `CATALOG` na 1ª célula
   de cada notebook se seu catálogo não for `act_digital`.
2. Faça upload de `pda-024-icb-SP-2025_08.zip` no Volume
   `<catalog>.bronze.raw` via **Catalog UI**.
3. Execute, em ordem: `01_bronze` → `02_silver` → `03_gold`.
4. As três respostas saem na última célula de `03_gold`; os portões de
   qualidade/reconciliação abortam a execução se algo divergir.

Os `.py` estão em **Databricks source format** — importe-os direto pelo
workspace (Workspace → Import). Os `.sql` rodam em qualquer SQL Editor do
Databricks, bastando ter o ZIP carregado e ajustar o nome do catálogo.
