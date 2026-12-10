# Nuvem (AWS Academy Learner Lab): ingestão, ETL e consulta

Pipeline: `gerar_dados.py` gera os arquivos, que vão sem alteração para
`s3://<bucket>/raw/`. O Glue Job (`job/etl_job.py`) grava `silver/` (Parquet
validado) e `quarentena/` (rejeitados com motivo), depois `gold/` (Parquet).
O crawler cataloga a gold no Glue Data Catalog e o Athena a consulta.

| Camada | Local | Conteúdo | Propósito |
|---|---|---|---|
| raw | `s3://<bucket>/raw/` | arquivos do gerador, byte a byte | Fonte imutável. Permite reprocessar tudo se uma regra mudar. |
| silver | `s3://<bucket>/silver/<tabela>/` | Parquet tipado e validado; `eventos` particionada por `ano`/`mes` | Base confiável e barata de ler para qualquer consumo analítico. |
| quarentena | `s3://<bucket>/quarentena/<tabela>/` | rejeitados + `motivo` + `data_processamento` | Nada some em silêncio. Dá para auditar e corrigir na origem. |
| gold | `s3://<bucket>/gold/<tabela>/` | `receita_por_categoria`, `funil_por_categoria`, `receita_diaria` | Respostas de negócio prontas, pequenas e catalogadas para o Athena. |

Arquivos:

| Caminho | O que é |
|---|---|
| `infra/` | Terraform (provider `hashicorp/aws` 5.31.0): stack CloudFormation com o bucket, esvaziamento no destroy, script no S3, banco do catálogo, job Glue 4.0 e crawler. |
| `job/etl_job.py` | Job PySpark. O mesmo arquivo roda no Glue e localmente. |
| `job/test_etl_job.py` | Testes das regras da silver e da gold. |
| `job/rodar_local.sh` | Execução local com volume pequeno, registros sujos e conferência. |
| `scripts/` | Envio da raw, execução do job, crawler, Athena e comparativo de organização física. |
| `REGRAS_SILVER.md` | Cada regra de validação e sua justificativa. |
| `evidencias/` | Prints da execução no Learner Lab (ver `evidencias/README.md`). |

---

## 1. Reprodução

Pré-requisitos na máquina: Python 3.10 com `requirements.txt`, Terraform
>= 1.5, **AWS CLI v2** (os scripts e o esvaziamento do bucket no `destroy` a
usam) e Bash (Linux/macOS, WSL ou Git Bash).

Todos os comandos rodam a partir da **raiz do repositório**.

```bash
# 0. Validação sem AWS (é o que a nota base da Parte B checa)
terraform -chdir=aws-lab/infra fmt -check -recursive
terraform -chdir=aws-lab/infra init -backend=false
terraform -chdir=aws-lab/infra validate
aws-lab/job/rodar_local.sh                      # job local sobre 20 mil eventos
python -m pytest aws-lab/job/test_etl_job.py -q # regras da silver/gold

# 1. Credenciais da sessão (Learner Lab > AWS Details > Show > AWS CLI).
#    Cole em ~/.aws/credentials (perfil default) ou exporte as 3 variáveis:
export AWS_ACCESS_KEY_ID=...  AWS_SECRET_ACCESS_KEY=...  AWS_SESSION_TOKEN=...
export AWS_DEFAULT_REGION=us-east-1
date -u; aws sts get-caller-identity            # evidência 1

# 2. Variáveis do Terraform (arquivo NÃO versionado)
cp aws-lab/infra/terraform.tfvars.example aws-lab/infra/terraform.tfvars
#    edite lab_role_arn (aws iam get-role --role-name LabRole --query Role.Arn --output text)
#    e bucket_name (único no mundo, ex.: mercadofacil-<ra>-lab)

# 3. Infra
terraform -chdir=aws-lab/infra init
terraform -chdir=aws-lab/infra plan
date -u; terraform -chdir=aws-lab/infra apply   # evidência 2

# 4. Primeiro um volume pequeno, para validar o fluxo inteiro rápido
aws-lab/scripts/01_gerar_dados.sh 200000
aws-lab/scripts/02_enviar_raw.sh
aws-lab/scripts/03_rodar_job.sh
aws-lab/scripts/04_rodar_crawler.sh
aws-lab/scripts/05_consultar_athena.sh

# 5. Volume completo (5 milhões de eventos, padrão do gerador)
aws-lab/scripts/01_gerar_dados.sh
aws-lab/scripts/02_enviar_raw.sh                # evidência 3 (s3 ls --summarize)
aws-lab/scripts/03_rodar_job.sh                 # evidência 4 (SUCCEEDED)
aws-lab/scripts/04_rodar_crawler.sh
aws-lab/scripts/05_consultar_athena.sh          # evidência 5
aws-lab/scripts/06_comparar_organizacao.sh 2024 3   # seção 3 deste documento

# 6. Fim da sessão (sempre, não só no final do trabalho)
date -u; terraform -chdir=aws-lab/infra destroy # evidência 6
```

O que o `destroy` faz, na ordem:

1. Apaga o objeto do script, o job, o crawler e o banco do catálogo, junto
   com as tabelas criadas pelo crawler e pelo script 06.
2. O `terraform_data.esvaziar_bucket` roda `aws s3 rm s3://<bucket> --recursive`.
   Isso apaga raw, silver, gold, quarentena, resultados do Athena e as tabelas de comparação.
3. Apaga o stack CloudFormation e, com ele, o bucket já vazio.

Se o passo 2 falhar (AWS CLI ausente ou credencial expirada), o stack fica em
`DELETE_FAILED`. Nesse caso, renove as credenciais, rode
`aws s3 rm s3://<bucket> --recursive` e repita o `destroy`.

Se a sessão expirar no meio do trabalho, renove as credenciais. O estado do
Terraform é local (`terraform.tfstate`, fora do Git) e continua válido. Basta
repetir o comando que falhou.

### 1.1 Execução local registrada (sem AWS)

Rodada em 2026-12-07 com `aws-lab/job/rodar_local.sh` (volume 20.000, seed 42),
Python 3.10, PySpark 3.5.1 e JDK 17, no Windows. No Windows o Spark precisa de
`HADOOP_HOME` com `winutils.exe`/`hadoop.dll` para gravar em disco. No container
Linux isso não é necessário. Contagens do log (`CONTAGEM`):

| Tabela | Lidos | Aceitos | Rejeitados por motivo |
|---|---|---|---|
| produtos | 1.000 | 1.000 | - |
| eventos | 20.020 | 20.000 | `preco_invalido` 5, `ts_invalido` 4, `event_type_invalido` 3, `duplicado` 2, `event_id_nulo` 1, `json_malformado` 1, `preco_divergente_catalogo` 1, `product_id_invalido` 1, `produto_inexistente` 1, `user_id_invalido` 1 |
| reviews | 5.008 | 5.000 | `rating_invalido` 3, `texto_nulo` 2, `duplicado` 1, `produto_inexistente` 1, `review_id_nulo` 1 |
| features | 20.000 | 20.000 | - |

Gold `receita_por_categoria`, idêntica, centavo a centavo, à soma em `Decimal`
feita pelo `conferir_local.py` sobre o `events.parquet` original:

| category | revenue |
|---|---|
| casa | 91298.55 |
| eletronicos | 92897.71 |
| esporte | 95531.10 |
| livros | 99081.99 |
| moda | 107189.71 |

Os 20 eventos e 8 reviews sujos injetados foram todos para a quarentena com o
motivo esperado. Os 20.000 eventos do gerador chegaram inteiros à silver.
`funil_por_categoria` tem 5 linhas e `receita_diaria` 14 dias.

### 1.2 Execução local no container da prova (sem rede)

Também rodei na imagem do `Dockerfile` da raiz (Python 3.10 + JDK 17), com
200 mil eventos:

```bash
docker build -t mercadofacil-prova .
docker run --rm --network none -e VOLUME=200000 mercadofacil-prova bash aws-lab/job/rodar_local.sh
```

Resultado em 2026-12-08:

- **Tempo:** o job levou **64 s**, contando a partida do Spark.
- **Eventos:** 200.020 lidos, 200.000 aceitos e 20 rejeitados, com os mesmos
  motivos da tabela da seção 1.1.
- **Reviews:** 50.008 lidas, 50.000 aceitas e 8 rejeitadas.
- **Produtos e features:** 10.000 produtos e 200.000 features, todos aceitos.
- **Gold:** `receita_por_categoria` tem 5 linhas, `funil_por_categoria` 5 e
  `receita_diaria` 139 dias.
- **Conferência:** o `conferir_local.py` terminou com "todas as checagens passaram".

Receita por categoria, igual centavo a centavo à soma em `Decimal`:

| category | revenue | taxa view→compra |
|---|---:|---:|
| casa | 993299.51 | 16,35% |
| eletronicos | 1044790.89 | 16,83% |
| esporte | 1004463.98 | 16,42% |
| livros | 1009828.95 | 16,60% |
| moda | 992072.50 | 16,58% |

---

## 2. Custo e dimensionamento

### 2.1 Tipo e número de workers do Glue Job

**Escolha para o lab: `G.1X` × 2 workers** (`glue_workers = 2`, variável).

- `G.1X` = 1 DPU = 4 vCPU e 16 GB de memória. É o menor tipo para Spark
  (`glueetl`) no Glue 4.0. `G.025X` só existe para jobs de streaming.
- 2 workers é o mínimo do Glue 4.0 (1 driver e 1 executor). O dataset completo do
  lab cabe na memória de um executor de 16 GB. Medido localmente com
  `gerar_dados.py --modo escala --seed 42`: `events.jsonl` tem 624 MiB
  (5.000.000 linhas, ~131 bytes por evento), `reviews.jsonl` 143 MiB, `features.parquet`
  46 MiB e `products.parquet` 2,3 MiB, ~0,98 GB no total com os dois formatos de cada base. A etapa mais
  pesada é a deduplicação por `event_id` (janela com *shuffle* de todos os
  eventos). Com ~5 milhões de linhas e ~100 bytes por linha, isso dá ~0,5 GB de
  shuffle, sem *spill* relevante.
- **Por que não mais workers no lab:** cada execução cobra pelo menos 1 minuto
  e o tempo de partida do Glue (~1 a 2 min) não diminui com mais workers. Com
  poucos GB, mais executores ficariam ociosos e o custo em DPU-hora subiria
  sem ganho de tempo. O Learner Lab também limita a capacidade simultânea.
- Para o cenário de 1 TB por base (abaixo): **`G.2X` × 10 workers** (20 DPU),
  ou `G.1X` × 20. O custo por DPU-hora é o mesmo. O `G.2X` dá 32 GB por executor
  e reduz *spill* no shuffle da deduplicação. Também vale ligar o *auto scaling*
  do Glue (`--enable-auto-scaling`) para não pagar workers ociosos nas etapas
  pequenas (produtos, gold).

Tempo medido (preencher após a execução no Lab):

| Execução | Volume raw | Workers | Tempo do job (`ExecutionTime`) | DPU-hora |
|---|---|---|---|---|
| local (`rodar_local.sh`, Windows, Spark 3.5.1 `local[*]`, JDK 17), 2026-12-07 | 20 mil eventos + 20 sujos (2,5 MB de `events.jsonl`) | - | **83 s** (do início ao fim do processo, incluindo a partida do Spark). Silver de eventos: 341 KB (13,5% do JSONL) | - |
| Glue, volume pequeno | 200 mil eventos | G.1X × 2 | não executado no Lab (o volume completo foi direto) | - |
| Glue 4.0, volume completo, 2026-12-09 | 5 milhões de eventos (938,4 MiB em 7 arquivos) | G.1X × 2 | **310 s** (`SUCCEEDED`, 20:55:30 a 21:00:48 BRT) | 310 / 3600 × 2 × 1 = **0,17 DPU-hora** (≈ US$ 0,08 a US$ 0,44/DPU-hora) |

DPU-hora = `ExecutionTime (s) / 3600 × workers × DPU por worker`.

### 2.2 Preços unitários usados (us-east-1)

| Item | Preço | Fonte |
|---|---|---|
| S3 Standard, armazenamento (primeiros 50 TB) | US$ 0,023 / GB-mês | https://aws.amazon.com/s3/pricing/ |
| S3 Standard-IA / Glacier Instant Retrieval | US$ 0,0125 / US$ 0,004 por GB-mês | https://aws.amazon.com/s3/pricing/ |
| S3 PUT, COPY, POST, LIST | US$ 0,005 / 1.000 requisições | https://aws.amazon.com/s3/pricing/ |
| S3 GET e demais | US$ 0,0004 / 1.000 requisições | https://aws.amazon.com/s3/pricing/ |
| Glue job Spark (padrão) | US$ 0,44 / DPU-hora, cobrado por segundo, mínimo 1 min | https://aws.amazon.com/glue/pricing/ |
| Glue job Spark, *Flex execution* | US$ 0,29 / DPU-hora | https://aws.amazon.com/glue/pricing/ |
| Glue crawler | US$ 0,44 / DPU-hora, cobrado por segundo, mínimo 10 min por execução | https://aws.amazon.com/glue/pricing/ |
| Glue Data Catalog | 1º milhão de objetos e 1º milhão de requisições/mês grátis; depois US$ 1 / 100 mil objetos e US$ 1 / milhão de requisições | https://aws.amazon.com/glue/pricing/ |
| Athena (SQL) | US$ 5,00 / TB escaneado, mínimo 10 MB por consulta | https://aws.amazon.com/athena/pricing/ |
| CloudWatch Logs (ingestão) | US$ 0,50 / GB | https://aws.amazon.com/cloudwatch/pricing/ |
| Transferência para dentro do S3 / entre serviços na mesma região | US$ 0 | https://aws.amazon.com/s3/pricing/ |

**Data de consulta: _conferir antes da entrega_.** Os valores acima são os
preços públicos de us-east-1 que conhecemos. Eles **não foram verificados
online** durante a escrita deste documento. Abra cada URL, confirme o valor e
anote aqui a data (AAAA-MM-DD). No Learner Lab o custo real é abstraído, então
a estimativa é teórica.

### 2.3 Premissas do cenário "1 TB por base"

| # | Premissa | Valor |
|---|---|---|
| P1 | Volume raw | eventos 1 TB (JSONL) + produtos 1 TB + reviews 1 TB (JSONL) + features 1 TB (Parquet) = **4 TB = 4.096 GB** |
| P2 | Frequência | o job atual reprocessa **toda** a raw: **1 execução por dia** (30/mês). O crawler roda 1 vez após cada job. |
| P3 | Vazão do Glue | **100 GB de raw por DPU-hora** (inclui leitura de JSON, validação, *shuffle* da deduplicação e escrita Parquet). Substituir pela medição real: `vazão = GB da raw / DPU-hora` da execução completa no Lab (tabela 2.1). |
| P4 | Tamanho da silver | JSONL para Parquet/Snappy reduz eventos e reviews a **~15%**. Medido no dataset em escala do gerador: `events.parquet` / `events.jsonl` = 84,5 / 623,7 MiB = **13,5%**; `products.parquet` / `products.json` = 7%. Colunas repetitivas ajudam: `event_type` com 3 valores, 5 categorias, textos de 9 frases. Produtos e features já são Parquet: ~100%. Silver ≈ 150 + 1.024 + 150 + 1.024 ≈ **2.350 GB**. Medir com `aws s3 ls --summarize` em `silver/` e corrigir. |
| P5 | Gold e quarentena | poucos MB (dezenas a milhares de linhas): desprezível. |
| P6 | Retenção | raw, silver e gold mantidas o mês inteiro em S3 Standard. `athena-results/` expira em 7 dias e `tmp/` em 3 (já configurado no bucket). |
| P7 | Consultas | 1.000 consultas/dia na gold (dashboard/API), cada uma abaixo do mínimo de 10 MB. 20 consultas analíticas/dia na silver de eventos, cada uma escaneando **~10 GB** (1 mês de partição, só as colunas usadas). |
| P8 | Requisições S3 | upload com partes de 8 MB (padrão da AWS CLI). O Glue lê ~1 GET por 32 MB e grava ~1 PUT por 16 MB. |

### 2.4 Conta

**Carga inicial (uma vez)**

| Item | Conta | US$ |
|---|---|---|
| Upload da raw (PUT) | 4.096 GB / 8 MB = 524.288 PUTs × 0,005 / 1.000 | 2,62 |

**Por execução do pipeline**

| Item | Conta | US$ |
|---|---|---|
| Glue job | 4.096 GB / 100 GB por DPU-h = 40,96 DPU-h × 0,44 | **18,02** |
| (tempo de parede) | 40,96 DPU-h / 20 DPU (G.2X × 10) ≈ 2 h 03 min | - |
| S3 GET (leitura da raw) | 4.096 GB / 32 MB = 131.072 GETs × 0,0004 / 1.000 | 0,05 |
| S3 PUT (escrita da silver) | 2.350 GB / 16 MB = 150.400 PUTs × 0,005 / 1.000 | 0,75 |
| Crawler da gold | mínimo 10 min × 1 DPU = 0,167 DPU-h × 0,44 | 0,07 |
| **Subtotal por execução** | | **18,89** |

**Mensal (30 execuções)**

| Componente | Conta | US$/mês | % |
|---|---|---|---|
| Glue job | 18,02 × 30 | 540,60 | 72,4% |
| S3 armazenamento raw | 4.096 GB × 0,023 | 94,21 | 12,6% |
| S3 armazenamento silver | 2.350 GB × 0,023 | 54,05 | 7,2% |
| Athena, consultas na silver | 20 × 10 GB × 30 = 6.000 GB = 5,86 TB × 5 | 29,30 | 3,9% |
| S3 requisições do job | (0,05 + 0,75) × 30 | 24,00 | 3,2% |
| Crawler | 0,07 × 30 | 2,20 | 0,3% |
| Athena, consultas na gold | 1.000 × 10 MB × 30 = 300 GB = 0,29 TB × 5 | 1,46 | 0,2% |
| CloudWatch Logs | ~50 MB por execução × 30 = 1,5 GB × 0,50 | 0,75 | 0,1% |
| Glue Data Catalog | < 1 milhão de objetos e de requisições (gold: 3 tabelas; partições por *projection*) | 0,00 | 0% |
| **Total mensal** | 540,60 + 94,21 + 54,05 + 29,30 + 24,00 + 2,20 + 1,46 + 0,75 | **746,57** | 100% |

A carga inicial (US$ 2,62) fica fora do total mensal.

### 2.5 O que domina e como reduzir

O **Glue job (~72%)** domina porque o desenho atual é *full reprocess*: todo dia
relê os 4 TB para produzir uma silver quase igual à do dia anterior. O
armazenamento vem em segundo (~20%), e mais da metade dele é a raw.

| Mudança | Efeito estimado |
|---|---|
| **Processamento incremental**: o gerador/origem grava a raw particionada por data de chegada (`raw/eventos/dt=AAAA-MM-DD/`) e o job lê só a partição nova. Usar *job bookmarks* ou passar `--dt`. A deduplicação passa a consultar só a janela recente da silver. | Se o incremento diário for ~1/30 da base, o Glue cai de 40,96 para ~1,4 DPU-h por dia (~US$ 18/mês), **-US$ 520/mês** |
| **Flex execution** para o lote diário (não tem SLA de minutos) | 0,44 para 0,29 por DPU-h: -34% no que sobrar de Glue |
| **Ler `events.parquet` em vez de `events.jsonl`** (`fonte_eventos = "parquet"`) e não enviar os dois formatos para a raw | menos parsing de JSON (vazão maior) e menos 1 cópia dos eventos no S3 |
| **Ciclo de vida da raw**: Standard-IA após 30 dias, Glacier Instant Retrieval após 90 | raw de 0,023 para 0,004 por GB-mês: até **-US$ 77/mês** em regime |
| Consultas sempre com filtro de partição (`ano`, `mes`) e só nas colunas necessárias, nunca na raw JSON | ver seção 3: escanear o JSON inteiro custaria 1 TB × 5 = US$ 5 **por consulta** |
| Crawler só quando o esquema da gold muda (as tabelas já existem), ou DDL fixo no Terraform | -US$ 2/mês (pequeno) |

Com incremental, Flex e ciclo de vida, o total fica na faixa de **US$ 150 a
200/mês**, e o armazenamento passa a dominar.

---

## 3. Organização física dos dados

**Tabela comparada:** eventos da silver (mesmo conteúdo e mesmas linhas), em
três organizações criadas pelo `scripts/06_comparar_organizacao.sh`:

| Versão | Formato | Partição | Como é criada |
|---|---|---|---|
| A `eventos_json` | JSON (texto, uma linha por registro), GZIP (padrão do CTAS do Athena) | nenhuma | CTAS do Athena a partir da C |
| B `eventos_parquet_plano` | Parquet + Snappy | nenhuma | CTAS do Athena a partir da C |
| C `eventos_silver` | Parquet + Snappy | `ano`/`mes` (Hive, com *partition projection*) | saída do Glue Job |

A comparação pedida é **A (texto, sem partição) x C (colunar, particionada)**.
A versão B separa quanto do ganho vem do formato e quanto vem da partição.

Consultas (idênticas nas três):

```sql
-- Q1: receita de um mês (filtro na coluna de partição)
SELECT SUM(price) AS receita, COUNT(*) AS compras
FROM <tabela> WHERE event_type = 'purchase' AND ano = 2024 AND mes = 3;

-- Q2: tabela inteira, 2 colunas
SELECT event_type, COUNT(*) AS qtd, SUM(price) AS receita
FROM <tabela> GROUP BY event_type ORDER BY event_type;
```

**Resultados (preencher com os números do Athena):** volume completo, 5 milhões
de eventos. Use a mediana de 3 execuções. Bytes = `DataScannedInBytes`, tempo =
`EngineExecutionTimeInMillis`.

| Versão | Tamanho no S3 | Q1 bytes escaneados | Q1 tempo (ms) | Q2 bytes escaneados | Q2 tempo (ms) |
|---|---|---|---|---|---|
| A JSON (GZIP) sem partição | 87,6 MiB | 91.844.424 (87,6 MiB) | 13.746 | 91.844.424 (87,6 MiB) | 14.866 |
| B Parquet sem partição | 93,9 MiB | 22.261.218 (21,2 MiB) | 1.403 | 22.254.775 (21,2 MiB) | 1.059 |
| C Parquet particionado | 94,5 MiB | 200.871 (196 KiB) | 487 | 22.499.065 (21,5 MiB) | 1.912 |

Medido em 2026-12-10 (00:06 a 00:10 UTC), Athena engine v3, workgroup `primary`,
3 execuções por consulta (tempos individuais no print `aws-lab/evidencias/07-athena-comparacao.png`
e no log do script). Resultado das consultas igual nas três versões: Q1 = 4.416
compras, receita 1.142.122,57; Q2 = 3.002.011 views, 1.497.651 add_to_cart,
500.338 purchases.

**Leitura dos números medidos:**

- **A x C, Q1 (pedido do enunciado):** 91,8 MB contra 0,2 MB escaneados, ou
  seja, **~457 vezes menos bytes** (e custo) e **~28 vezes menos tempo**
  (13,7 s contra 0,49 s).
- **Formato (A para B):** na Q2 o Parquet escaneou 4,1 vezes menos bytes e foi
  14 vezes mais rápido, mesmo com os arquivos ocupando quase o mesmo espaço
  (o JSON saiu com GZIP). O ganho vem de ler só as colunas usadas e de não
  precisar *parsear* texto.
- **Partição (B para C):** na Q1 a partição cortou os bytes de 22,3 MB para
  0,2 MB (~111 vezes, perto do ~1/115 esperado). Na Q2, sem filtro, B e C
  escanearam praticamente o mesmo volume, como previsto.

**Por que a diferença ocorre (o que esperar e conferir nos números):**

1. **Formato colunar (A para B).** No JSON cada linha repete os nomes das 9
   chaves e os números como texto. O Athena precisa ler e *parsear* o arquivo
   inteiro mesmo que a consulta use 3 colunas. O Parquet guarda cada coluna em
   blocos separados e o Athena lê só `event_type`, `price`, `ano` e `mes`. Além
   disso, colunas repetitivas comprimem muito: `event_type` tem 3 valores e vira
   dicionário com poucos bits por linha. Por isso a Q2 deve escanear uma fração
   pequena dos bytes do JSON.
2. **Particionamento (B para C).** Na Q1 o filtro `ano = 2024 AND mes = 3` é
   resolvido **antes da leitura**: o Athena só lista e lê a pasta
   `ano=2024/mes=3/` (~1/115 dos dados no volume completo). Sem partição (B), o
   Parquet ainda ajuda com estatísticas min/max por *row group*, mas precisa
   abrir os rodapés de todos os arquivos. Na Q2, sem filtro, B e C devem ficar
   próximos: partição só ajuda quando a consulta filtra pela coluna de partição.
3. **Custo.** O Athena cobra por byte escaneado, então a razão de bytes A/C é
   também a razão de custo. No cenário de 1 TB de eventos, uma Q1 no JSON
   custaria ~US$ 5. No Parquet particionado, algo na casa de centavos.
4. **Tempo.** O tempo cai menos que os bytes. Há custo fixo de planejamento e
   fila (~centenas de ms), e com poucos MB o Athena termina rápido nas três
   versões. A diferença de tempo fica clara no volume completo, não no pequeno.

Trade-off: partição demais (por dia, aqui ~3.470 pastas de poucos KB) pioraria
a situação, com mais requisições LIST/GET e arquivos pequenos. Por isso a
silver é particionada por mês (ver `REGRAS_SILVER.md`).

---

## 4. IAM de menor privilégio

No Lab tudo roda com a `LabRole`, que é ampla e não pode ser alterada.
Em produção, o job e o crawler teriam uma role própria (*trust policy* para
`glue.amazonaws.com`), com só o que o pipeline usa. **Nada disto é criado no
Lab.** Abaixo, `BUCKET`, `CONTA` e `DB` são marcadores.

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "ListarSoPrefixosDoPipeline",
      "Effect": "Allow",
      "Action": "s3:ListBucket",
      "Resource": "arn:aws:s3:::BUCKET",
      "Condition": {
        "StringLike": {
          "s3:prefix": ["raw/*", "silver/*", "gold/*", "quarentena/*", "scripts/*", "tmp/glue/*"]
        }
      }
    },
    {
      "Sid": "LerRawEScript",
      "Effect": "Allow",
      "Action": "s3:GetObject",
      "Resource": ["arn:aws:s3:::BUCKET/raw/*", "arn:aws:s3:::BUCKET/scripts/etl_job.py"]
    },
    {
      "Sid": "EscreverCamadasDerivadas",
      "Effect": "Allow",
      "Action": ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"],
      "Resource": [
        "arn:aws:s3:::BUCKET/silver/*",
        "arn:aws:s3:::BUCKET/gold/*",
        "arn:aws:s3:::BUCKET/quarentena/*",
        "arn:aws:s3:::BUCKET/tmp/glue/*"
      ]
    },
    {
      "Sid": "CatalogoSoDoBancoDoPipeline",
      "Effect": "Allow",
      "Action": [
        "glue:GetDatabase",
        "glue:GetTable", "glue:GetTables",
        "glue:CreateTable", "glue:UpdateTable",
        "glue:GetPartition", "glue:GetPartitions",
        "glue:BatchCreatePartition", "glue:BatchGetPartition"
      ],
      "Resource": [
        "arn:aws:glue:us-east-1:CONTA:catalog",
        "arn:aws:glue:us-east-1:CONTA:database/DB",
        "arn:aws:glue:us-east-1:CONTA:table/DB/*"
      ]
    },
    {
      "Sid": "LogsDoGlue",
      "Effect": "Allow",
      "Action": ["logs:CreateLogGroup", "logs:CreateLogStream", "logs:PutLogEvents"],
      "Resource": [
        "arn:aws:logs:us-east-1:CONTA:log-group:/aws-glue/*",
        "arn:aws:logs:us-east-1:CONTA:log-group:/aws-glue/*:log-stream:*"
      ]
    },
    {
      "Sid": "MetricasDoJob",
      "Effect": "Allow",
      "Action": "cloudwatch:PutMetricData",
      "Resource": "*",
      "Condition": { "StringEquals": { "cloudwatch:namespace": "Glue" } }
    }
  ]
}
```

Notas:

- **raw é só leitura** para o job. Nenhum `PutObject`/`DeleteObject` em `raw/*`,
  então um bug no ETL não corrompe a fonte. `DeleteObject` nas camadas
  derivadas é necessário porque o Spark sobrescreve (`mode("overwrite")`).
- O **crawler** precisaria de outra role ainda menor: `s3:GetObject` e
  `s3:ListBucket` só em `gold/*`, as ações de catálogo acima (mais
  `glue:DeleteTable` por causa do `DELETE_FROM_DATABASE`) e os mesmos logs.
- `cloudwatch:PutMetricData` não aceita restrição por recurso. A condição de
  *namespace* limita o uso às métricas do Glue (`--enable-metrics`).
- Quem **opera** o pipeline (pessoa ou CI) teria outra role, com
  `glue:StartJobRun`/`GetJobRun` no ARN do job, `glue:StartCrawler`, `athena:*`
  no *workgroup* do projeto, leitura de `gold/` e escrita em `athena-results/`.
  `iam:PassRole` ficaria restrito à role do job.
- Com SSE-KMS (em vez de SSE-S3) seria preciso também `kms:Decrypt` e
  `kms:GenerateDataKey` na chave do bucket.

---

## Restrições do Learner Lab contornadas

| Restrição | Contorno | Onde |
|---|---|---|
| `aws_s3_bucket` (API `s3:CreateBucket` via Terraform) bloqueado por SCP | O bucket é um recurso `AWS::S3::Bucket` dentro de um `aws_cloudformation_stack`. O CloudFormation cria o bucket com bloqueio total de acesso público, SSE-S3 (AES256), `BucketOwnerEnforced` e ciclo de vida. O Terraform lê o nome pelos `outputs` do stack. | `infra/main.tf` |
| CloudFormation não apaga bucket com objetos | `terraform_data.esvaziar_bucket` tem um *provisioner* `local-exec` com `when = destroy` que roda `aws s3 rm --recursive`. Como depende do stack, o Terraform o destrói **antes** do stack. Exige a AWS CLI na máquina. | `infra/main.tf` |
| Não é permitido criar roles/policies IAM | Job e crawler usam a `LabRole` existente, recebida por ARN em `var.lab_role_arn`. Nenhum `aws_iam_*` no código. A política mínima fica só documentada (seção 4). | `infra/variables.tf` |
| Credenciais temporárias que expiram (~4 h) | Nada de credenciais no código. O provider lê do ambiente. O estado é local e sobrevive à troca de credenciais. `terraform destroy` ao fim de cada sessão. | `infra/versions.tf` |
| Só `us-east-1` | `var.region` tem `validation` que recusa outra região. | `infra/variables.tf` |
| Tempo e capacidade limitados | Workers padrão no mínimo (2 × G.1X), timeout de 30 min, `max_retries = 0`, 1 execução concorrente. Primeiro volume pequeno, depois o completo. | `infra/main.tf` |
| Sem `aws_athena_workgroup` próprio (evita outra permissão) | Os scripts usam o workgroup `primary` com `OutputLocation` explícito em `s3://<bucket>/athena-results/`. | `scripts/comum.sh` |

---

## Bônus (proposta, não implementada)

Se o *AWS Details* do Lab listar o **Step Functions** como ativo, ele poderia
orquestrar `StartJobRun`, a espera, `StartCrawler` e uma consulta de verificação no
Athena, com *retry* e alarme em falha. Hoje essa sequência está nos scripts
03 a 05. O ganho seria uma execução agendável e com histórico visual de cada
etapa. Isso **não foi implementado nem testado**. Só deve ser adicionado se o
serviço estiver liberado no Lab e houver evidência da execução.
