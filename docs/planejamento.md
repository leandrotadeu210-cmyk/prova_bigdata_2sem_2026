# Planejamento do projeto: plataforma de dados da MercadoFacil

> Documento escrito antes da implementação (primeiro commit de código vem
> depois dele). A seção "Revisão ao fim do projeto" registra o que mudou.

## 1. Problema de negócio

A MercadoFacil é um marketplace que registra cada interação do cliente
(visualização, inclusão no carrinho e compra), mantém um catálogo de produtos
e recebe avaliações em texto. Hoje esses dados estão espalhados em arquivos
JSON Lines, JSON e Parquet, sem um caminho único da origem até a consulta.
A empresa precisa responder, de forma reprodutível e barata:

- quanto cada categoria e cada cliente fatura;
- como está o funil `view → add_to_cart → purchase`;
- o que os clientes dizem dos produtos (sentimento das reviews);
- se é possível prever quais eventos viram compra;

e disponibilizar essas respostas para outras equipes (dashboard e API).

## 2. Objetivos (mensuráveis)

| # | Objetivo | Como medir |
|---|---|---|
| O1 | Os 11 estágios executam via `./run.sh` dentro do container, sem rede | código de saída 0 nos 11 estágios; testes `pytest` verdes |
| O2 | Saídas idênticas ao contrato (schema, ordenação, 2 casas) | testes próprios comparando com valores calculados à mão/independentemente |
| O3 | Pipeline integrado da amostra em menos de 2 minutos no container | tempo medido do estágio `pipeline` |
| O4 | ETL em nuvem processando o dataset em escala (5 milhões de eventos) até `SUCCEEDED` | evidência do Glue Job e consulta no Athena |
| O5 | Silver sem duplicatas por `event_id`, sem `event_type` fora do domínio e sem preço inválido | contagem de rejeitados na `quarentena/` = linhas removidas; teste do job local com registros sujos |
| O6 | Custo estimado de ponta a ponta para 1 TB por base, com fontes | tabela em `aws-lab/nuvem.md` |
| O7 | API responde `/health` em menos de 30 s e atende requisições concorrentes | teste automatizado com várias threads |

## 3. Dados e fontes

Fonte única: `gerar_dados.py` (determinístico, seed 42).

| Base | Formato | Amostra | Escala (padrão) | Chave |
|---|---|---|---|---|
| events | JSONL e Parquet | 60 linhas | 5.000.000 linhas | `event_id` |
| products | JSON (array) e Parquet | 10 | 250.000 | `product_id` |
| reviews | JSONL | 15 | 1.250.000 | `review_id` |
| titles | texto | 10 | 250.000 | (1 por produto) |
| features | Parquet | 60 | 5.000.000 | `event_id` |

Os números de escala vêm das regras do gerador (`volume // 20` produtos e
`volume // 4` reviews). Os dados não têm PII direta, mas `user_id` é um
identificador pessoal pseudonimizado (ver `docs/fundamentos.md`).

## 4. Ferramentas de Big Data (e por que cada uma)

| Ferramenta | Uso | Por quê |
|---|---|---|
| Python 3.10 | orquestração (`run.sh` → CLI), estágios sem requisito de tecnologia | versão exigida; biblioteca padrão cobre CSV/JSON/HTTP |
| MapReduce explícito (map → combine → shuffle/sort → reduce) | `wordcount` | é o paradigma do tema Hadoop; as fases ficam visíveis no código |
| Spark Structured Streaming | `stream` | consome o JSONL como fluxo de micro-lotes com estado acumulado, o mesmo modelo usado com Kafka |
| Modelo de documentos (coleção + pipeline de agregação estilo MongoDB) | `nosql` | cada produto é um documento autocontido; a contagem por categoria é um `$group` |
| Spark RDD | `rdd` | requisito de API de baixo nível (`map`, `filter`, `reduceByKey`, `sortByKey`) |
| Spark SQL | `sql`, job Glue | junção + agregação declarativa; mesmo código roda local e no Glue |
| scikit-learn | `ml` | configuração exigida pelo enunciado |
| `http.server.ThreadingHTTPServer` | `api` | serviço HTTP real e concorrente sem dependência fora de `requirements.txt` |
| Terraform 1.x + provider AWS 5.31.0 | infra | infraestrutura reprodutível e destruível em cada sessão do Learner Lab |
| AWS S3, Glue (job + crawler + catálogo), Athena | nuvem | serviços liberados no Learner Lab; Glue 4.0 = Spark 3.3, compatível com o código local |
| Docker (`python:3.10-slim-bookworm` + OpenJDK 17) | ambiente | ambiente exigido pela correção, sem rede |

## 5. Arquitetura

![Arquitetura](img/arquitetura.png)

Fonte editável: `docs/img/arquitetura.py` (gera o PNG com matplotlib; edite
as caixas e rode o script novamente).

Camadas, da origem ao consumo:

1. **Origem**: `gerar_dados.py` produz os arquivos (amostra local e escala).
2. **Processamento local (container Docker)**: `./run.sh <estagio>` executa
   cada estágio; o estágio `pipeline` encadeia todos e grava
   `pipeline_summary.json`.
3. **Nuvem (AWS Learner Lab, `us-east-1`)**: os arquivos em escala vão sem
   alteração para `s3://<bucket>/raw/`; o Glue Job (PySpark) grava `silver/`
   (Parquet tipado e validado) e `quarentena/` (rejeitados com motivo) e depois
   `gold/` (tabelas de negócio); o crawler cataloga a gold e o Athena consulta.
4. **Consumo**: dashboard (`viz` + gráficos em `docs/img/`), API HTTP local
   (`./run.sh api`) e consultas SQL no Athena.

Decisões de desenho:

- **Mesma lógica local e na nuvem.** As regras de negócio (receita por
  categoria) são as mesmas do estágio `sql` e o job do Glue roda também no
  container sobre volume pequeno; isso permite testar sem AWS.
- **Medalhão (raw/silver/gold).** A raw é imutável (permite reprocessar), a
  silver concentra a qualidade (tipos, duplicatas, domínio) e a gold é pequena
  e pronta para consulta, o que barateia o Athena.
- **A API só lê arquivos prontos.** Ela não recalcula nada: sobe em menos de
  1 s e não precisa de Spark.
- **Tudo que muda por aluno é variável do Terraform** (ARN da LabRole, nome do
  bucket); nada de segredo no repositório.

## 6. Riscos

| Risco | Prob. | Impacto | Mitigação |
|---|---|---|---|
| SCP do Learner Lab bloquear recurso (ex.: `aws_s3_bucket`) | alta | alto | bucket via CloudFormation; testar `plan` cedo |
| Sessão do Lab expirar (4 h) no meio do job | média | médio | rodar primeiro com volume pequeno; `destroy` ao fim de cada sessão |
| Diferença de arredondamento (2 casas) | média | alto | somas em centavos inteiros / `Decimal`; testes com valores calculados à parte |
| Spark exigir rede ou escrever `part-*` | média | alto | `local[*]`, UI desligada, coleta no driver e escrita de arquivo único |
| Quebra de linha CRLF no `run.sh` (desenvolvimento no Windows) | alta | alto | `.gitattributes` com `eol=lf` |
| Custo descontrolado em escala | baixa (Lab) | médio | 2 workers G.1X, timeout no job, `destroy` |

## 7. Cronograma

| Etapa | Entregas | Duração prevista |
|---|---|---|
| 1 | Planejamento, Dockerfile, `run.sh`, CLI | 0,5 dia |
| 2 | Estágios `wordcount`, `stream`, `nosql`, `rdd`, `sql` + testes | 1 dia |
| 3 | Estágios `ml`, `nlp`, `dw`, `viz`, `pipeline`, `api` + testes | 1 dia |
| 4 | Terraform + job Glue + execução local do job | 1 dia |
| 5 | Execução no Learner Lab + evidências | 1 sessão (4 h) |
| 6 | Documentação (fundamentos, modelo dimensional, visualização, análise, decisões, uso de IA) | 1 dia |
| 7 | Revisão do desenho e entrega | 0,5 dia |

## 8. Revisão ao fim do projeto

| Planejado | O que aconteceu | Por quê |
|---|---|---|
| Uma tabela gold além da receita | Três tabelas gold: receita por categoria, funil por categoria e receita diária | O funil explica a receita (tráfego contra conversão) e a série diária alimenta o dashboard sem ler a silver |
| Silver particionada por data | Particionada por `ano`/`mes` | 5M eventos a 1 por minuto cobrem cerca de 9,5 anos: por dia seriam cerca de 3.470 partições de KB |
| Validar tudo no container | Desenvolvimento num ambiente equivalente (Python 3.10 + JDK 17) e validação final no container, sem rede: 11 estágios com código 0, 69 testes passando e job Glue local | O Docker Desktop ficou indisponível durante parte do desenvolvimento; o Structured Streaming não roda no Windows sem `hadoop.dll` |
| Pipeline chamando `run.sh` por estágio | Orquestrador em Python com uma única SparkSession | Evita 3 partidas de JVM; o código dos estágios é o mesmo |
| Diagrama no Excalidraw | Diagrama gerado por código (`docs/img/arquitetura.py`) | Fonte versionável e reprodutível; o desenho final mostra também a quarentena e a API |

O desenho de arquitetura não mudou nas camadas. Foram acrescentadas a
`quarentena/` e as três tabelas gold.
