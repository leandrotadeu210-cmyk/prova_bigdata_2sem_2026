# Evidências da execução no AWS Academy Learner Lab

Coloque aqui **um print por item**, com os nomes abaixo. Os prints devem ser
capturas reais da sessão do Learner Lab. Não use montagem nem imagem gerada.

| # | Arquivo | O que o print precisa mostrar | Comando / tela |
|---|---|---|---|
| 1 | `01-sts-identity.png` | `Arn` com `assumed-role/voclabs/...` (ou `LabRole`) e a data/hora | `date -u; aws sts get-caller-identity` |
| 2 | `02-terraform-apply.png` | `Apply complete! Resources: N added` e os `Outputs` | `date -u; terraform -chdir=aws-lab/infra apply` |
| 3 | `03-s3-raw-escala.png` | listagem de `raw/` com `Total Objects` e `Total Size` do dataset em escala | `aws-lab/scripts/02_enviar_raw.sh` (termina com `aws s3 ls ... --summarize`) |
| 4 | `04-glue-job-succeeded.png` | execução do job em `SUCCEEDED`, com início/fim, workers e tipo | `aws-lab/scripts/03_rodar_job.sh` **ou** console Glue > Jobs > Runs (região `us-east-1` visível) |
| 5 | `05-athena-gold.png` | consulta sobre `receita_por_categoria` com o resultado e "Data scanned" | `aws-lab/scripts/05_consultar_athena.sh` **ou** console do Athena |
| 6 | `06-terraform-destroy.png` | `Destroy complete! Resources: N destroyed` | `date -u; terraform -chdir=aws-lab/infra destroy` |

Opcionais, úteis para a seção 3 de `../nuvem.md`:

| Arquivo | Conteúdo |
|---|---|
| `07-athena-comparacao.png` | saída de `aws-lab/scripts/06_comparar_organizacao.sh` (bytes escaneados e tempos) |
| `08-crawler-tabelas.png` | saída de `aws-lab/scripts/04_rodar_crawler.sh` (tabelas da gold no catálogo) |
| `09-quarentena-contagens.png` | linhas `CONTAGEM` do log do job no CloudWatch |

## Data e hora visíveis

- No terminal, rode `date -u` antes do comando. Os scripts de `aws-lab/scripts/`
  já prefixam cada linha com o horário UTC.
- No console, deixe o relógio do sistema visível ou capture uma coluna de
  horário (ex.: "Start time" do job, "Submitted" do Athena).
- No console, a região **N. Virginia / us-east-1** deve aparecer no canto
  superior direito.

## Mascaramento (antes de versionar)

- **Número da conta (12 dígitos)**: cubra no `Account` e no `Arn` do
  `get-caller-identity`, no ARN da LabRole e em qualquer ARN dos outputs.
  Ex.: `arn:aws:iam::************:role/LabRole`.
- **Chaves e tokens**: `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`,
  `AWS_SESSION_TOKEN` e a tela *AWS Details* não podem aparecer. Não rode
  `env`, `aws configure list` ou `cat ~/.aws/credentials` com a tela sendo
  capturada.
- **`UserId`** do `get-caller-identity` (`AROA...:user...`): mascare a parte antes
  dos dois-pontos.
- Use retângulo opaco. Desfoque leve pode ser revertido.
- Confira o arquivo final ampliado antes do `git add`. Se algo vazou, refaça o
  print e não versione o arquivo antigo, porque o histórico do Git guarda tudo.
