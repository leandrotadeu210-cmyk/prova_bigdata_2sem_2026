# Regras da camada silver

Implementadas em [`job/etl_job.py`](job/etl_job.py) (funções `validar_*`) e
testadas em [`job/test_etl_job.py`](job/test_etl_job.py).

## Como as regras são aplicadas

1. **Tudo é lido como texto.** Os eventos em JSONL são lidos com um esquema
   em que todas as colunas são `string`. Assim um preço `"abc"` ou um `ts`
   `"ontem"` chega intacto à validação em vez de virar nulo silenciosamente na
   leitura. Parquet (produtos, features e eventos quando `--fonte_eventos parquet`)
   é convertido para texto antes das mesmas regras.
2. **Uma linha, um motivo.** As regras são avaliadas na ordem das tabelas
   abaixo e a linha recebe o **primeiro** motivo que se aplica (coluna `motivo`).
   Condição que dá nulo conta como rejeição (nada passa por omissão).
3. **Duplicatas por último, só entre as válidas.** A deduplicação por chave roda
   depois das regras de linha. Assim uma cópia inválida (por exemplo, com `ts`
   em milissegundos) não "rouba" o lugar da cópia válida.
4. **Quarentena** em `quarentena/<tabela>/` (Parquet): colunas originais em
   texto, `motivo`, `data_processamento` (UTC, da execução) e, para eventos,
   `arquivo_origem` e `linha_malformada` (a linha crua quando não é JSON).
5. **Contagens** de lidos, aceitos e rejeitados por motivo vão para o log
   (linhas `CONTAGEM` e `RESUMO`; no Glue, CloudWatch `/aws-glue/jobs/output`).
   O job falha se `lidos != aceitos + rejeitados`.
6. **Idempotência.** Cada execução reprocessa a raw inteira e sobrescreve silver,
   quarentena e gold. Rodar duas vezes dá o mesmo resultado.

Ordem das tabelas: `produtos` primeiro, porque eventos e reviews são validados
contra o catálogo **já validado**.

## Eventos (`silver/eventos/`, particionada por `ano`/`mes`)

| Id | Campo | Condição de rejeição | `motivo` | Justificativa ligada aos dados |
|---|---|---|---|---|
| E01 | linha inteira | a linha do JSONL não é JSON válido | `json_malformado` | JSONL é escrito linha a linha; um arquivo truncado ou concatenado gera linha quebrada. Sem a regra, ela viraria uma linha toda nula e se confundiria com E02. |
| E02 | `event_id` | nulo ou vazio | `event_id_nulo` | É a chave de deduplicação e o vínculo com `features.parquet`. Sem ela não há como deduplicar nem rastrear o evento. |
| E03 | `user_id` | nulo, não inteiro ou `<= 0` | `user_id_invalido` | O estágio `rdd` agrega receita por `user_id` numérico. O gerador só emite inteiros (1000 a 1049). Texto aqui indica erro de origem. |
| E04 | `product_id` | nulo, não inteiro ou `<= 0` | `product_id_invalido` | É a chave do join com produtos que define a categoria da gold. |
| E05 | `event_type` | nulo ou fora de {`view`, `add_to_cart`, `purchase`} (comparação exata, sem normalizar caixa) | `event_type_invalido` | Domínio fechado do gerador e do funil. `PURCHASE` ou `click` não são corrigidos: corrigir caixa esconderia um bug de quem emite, e o estágio `stream` conta o valor exato. |
| E06 | `price` | nulo, não numérico (inclui `NaN`/`Infinity`), `<= 0` ou `> preco_maximo` (padrão **1000,00**) | `preco_invalido` | O catálogo vai de 10,00 a 500,00 e o evento varia ±10% (máximo teórico 550,00). O teto de 1000,00 dá ~80% de folga e pega valores absurdos (ex.: 99.999,99). Preço zero ou negativo distorce a receita. O teto é parâmetro do job (`--preco_maximo`, variável `preco_maximo` no Terraform). |
| E07 | `ts` | nulo, não inteiro ou fora de [2020-01-01, 2100-01-01) em epoch **segundos** | `ts_invalido` | O gerador começa em 2024-01-01 e, com 5 milhões de eventos (1 por minuto), vai até 2033. `ts` em milissegundos (13 dígitos, erro comum) ou 0 cai fora da faixa. Não uso "não pode ser futuro" porque o dataset sintético avança anos à frente. |
| E08 | `product_id` | não existe no catálogo validado | `produto_inexistente` | **Decisão: rejeitar, não manter.** A gold `receita_por_categoria` faz join interno (regra do estágio `sql`). Uma compra sem produto sumiria da receita sem aviso. Na quarentena ela fica visível e contável. O gerador sempre sorteia `product_id` do catálogo, então um órfão é erro de dado, não atraso de cadastro. |
| E09 | `price` x catálogo | `price / price_catalogo` fora de [0,5; 2,0] | `preco_divergente_catalogo` | O gerador aplica ±10% sobre o catálogo. Uma razão de 5x indica preço em centavos ou produto trocado. A faixa larga não rejeita promoções plausíveis. |
| E10 | `event_id` | repetido entre as linhas que passaram em E01 a E09 | `duplicado` | Reenvio (*at-least-once*) duplicaria receita. Fica a cópia de **menor `ts`** (a primeira ocorrência). Empates são decididos por `event_type`, `product_id`, `user_id`, `price` e arquivo de origem, então o resultado não depende da ordem de leitura. |

Tipos na silver: `event_id string`, `user_id bigint`, `product_id bigint`,
`event_type string`, `price decimal(12,2)` (decimal para a soma da gold não
acumular erro de ponto flutuante), `ts bigint`, `event_date date` (UTC, de
`ts`), `ano int`, `mes int` (colunas de partição).

**Particionamento por `ano`/`mes`, não por dia.** Com 1 evento por minuto, 5
milhões de eventos cobrem cerca de 3.470 dias. Partição diária geraria cerca de 3.470
pastas com cerca de 1.440 linhas cada (arquivos de poucos KB, ruins para S3 e
Athena). Por mês são cerca de 115 partições com cerca de 43 mil eventos (1 arquivo
Parquet por partição, gravado com `repartition(ano, mes)`). As consultas
típicas (receita de um mês, de um ano) podam partições.

**Fonte dos eventos.** O gerador grava os mesmos eventos em `events.jsonl` e
`events.parquet`. O job lê **só um** (padrão `jsonl`, parâmetro
`--fonte_eventos`) para não duplicar cada `event_id`. Ele também lê arquivos
extras `events*.jsonl` (ex.: `events_sujos.jsonl` do teste local).

## Produtos (`silver/produtos/`)

| Id | Campo | Condição de rejeição | `motivo` | Justificativa |
|---|---|---|---|---|
| P01 | `product_id` | nulo, não inteiro ou `<= 0` | `product_id_invalido` | Chave do join com eventos e reviews. |
| P02 | `category` | nula ou vazia | `categoria_nula` | É a dimensão de agrupamento da gold. Um produto sem categoria criaria um grupo nulo. |
| P03 | `price` | mesmas condições de E06 | `preco_invalido` | O preço de catálogo é a base da regra E09. |
| P04 | `product_id` | repetido | `duplicado` | Um id duplicado no catálogo multiplicaria eventos no join e inflaria a receita. Fica a primeira cópia em ordem de (`category`, `brand`, `price`, `title`). |

`brand` e `title` podem ser nulos: não entram em nenhuma métrica.
Não fixo o domínio de `category` (5 valores no gerador) porque o catálogo
pode crescer. Uma categoria nova deve aparecer na gold, não na quarentena.

## Reviews (`silver/reviews/`)

| Id | Campo | Condição de rejeição | `motivo` | Justificativa |
|---|---|---|---|---|
| R01 | `review_id` | nulo ou vazio | `review_id_nulo` | Chave da review e do estágio `nlp`. |
| R02 | `product_id` | nulo, não inteiro ou `<= 0` | `product_id_invalido` | Vínculo com o catálogo. |
| R03 | `rating` | nulo ou diferente de um inteiro de 1 a 5 (`4.5`, `0`, `7` são rejeitados) | `rating_invalido` | Escala definida no enunciado. A comparação sentimento x rating depende dela. |
| R04 | `text` | nulo ou só espaços | `texto_nulo` | Sem texto não há tokens nem sentimento. |
| R05 | `product_id` | não existe no catálogo validado | `produto_inexistente` | Mesmo critério de E08. |
| R06 | `review_id` | repetido | `duplicado` | Uma review contada duas vezes enviesaria a distribuição de sentimento. |

## Features (`silver/features/`)

| Id | Campo | Condição de rejeição | `motivo` | Justificativa |
|---|---|---|---|---|
| F01 | `event_id` | nulo ou vazio | `event_id_nulo` | Vínculo com o evento. |
| F02 | `converteu` | diferente de 0 ou 1 | `rotulo_invalido` | Rótulo binário do modelo do estágio `ml`. |
| F03 | `price` | mesmas condições de E06 | `preco_invalido` | Feature de entrada do modelo. |
| F04 | `price_ratio` | nulo, `NaN` ou `<= 0` | `price_ratio_invalido` | É `price / preço de catálogo` e deve ser positivo. |
| F05 | `event_type_idx` | fora de {0, 1, 2} | `event_type_idx_invalido` | Índice do domínio de E05. |
| F06 | `user_bucket` | diferente de um dígito de 0 a 9 | `user_bucket_invalido` | É `user_id % 10`. |
| F07 | `event_id` | repetido | `duplicado` | Um evento repetido pesaria em dobro no treino. |

## Verificação

- `job/test_etl_job.py`: um caso por regra de eventos, mais primeiro motivo
  vence, duplicado mantém menor `ts`, cópia inválida não rouba lugar,
  produtos, reviews e gold em decimal.
- `job/rodar_local.sh`: gera o dataset pequeno, acrescenta
  `events_sujos.jsonl` (20 linhas, ao menos uma por regra E01 a E10) e
  `reviews_sujos.jsonl` (8 linhas), roda o job e confere com
  `job/conferir_local.py` que (a) a quarentena tem exatamente os motivos
  injetados e (b) a `receita_por_categoria` da gold é igual à calculada em
  `Decimal` sobre o `events.parquet` original.
