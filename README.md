# Prova Final de Big Data: plataforma de dados da MercadoFacil



Você é o engenheiro/cientista de dados da **MercadoFacil**, um marketplace de
e-commerce. Esta prova cobre o conteúdo da disciplina e pede que você
construa, **do zero**, um pipeline de dados ponta a ponta: da concepção do
projeto até o processamento em escala na AWS.

**Esta pasta contém apenas os dados e o enunciado.** Não há código-esqueleto,
solução de referência, testes nem gabaritos. Organização de pastas, nomes de
módulos e bibliotecas internas são decisão sua, desde que você respeite a
**Interface de Execução** (seção 3) e o **Contrato de cada tarefa** (seção 4).

> A correção da parte de código é automática, feita pelo professor com uma
> suíte de testes **que você não recebe**. Ela executa o seu `./run.sh` sobre a
> amostra e compara a saída, valor a valor, com o resultado esperado. Siga as
> regras de cada tarefa à risca: schema, ordenação e casas decimais contam.

---



## 1. O que é fornecido

```
./
├── README.md          # este enunciado
├── gerar_dados.py     # gerador determinístico dos dados (amostra e escala)
├── data/amostra/      # amostra pequena já gerada (seed 42)
├── requirements.txt   # versões que o seu ambiente deve usar
├── docs/DECISOES.md   # template do registro de decisões técnicas (preencha)
├── entrega/           # onde você entrega o link do seu fork (seção 6)
└── aws-lab/.gitignore # protege tfvars, estado do Terraform e credenciais
```

### Dados

Gere (ou regenere) a amostra antes de começar. A correção usa exatamente estes bytes:

```bash
python gerar_dados.py --modo amostra --seed 42 --saida data/amostra
```

Para a parte de nuvem gere o dataset em escala (5 milhões de eventos
por padrão; use `--volume` e `--formatos` para ajustar):

```bash
python gerar_dados.py --modo escala --seed 42 --saida aws-lab/data/escala
python gerar_dados.py --help
```

| Arquivo | Formato | Campos |
|---|---|---|
| `events.jsonl` / `events.parquet` | 1 evento por linha / Parquet | `event_id`, `user_id`, `product_id`, `event_type` (`view`, `add_to_cart`, `purchase`), `price`, `ts` (epoch em segundos) |
| `products.json` / `products.parquet` | array JSON / Parquet | `product_id`, `category`, `brand`, `price`, `title` |
| `reviews.jsonl` | 1 review por linha | `review_id`, `product_id`, `rating` (1 a 5), `text` |
| `titles.txt` | 1 título de produto por linha | texto livre |
| `features.parquet` | Parquet, 1 linha por evento | `event_id`, `price`, `price_ratio`, `event_type_idx`, `user_bucket`, `converteu` (1 se o evento é `purchase`) |

---

## 2. O que você deve construir

O trabalho tem três partes, todas no **seu fork** deste repositório:

| Parte | O que é | Como é avaliada |
|---|---|---|
| **A. Código** | 11 estágios executáveis via `./run.sh` (um por tema da disciplina, o pipeline integrado e a API local) | Suíte automática do professor, sobre a amostra |
| **B. Nuvem** | Infra Terraform + Glue Job processando o dataset em escala | Professor, pelo código e pelas evidências |
| **C. Documentação** | Documentos de fundamentos, modelo dimensional, visualização, planejamento, nuvem e análise | Professor |

`Nota final = A × 0,40 + B × 0,35 + C × 0,25` (cada parte e a nota final de 0 a 10). Os
critérios de B e C estão na seção 5.

Estrutura mínima esperada (o restante é livre):

```
./
├── run.sh                         # Interface de Execução (seção 3)
├── <seu código>                   # src/, pacote Python, o que preferir
├── tests/                         # seus próprios testes (recomendado)
├── docs/
│   ├── fundamentos.md
│   ├── modelo-dimensional.md
│   ├── visualizacao.md     # + imagens em docs/img/
│   ├── planejamento.md     # + docs/img/arquitetura.png
│   ├── analise.md
│   ├── api.md                     # contrato e uso da API
│   ├── DECISOES.md                # escolhas técnicas justificadas
│   ├── USO_DE_IA.md               # relatório de uso de IA
│   └── ia/                        # registros das conversas com IA
└── aws-lab/
    ├── infra/                     # seus arquivos .tf
    ├── job/                       # seu script PySpark do Glue
    ├── scripts/                   # seus scripts de execução/consulta
    ├── REGRAS_SILVER.md
    ├── nuvem.md            # custo, Athena, IAM mínimo, reprodução
    └── evidencias/                # prints da execução na AWS
```

---

## 3. Interface de Execução (obrigatória)

Crie um `run.sh` executável (`chmod +x run.sh`) na raiz do repositório:

```bash
./run.sh <estagio> --input <caminho_entrada> --output <caminho_saida>
```

- `<estagio>` é um destes 11 nomes fixos:
  `wordcount`, `stream`, `nosql`, `rdd`,
  `sql`, `ml`, `nlp`, `dw`, `viz`,
  `pipeline`, `api`.
- `--input` é um arquivo ou diretório; `--output` é o **arquivo** que você deve gravar.
  O estágio `api` é a exceção: não tem `--output` (veja a tarefa da API).
- Código de saída `0` em sucesso e diferente de `0` em qualquer erro
  (estágio desconhecido, entrada inexistente, falha de execução).
- O `run.sh` deve funcionar a partir de qualquer diretório e dentro do container
  construído a partir do **seu** `Dockerfile` (veja "Ambiente de execução"),
  sem acesso à internet e sem credenciais AWS.
- A correção executa cada estágio isoladamente. Nos estágios encadeados, o
  `--input` é a saída do estágio anterior gravada num diretório temporário.

### Ambiente de execução
Este repositório **não fornece Dockerfile**. Você deve criar e entregar um
`Dockerfile` na raiz do fork que construa o ambiente completo da prova, com
**Python 3.10, JDK 17 e as bibliotecas nas versões de `requirements.txt`**.
A correção constrói a imagem a partir do seu `Dockerfile`, sem alterá-lo, e
executa `./run.sh` dentro do container, sem rede. Se a imagem não construir ou
o ambiente diferir do pedido, os estágios não executam e não pontuam. Registre
em `docs/DECISOES.md` as escolhas do ambiente (imagem base, o que instalou e por quê).

Regras gerais de saída:

- CSV em UTF-8, separador `,`, com cabeçalho, quebra de linha `\n`, sem coluna de índice.
- Valores monetários e percentuais com **exatamente 2 casas decimais** (`f"{x:.2f}"`).
- JSON em UTF-8, com chaves ordenadas.
- O Spark escreve diretórios `part-*`. O `--output` precisa ser **um único
  arquivo** com o nome pedido; converta antes de terminar.

---



## 4. Tarefas por aula

### Decisões técnicas (`docs/DECISOES.md`)
Este enunciado não indica ferramentas, bibliotecas nem técnicas além do que o
contrato de cada tarefa exige. Para **cada estágio** e para as partes de nuvem,
registre em `docs/DECISOES.md`: o que você escolheu, ao menos uma alternativa
que considerou, por que escolheu a sua e quais as limitações da escolha.
Justificativas genéricas ("é a mais usada") não pontuam. Esperamos
argumentos ligados aos dados e ao problema da MercadoFacil.

### Fundamentos de Big Data (documentação)

Escreva `docs/fundamentos.md` com:

1. As características que definem o problema como **Big Data** na MercadoFacil,
   cada uma sustentada por **números reais** extraídos dos dados. Escolha e
   justifique quais características e quais métricas usar.
2. A estratégia de **escalabilidade** que você adotaria neste projeto, com a
   justificativa e os trade-offs da escolha.
3. Os **riscos éticos e de privacidade** do domínio: quais dados exigem
   cuidado, com base em qual norma, e que medidas você adotaria.

### Hadoop, HDFS e MapReduce

**Estágio `wordcount`**

- Entrada: `titles.txt`. Saída: `wordcount.csv` com cabeçalho `word,count`.
- Palavra = token separado por espaço em branco (`str.split()`), sem alterar maiúsculas/minúsculas.
- Ordenação: `count` decrescente e, em empate, `word` crescente.
- **Requisito de competência:** o processamento deve seguir o paradigma de
  processamento distribuído visto no tema de Hadoop e HDFS, com as etapas dele explícitas no
  código. A forma de implementar é decisão sua.
Em `docs/fundamentos.md` (seção extra "HDFS"), calcule quantos blocos e
quanto espaço bruto o `events.jsonl` em escala ocuparia num sistema de
arquivos distribuído com blocos de 128 MB e fator de replicação 3. Mostre a
conta e explique o que cada parâmetro garante.

### Kafka e Spark Streaming

**Estágio `stream`**

- Entrada: `events.jsonl`. Saída: `event_counts.csv` com cabeçalho `event_type,count`.
- Contagem total de eventos por `event_type`, ordenada por `event_type` crescente.
- **Requisito de competência:** os eventos devem ser consumidos como **fluxo**,
  não como lote, com a ferramenta de streaming que você julgar adequada. A
  saída final é o resultado acumulado depois de consumir todo o arquivo.

### NoSQL

**Estágio `nosql`**

- Entrada: `products.json` (array de produtos). Saída: `catalog_query.json`,
  um objeto `{categoria: quantidade_de_produtos}` com chaves ordenadas.
- **Requisito de competência:** modele o catálogo segundo o modelo de dados
  NoSQL que você considerar mais adequado e faça a contagem como uma
  consulta/agregação nesse modelo.
- **Round-trip obrigatório:** implemente um *parser* e um *printer* do catálogo
  com a propriedade `parse(print(parse(x))) == parse(x)`. O *parser* normaliza
  `product_id` para `int`, `price` para `float` e mantém a ordem de campos
  `product_id, category, brand, price, title`. Escreva um teste seu que prove a
  propriedade.

### Spark RDD

**Estágio `rdd`**

- Entrada: `events.jsonl`. Saída: `revenue_by_user.csv` com cabeçalho `user_id,revenue`.
- `revenue` = soma de `price` dos eventos `purchase` de cada usuário, 2 casas decimais.
- Somente usuários com ao menos uma compra. Ordenação por `user_id` crescente (numérica).
- **Requisito de competência:** use a **API de mais baixo nível** do Spark
  (abstração distribuída básica, com transformações e ações explícitas).
  A API de alto nível, estruturada, não vale para este estágio.

### Spark SQL e DataFrames

**Estágio `sql`**

- Entrada: **diretório** contendo `events.parquet` e `products.parquet`.
- Saída: `revenue_by_category.csv` com cabeçalho `category,revenue`.
- `revenue` = soma de `events.price` dos eventos `purchase`, juntando eventos e
  produtos por `product_id` e agrupando por `products.category`. 2 casas decimais.
- Ordenação por `category` crescente.
- **Requisito de competência:** use a API **estruturada** do Spark e expresse
  a agregação em **SQL**.

### Machine Learning

**Estágio `ml`**

- Entrada: `features.parquet`. Saída: `ml_metrics.json` no formato `{"accuracy": <float>}`.
- Configuração exigida (para o resultado ser reproduzível):
  - features, nesta ordem: `price`, `price_ratio`, `user_bucket`;
  - rótulo: `converteu`;
  - divisão: `sklearn.model_selection.train_test_split(X, y, test_size=0.3, random_state=42, shuffle=True)`;
  - modelo: `sklearn.tree.DecisionTreeClassifier(random_state=42)`;
  - métrica: acurácia no conjunto de teste, arredondada com `round(x, 4)`.
- Em `docs/analise.md`, explique por que `event_type_idx` **não pode**
  ser usada como feature.

### NLP

**Estágio `nlp`**

- Entrada: `reviews.jsonl`. Saída: `sentiment.csv` com cabeçalho `review_id,tokens,sentiment`.
- `tokens` = quantidade de tokens de `text`, separando por espaço em branco.
- `sentiment` por léxico: conte os tokens positivos e negativos abaixo. Mais
  positivos dá `pos`, mais negativos dá `neg`, empate (inclusive 0 a 0) dá `neu`.
  - Positivos: `excelente adorei recomendo otima rapida satisfeito perfeito funcionou bem gostei muito bastante super qualidade`
  - Negativos: `pessimo quebrou nao ruim defeito horrivel decepcionado fraco perda`
- Ordenação por `review_id` crescente.

### Data Warehouse

**Estágio `dw`**

- Entrada: `revenue_by_category.csv` (saída do estágio `sql`).
- Saída: `top_categories.csv` com cabeçalho `category,revenue,rank`.
- As **5** categorias de maior receita (ou todas, se houver menos de 5).
  `rank` começa em 1 para a maior receita. Empate de receita: `category` crescente.
- Ordenação por `rank` crescente; `revenue` com 2 casas decimais.

Em `docs/modelo-dimensional.md`, proponha um **modelo dimensional** para
a MercadoFacil. Defina e justifique o grão, as tabelas, as chaves e as medidas.
Inclua o DDL em `docs/modelo-dimensional.sql` e uma consulta analítica sobre ele que
responda a uma pergunta de negócio que você formula.

### Visualização

**Estágio `viz`**

- Entrada: `top_categories.csv` (saída do estágio `dw`).
- Saída: `dashboard_dataset.csv` com cabeçalho `category,revenue,rank,pct_share`.
- `pct_share` = `revenue / soma das revenue do arquivo de entrada × 100`, 2 casas decimais.
- Ordenação por `rank` crescente.

Em `docs/visualizacao.md`, apresente ao menos **2 gráficos** (PNG em
`docs/img/`) gerados por você a partir dos resultados. Escolha as perguntas de
negócio que eles respondem. Para cada gráfico, escreva a pergunta, uma frase de
leitura e a justificativa do tipo de gráfico escolhido.

### Planejamento do projeto

Escreva `docs/planejamento.md` **antes** de implementar, com as seções:
Problema de negócio, Objetivos (mensuráveis), Dados e fontes, Ferramentas de
Big Data (e por que cada uma), Arquitetura, Riscos e Cronograma. Os commits
devem mostrar a evolução do projeto.

Na seção Arquitetura, inclua o **desenho de arquitetura** como imagem em
`docs/img/arquitetura.png` (e o arquivo-fonte editável ao lado, se a
ferramenta permitir). O desenho deve mostrar as camadas, o fluxo dos dados da
origem até o consumo, e onde cada componente roda (local ou nuvem). Abaixo da
imagem, explique em texto as decisões de desenho. Você pode usar a ferramenta
que preferir; sugerimos o [Excalidraw](https://excalidraw.com), gratuito e sem
instalação (exporte em PNG e guarde o `.excalidraw`). Ao fim do projeto,
revise o desenho e registre em `planejamento.md` o que mudou em relação
ao planejado e por quê.

### Ingestão e pré-processamento na AWS (Terraform)

Tudo em `aws-lab/` é escrito por você.

> **Obrigatório: a solução precisa funcionar no AWS Academy Learner Lab**, na
> região `us-east-1`, com as credenciais temporárias e as permissões da
> `LabRole`. Uma conta AWS pessoal, outra região ou outro ambiente não vale
> como entrega. A infra, o job e as evidências devem ser produzidos no Learner
> Lab. Soluções que dependam de algo que o Learner Lab bloqueia (por exemplo,
> criar roles ou políticas IAM) não serão aceitas. Registre em
> `aws-lab/nuvem.md` o que você precisou contornar por causa das restrições.

> **Planeje o tempo.** A sessão do Learner Lab dura cerca de 4 horas. Some a
> partida do Glue (minutos por execução), as iterações com erro e a espera do
> crawler. Credenciais expiram e SCPs podem bloquear ações. Por isso a nota
> base da Parte B **não depende da AWS** (seção 5). Confirme em *AWS Details*
> quais serviços e limites estão ativos antes de começar.

**Terraform (`aws-lab/infra/`)**

1. Provider `aws` com versão fixada em `5.31.0`.
2. Bucket S3 privado, que deve ser esvaziado e removido no `destroy`. O
   recurso nativo `aws_s3_bucket` é bloqueado por uma SCP do Learner Lab:
   encontre uma alternativa e justifique-a em `aws-lab/nuvem.md`.
3. Banco no catálogo, job Glue (`glueetl`, Glue 4.0) e crawler apontando para
   a camada gold, usando a **LabRole** por ARN.
4. Variáveis para o que muda por aluno (ARN da LabRole, nome do bucket), ao
   menos 3 `output`s e nenhum segredo versionado. Não crie roles/policies IAM.
5. `terraform fmt -check` e `terraform validate` passando, e `terraform plan`
   sem erros (o `plan` pode exigir credenciais válidas).
6. A infra deve ser **recriável por comandos documentados** em
   `aws-lab/nuvem.md` (da geração dos dados ao `terraform destroy`).

**Ingestão e ETL (`aws-lab/job/`)**, organizado em três camadas (`raw`,
`silver`, `gold`) cujo propósito você define e justifica:

- **raw**: os arquivos do dataset em escala, enviados sem alteração para `s3://<bucket>/raw/`;
- **silver**: Parquet tipado e validado (tipos, nulos, duplicatas por
  `event_id`, `event_type` fora do domínio, preços inválidos). Registros
  rejeitados vão para `quarentena/` com o motivo. Documente cada regra em
  `aws-lab/REGRAS_SILVER.md`;
- **gold**: ao menos 2 tabelas de negócio, sendo uma delas a **receita por
  categoria** (mesma regra do estágio `sql`) calculada sobre o dataset em escala.

O job deve também **rodar localmente** (por exemplo, no container do
seu `Dockerfile`) sobre um volume pequeno, com entrada e saída em disco, para que
a lógica de silver e gold seja avaliada sem AWS.

Execute o job até `SUCCEEDED`, rode o crawler, consulte a gold no **Athena** e
finalize com `terraform destroy`. Rode primeiro com `--volume` pequeno (ao
gerar os dados) e só depois com o volume completo. Faça `terraform destroy` ao
**fim de cada sessão de trabalho**, não só no final.

**Documento `aws-lab/nuvem.md`**, com as seções:

1. **Reprodução**: comandos, em ordem, para recriar tudo do zero.
2. **Custo e dimensionamento**: justificativa do tipo e do número de workers
   (DPUs) do Glue Job e o **custo estimado do pipeline de ponta a ponta** para
   um cenário em que **cada base de dados (eventos, produtos, reviews e
   features) tem 1 TB**. A estimativa deve:
   - cobrir todas as etapas do pipeline que você montou (armazenamento,
     processamento, catálogo e consultas), e não só o Glue Job;
   - mostrar a conta, com cada preço unitário, a fonte e a data de consulta
     (preços públicos da AWS em `us-east-1`; no Learner Lab o custo real é
     abstraído, por isso a estimativa é teórica);
   - declarar as premissas (frequência de execução, tempo de processamento
     extrapolado a partir das suas medições, retenção, volume escaneado por
     consulta);
   - indicar quais componentes dominam o custo e o que você mudaria para
     reduzi-lo.
3. **Organização física dos dados**: escolha duas organizações diferentes da
   **mesma tabela**, compare-as com o volume escaneado e o tempo de consulta que
   o Athena mostra, e explique por que a diferença ocorre.
4. **IAM de menor privilégio**: descreva, sem criar nada no Lab, as permissões
   mínimas que uma role equivalente à LabRole teria em produção (leitura de
   `raw/`, escrita em `silver/` e `gold/`, logs).

**Evidências (`aws-lab/evidencias/`)**: um print para cada item abaixo, com
número da conta, chaves e tokens **mascarados** e com **data e hora visíveis**
(timestamp do comando ou do console). Os prints devem mostrar que a
execução foi no Learner Lab (a identidade do item 1 deve ser a sessão da
`LabRole` ou `voclabs`, e o console deve mostrar `us-east-1`):

1. `aws sts get-caller-identity`;
2. `terraform apply` concluído;
3. dataset em escala no S3 (`aws s3 ls ... --summarize`, mostrando o volume);
4. Glue Job em `SUCCEEDED`;
5. consulta no Athena sobre a gold, com o resultado;
6. `terraform destroy` concluído.

**Bônus (opcional):** se o *AWS Details* do seu Lab mostrar serviços ativos que
melhorem o pipeline, você pode acrescentar **um** deles. Escolha, justifique o
ganho em `aws-lab/nuvem.md` e apresente evidência. Itens bloqueados no
seu Lab não são cobrados.

Avisos do Learner Lab:
- Credenciais em **AWS Details → Show**. Elas expiram a cada sessão; nunca as versione.
### Análise e pipeline integrado

**Estágio `pipeline`**

- Entrada: **diretório bruto** com todos os arquivos da amostra.
- Executa internamente os estágios anteriores e grava `pipeline_summary.json`
  com exatamente estas chaves:

| Chave | Valor |
|---|---|
| `event_counts` | objeto `{event_type: count}` (estágio `stream`) |
| `products_por_categoria` | objeto do estágio `nosql` |
| `usuarios_com_receita` | inteiro: nº de linhas de `revenue_by_user.csv` (estágio `rdd`) |
| `categorias_ranqueadas` | lista de categorias em ordem de `rank` (estágio `dw`) |
| `top_category` | categoria de `rank` 1 |
| `ml_accuracy` | float do estágio `ml` |
| `sentiment_counts` | objeto `{"neg": n, "neu": n, "pos": n}`, sempre com as 3 chaves (estágio `nlp`) |

Escreva `docs/analise.md` com: os resultados obtidos na amostra e em
escala, a avaliação crítica da qualidade do modelo (escolha e justifique uma
linha de base de comparação), a relação entre o sentimento calculado e o
`rating`, as limitações da abordagem de sentimento usada e o que você melhoraria.

### API de consulta (local)
**Estágio `api`**
- Comando: `./run.sh api --input <diretório> [--port <porta>]` (porta padrão
  `8000`). Diferente dos outros estágios, ele **não grava `--output`**: sobe um
  serviço HTTP em primeiro plano, escutando em `0.0.0.0`, até ser encerrado.
- Entrada: diretório com as saídas dos estágios anteriores, com estes nomes:
  `revenue_by_category.csv`, `top_categories.csv`, `dashboard_dataset.csv` e
  `pipeline_summary.json`. A API lê os arquivos na inicialização e **só
  consulta**: não escreve nada.
- Deve funcionar no container, sem rede e sem AWS, e ficar pronta (responder
  em `/health`) em até 30 segundos.
- Endpoints (todas as respostas são JSON em UTF-8, com chaves ordenadas):

| Método e caminho | Resposta |
|---|---|
| `GET /health` | `{"status": "ok"}` |
| `GET /receita-por-categoria` | lista de `{"category": ..., "revenue": "0.00"}`, ordenada por `category` |
| `GET /receita-por-categoria/{categoria}` | um objeto `{"category": ..., "revenue": "0.00"}`; se não existir, status `404` e `{"erro": "<mensagem>"}` |
| `GET /top-categorias` | conteúdo de `dashboard_dataset.csv`: lista de `{"category", "revenue", "rank", "pct_share"}` ordenada por `rank` (`rank` inteiro; `revenue` e `pct_share` como texto com 2 casas) |
| `GET /resumo` | conteúdo de `pipeline_summary.json` |

- Caminho inexistente responde `404` e método não permitido responde `405`,
  ambos com `{"erro": "<mensagem>"}`.
- **Requisito de competência:** é um serviço HTTP real, em processo próprio,
  que atende requisições concorrentes de clientes. Como construí-lo é decisão
  sua e deve estar justificada em `docs/DECISOES.md`.
- Em `docs/api.md`, documente o contrato (endpoints, formatos, erros), como
  subir e como chamar, com exemplos de requisição e resposta. Inclua a API no
  desenho de arquitetura.
- Escreva testes seus para a API.
---

## 5. Avaliação

**Parte A (código)** tem peso por estágio. Cada estágio é avaliado
isoladamente: a falha de um não derruba os outros.

| Estágio | Peso | | Estágio | Peso |
|---|:---:|---|---|:---:|
| `wordcount` | 2 | | `ml` | 1 |
| `stream` | 2 | | `nlp` | 1 |
| `nosql` | 2 | | `dw` | 2 |
| `rdd` | 2 | | `viz` | 2 |
| `sql` | 2 | | `pipeline` | 2 |
| `api` | 2 | | | |

`Nota_A = soma dos pontos obtidos / 20 × 10`. Cada estágio vale seu peso e
tem **crédito parcial** em três níveis:

| Critério (fração do peso do estágio) | Fração |
|---|:---:|
| Executa com código 0 e grava o arquivo com o nome, formato e cabeçalho pedidos | 30% |
| Regra de negócio: valores, ordenação e casas decimais iguais ao esperado | 50% |
| Requisito de competência verificado no código (paradigma ou API do tema, com a escolha justificada em `docs/DECISOES.md`) | 20% |

Um estágio que não executa ou retorna código diferente de 0 não pontua. Saída
correta obtida sem a tecnologia pedida perde a fração de competência.

### Parte B (nuvem)

| Critério | Peso em B |
|---|:---:|
| **Base, sem AWS (70%)**: `terraform fmt -check`, `validate` e `plan` passando | 20% |
| Base: código do job (silver com regras e quarentena, gold com 2 tabelas) e `REGRAS_SILVER.md` | 30% |
| Base: job executado localmente sobre volume menor, com resultado coerente | 20% |
| **Com AWS (30%)**: evidências 1 a 6 completas, com timestamp | 20% |
| Com AWS: `aws-lab/nuvem.md` com dimensionamento, custo de ponta a ponta para 1 TB por base e comparação Athena | 10% |

O `terraform apply` com evidências é nota adicional e **não condiciona a
aprovação**. Os itens bônus podem somar até 1,0 ponto em B, limitado a 10.

Níveis por critério: **completo** (100%), **parcial** (50%, atende com falhas
ou lacunas) e **ausente** (0%).

### Parte C (documentação)

Cada documento recebe 0, 50% ou 100% do seu peso:

| Documento | Peso em C |
|---|:---:|
| `fundamentos.md` (características com números, escalabilidade, privacidade, conta do HDFS) | 15% |
| `modelo-dimensional.md` + `.sql` | 15% |
| `visualizacao.md` (2 gráficos, leitura e justificativa) | 15% |
| `planejamento.md` (todas as seções, desenho de arquitetura, commits que mostram a evolução) | 15% |
| `analise.md` (resultados, avaliação crítica do modelo, sentimento vs. `rating`, limitações) | 15% |
| `api.md` (contrato, erros, como subir e chamar, exemplos) | 5% |
| `DECISOES.md` (ferramenta ou técnica escolhida em cada estágio, alternativas consideradas, motivo) | 10% |
| `USO_DE_IA.md` (relatório completo e coerente com o histórico) e seção de IAM em `nuvem.md` | 10% |

Valide localmente no container construído por você, o mesmo que a correção usará.
Escreva seus próprios testes para conferir as regras deste enunciado.

---

## 6. Entrega

A prova é **individual**. Você trabalha no **seu fork** e entrega apenas o link.

1. Faça o **fork** deste repositório para a sua conta no GitHub e mantenha o fork **público**.
2. Desenvolva tudo no seu fork, com commits ao longo do trabalho.
3. Para entregar, abra uma **Pull Request para este repositório** contendo
   **somente** o arquivo `entrega/<SEU_RA>.md`, no formato descrito em
   [`entrega/README.md`](entrega/README.md).
.
   Commits posteriores ao prazo são ignorados.

Não abra PR com o seu código para este repositório: ela será fechada.

### Regras

- Nunca versione credenciais AWS, `terraform.tfvars` ou estado do Terraform.
- Não altere `data/amostra/` nem `gerar_dados.py`: a correção usa os dados originais.

- Código copiado de colegas, ou idêntico entre forks, zera a prova dos envolvidos.
