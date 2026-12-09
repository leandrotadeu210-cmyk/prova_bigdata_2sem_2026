# Decisões técnicas

Cada entrada segue os campos: Problema, Escolha, Alternativas consideradas,
Por que a escolha, Limitações e riscos, O que mudaria em outro cenário.
Os números de escala vêm de `scripts/metricas_fundamentos.py`, rodado sobre o
dataset gerado com seed 42 e 5 milhões de eventos (ver `docs/fundamentos.md`).

## Ambiente (Dockerfile)

- **Problema:** a correção constrói a imagem a partir do `Dockerfile` e roda o
  `./run.sh` sem rede. O ambiente precisa de Python 3.10, JDK 17 e as versões
  fixadas em `requirements.txt`.
- **Escolha:**
  - imagem base `python:3.10-slim-bookworm`;
  - `openjdk-17-jdk-headless` e `procps` instalados via apt;
  - `JAVA_HOME` apontado para `/opt/java`, um link simbólico resolvido no build, que funciona em amd64 e arm64;
  - `pip install -r requirements.txt` numa camada separada, antes do `COPY` do código;
  - nenhum `ENTRYPOINT`, para que o corretor possa chamar `./run.sh` diretamente.
- **Alternativas consideradas:**
  - imagens `apache/spark` ou `jupyter/pyspark-notebook`: trazem Spark pronto,
    mas com Python e Java em versões diferentes das pedidas, e ocupam mais de 1 GB além do necessário;
  - `eclipse-temurin:17` + Python compilado: mais passos e mais risco de errar o 3.10.
- **Por que a escolha:**
  - a tag `-bookworm` é necessária: o Debian 13 (trixie), base atual da tag
    `python:3.10-slim`, não tem mais OpenJDK 17 no repositório;
  - o `pyspark==3.5.1` do pip já traz os JARs do Spark, então nada é baixado em tempo de execução;
  - o pacote headless dispensa bibliotecas gráficas.
- **Limitações e riscos:**
  - a imagem ficou com 1,96 GB (medido com `docker images`), quase todo esse
    tamanho vindo do pyspark e do JDK;
  - o build precisa de rede (apt e pip), só a execução não precisa.
- **O que mudaria:** se o build também tivesse de ser offline, eu usaria
  *wheels* vendorizadas e um JDK copiado para o contexto do build.

## wordcount

- **Problema:** contar as palavras de `titles.txt` seguindo o paradigma do
  Hadoop. Na escala são 250.000 linhas (5,2 MB) com um vocabulário minúsculo:
  5 adjetivos, 8 substantivos e 5 marcas.
- **Escolha:**
  - MapReduce explícito em Python, em `src/mercadofacil/estagios/wordcount.py`;
  - cada fase é uma função: `dividir_em_splits` (os blocos do HDFS) → `mapper` →
    `combiner` → `particionador` (crc32 % R, como o HashPartitioner) → `shuffle_sort` → `reducer`;
  - as tarefas de map rodam em paralelo num `ProcessPoolExecutor`, um processo por "nó".
- **Alternativas consideradas:**
  - Hadoop Streaming com `mapper.py`/`reducer.py`: exigiria instalar Hadoop no container;
  - `mrjob`: fora do `requirements.txt`;
  - Spark `flatMap`/`reduceByKey`: é o paradigma do tema RDD, e esconde o shuffle.
- **Por que a escolha:**
  - as seis fases ficam visíveis e testáveis isoladamente (`test_wordcount_fases_mapreduce`);
  - o combiner aproveita o vocabulário pequeno: com 50.000 linhas por split,
    cada mapper emite cerca de 18 pares em vez de cerca de 150.000;
  - o resultado é igual ao `Counter` da biblioteca padrão.
- **Limitações e riscos:**
  - roda numa máquina só, sem tolerância a falhas de nó nem localidade de dados real;
  - o shuffle fica em memória.
- **O que mudaria:** com um vocabulário grande ou arquivos de dezenas de GB, eu
  rodaria o mesmo mapper e reducer no Hadoop Streaming ou no EMR, com shuffle em disco.

## stream

- **Problema:** contar os eventos por `event_type` consumindo o `events.jsonl`
  como fluxo, não como lote.
- **Escolha:**
  - Spark Structured Streaming;
  - o JSONL é fatiado em arquivos-lote (até 50, cada um com pelo menos 20
    linhas), que fazem o papel das mensagens de um tópico;
  - `readStream` com schema explícito e `maxFilesPerTrigger=1`, ou seja, um micro-lote por arquivo;
  - `groupBy("event_type").count()` com estado, saída `complete`;
  - sink `memory` e `trigger(availableNow=True)`, que consome tudo e para;
  - checkpoint num diretório temporário.
- **Alternativas consideradas:**
  - Kafka + Spark: o container roda sem rede e sem broker, então um Kafka
    embutido aumentaria o tempo e a fragilidade;
  - `kafka-python` com um consumidor simulado: fora do `requirements.txt` e sem estado gerenciado;
  - um laço Python linha a linha: seria um fluxo, mas sem a ferramenta de streaming.
- **Por que a escolha:**
  - é a mesma API que leria do Kafka: trocar `.json(dir)` por `.format("kafka")` muda só a fonte;
  - o estado da agregação é mantido pelo Spark entre micro-lotes, com checkpoint;
  - o `availableNow` garante que a saída é o acumulado depois de consumir todo o arquivo.
- **Limitações e riscos:**
  - os eventos já existem antes do fluxo começar, então não há atraso real nem eventos fora de ordem;
  - sem *watermark*, porque a contagem é total e não por janela;
  - a partida da JVM custa alguns segundos, mesmo para 60 linhas.
- **O que mudaria:** com produção real de eventos, eu usaria fonte Kafka,
  janelas por `ts` com *watermark* e um sink transacional.

## NoSQL

- **Problema:** modelar o catálogo (250.000 produtos na escala, 5 campos
  planos) e contar produtos por categoria como uma consulta do modelo.
- **Escolha:**
  - modelo de documentos, estilo MongoDB;
  - a classe `ColecaoDocumentos` guarda cada produto como documento com `_id = product_id`;
  - a contagem é um pipeline de agregação `[$group por $category com $sum 1, $sort por _id]`;
  - o *parser* normaliza tipos e a ordem dos campos; o *printer* serializa preservando essa ordem;
  - a propriedade `parse(print(parse(x))) == parse(x)` é testada com Hypothesis em 300 catálogos aleatórios;
  - o teste inclui `product_id` como texto e preços inteiros e de ponto flutuante extremos.
- **Alternativas consideradas:**
  - chave-valor (Redis: `produto:<id>` → JSON, mais um contador por categoria):
    a contagem viraria manutenção de contadores, não uma consulta;
  - colunar (Cassandra): a tabela por categoria exigiria modelar a consulta antes, e
    a contagem com `COUNT` numa partição de 50.000 produtos não é o uso recomendado;
  - MongoDB real (`mongomock` ou servidor): fora do `requirements.txt` e o container não tem rede.
- **Por que a escolha:**
  - o produto é lido e escrito inteiro e o schema pode crescer (atributos por categoria);
  - documento é o modelo natural para isso;
  - a agregação `$group` expressa a pergunta diretamente;
  - a implementação em memória mantém a semântica do MongoDB sem dependência externa.
- **Limitações e riscos:**
  - a coleção é em memória e de processo único, sem índices secundários nem persistência;
  - os operadores implementados são só `$match`, `$group` com `$sum` e `$sort`.
- **O que mudaria:** em produção, MongoDB ou DocumentDB com índice em `category`.
  Se a consulta mais frequente fosse por chave, Redis ou DynamoDB.

## RDD

- **Problema:** calcular a receita por usuário (compras) com a API de baixo nível do Spark.
- **Escolha:**
  - pipeline `sc.textFile → filter (linhas vazias) → map(json.loads) → filter(purchase)
    → map((user_id, centavos)) → reduceByKey(add) → sortByKey`, e a ação `collect`;
  - a soma é feita em centavos inteiros, com `Decimal` na conversão.
- **Alternativas consideradas:**
  - `groupByKey` seguido de soma: move todos os valores pelo shuffle;
  - `aggregateByKey`: equivalente aqui, só que mais verboso;
  - DataFrame com `groupBy`: proibido no estágio.
- **Por que a escolha:**
  - o `reduceByKey` combina no lado do map: só há 50 usuários, então o shuffle
    leva no máximo 50 pares por partição, mesmo com 500.338 compras na escala;
  - centavos inteiros tornam a soma exata e associativa, então a ordem das
    partições não altera o resultado no último centavo.
- **Limitações e riscos:**
  - `json.loads` em Python é mais lento que o leitor JSON nativo do Spark;
  - o `collect` traz o resultado ao driver, o que é seguro só porque a saída
    tem no máximo 50 linhas.
- **O que mudaria:** com milhões de usuários, eu gravaria com `saveAsTextFile` e
  juntaria as partes, em vez de usar `collect`.

## SQL

- **Problema:** calcular a receita por categoria juntando eventos (5M) e
  produtos (250k) por `product_id`, usando a API estruturada com SQL.
- **Escolha:**
  - `spark.read.parquet` dos dois arquivos, depois `createOrReplaceTempView`;
  - `spark.sql(...)` com `JOIN`, `WHERE event_type = 'purchase'` e `GROUP BY category`;
  - o preço é somado como `CAST(price AS DECIMAL(18,2))`.
- **Alternativas consideradas:**
  - API de DataFrame (`join().groupBy().agg()`): mesmo plano, mas o requisito pede SQL;
  - pandas `merge`: não é Spark.
- **Por que a escolha:**
  - o Parquet tem schema e é colunar: a consulta lê só 4 colunas;
  - na escala, a coluna `event_type` sai em 0,138 s, contra 4,5 s para o JSONL inteiro;
  - o Catalyst escolhe *broadcast join* porque `products` ocupa 2,4 MB em Parquet;
  - `DECIMAL` evita erro de ponto flutuante na soma.
- **Limitações e riscos:**
  - o *inner join* descarta eventos cujo `product_id` não está no catálogo
    (0 casos nos dados gerados, mas possível com dados reais);
  - a sessão local usa 4 partições de shuffle, número dimensionado para a amostra.
- **O que mudaria:** com um catálogo grande demais para *broadcast*, eu
  particionaria os dois lados por `product_id` (*bucketing*).

## ML

- **Problema:** prever `converteu` (compra) a partir de `price`,
  `price_ratio` e `user_bucket`, com a configuração fixada pelo enunciado.
- **Escolha:**
  - pandas para ler o Parquet;
  - `train_test_split(test_size=0.3, random_state=42, shuffle=True)`;
  - `DecisionTreeClassifier(random_state=42)`;
  - acurácia com `round(x, 4)`;
  - `event_type_idx` não entra no modelo (ver `docs/analise.md`).
- **Alternativas consideradas:**
  - Spark MLlib: geraria outra divisão e outro modelo, então não reproduziria o valor esperado;
  - regressão logística: mais estável, mas fora da configuração exigida.
- **Por que a escolha:**
  - a configuração é contratual;
  - o `features.parquet` da amostra tem 60 linhas e, na escala, 48 MB, o que cabe em memória.
- **Limitações e riscos:**
  - as features praticamente não carregam sinal de compra: o preço do evento é
    o preço de catálogo vezes uma variação uniforme, independente do tipo;
  - a árvore sem poda decora o treino;
  - a acurácia deve ser comparada com a linha de base da classe majoritária (`docs/analise.md`).
- **O que mudaria:** usaria features de sessão (eventos anteriores do usuário,
  tempo desde o último `add_to_cart`), validação cruzada e métricas para classe
  desbalanceada (*recall* e AUC-PR), já que só 10% dos eventos são compras.

## NLP

- **Problema:** classificar o sentimento de reviews curtas (vocabulário fixo
  de 9 frases; 1.250.000 reviews na escala).
- **Escolha:**
  - léxico do enunciado em dois `frozenset`;
  - `text.split()` e contagem de tokens positivos e negativos;
  - comparação com empate dando `neu`;
  - Python puro, porque o estágio não tem requisito de tecnologia.
- **Alternativas consideradas:**
  - Spark com UDF: overhead de JVM para 15 linhas;
  - modelo treinado (TF-IDF + regressão logística): mais preciso, mas o
    contrato define a regra pelo léxico.
- **Por que a escolha:**
  - a regra é determinística e O(n) por token;
  - `frozenset` dá busca O(1).
- **Limitações e riscos:**
  - sem tratamento de negação: em "nao recomendo", "nao" conta como negativo e
    "recomendo" como positivo, e os dois se anulam;
  - sem acentos nem lematização;
  - "muito" e "super" são intensificadores contados como positivos.
- **O que mudaria:** com texto livre real, eu normalizaria acentos, trataria
  negação em janela e usaria um modelo supervisionado avaliado contra o `rating`.

## DW

- **Problema:** ranquear as 5 categorias de maior receita, com desempate por
  nome, e propor o modelo dimensional.
- **Escolha:**
  - leitura do CSV, receita como `Decimal`;
  - ordenação por `(-receita, categoria)` e corte em 5;
  - `rank` sequencial, ou seja, empates recebem posições distintas pela ordem alfabética;
  - modelo estrela em `docs/modelo-dimensional.md`.
- **Alternativas consideradas:**
  - `DENSE_RANK` em SQL, que daria o mesmo rank a empates: o contrato pede desempate por categoria;
  - Spark: para no máximo 5 categorias, a JVM só adicionaria latência.
- **Por que a escolha:**
  - comparar texto como `Decimal` evita que `"30.00"` e `"30.0"` sejam tratados diferente;
  - a ordenação composta implementa o desempate exatamente como pedido.
- **Limitações e riscos:** depende do formato do CSV do estágio `sql`.
- **O que mudaria:** num DW real, o ranking seria uma *view* sobre
  `fato_evento`, com `ROW_NUMBER() OVER (ORDER BY receita DESC, categoria)`.

## visualização

- **Problema:** gerar o dataset do dashboard com `pct_share` e gráficos que respondam a perguntas de negócio.
- **Escolha:**
  - `pct_share = receita / total × 100`, formatado com `f"{x:.2f}"`, exatamente como o enunciado;
  - os gráficos são gerados por `scripts/gerar_graficos.py` com matplotlib,
    como ferramenta de documentação, fora do runtime.
- **Alternativas consideradas:**
  - calcular em `Decimal` com `ROUND_HALF_UP`: daria resultados diferentes de
    `f"{x:.2f}"` em casos de meio exato;
  - dashboard interativo (Streamlit): fora do `requirements.txt`.
- **Por que a escolha:**
  - seguir literalmente a fórmula do contrato garante igualdade com o valor esperado;
  - os gráficos são PNGs estáticos e versionados, e qualquer leitor do repositório consegue abri-los.
- **Limitações e riscos:** a soma dos `pct_share` arredondados pode dar 99,99 ou 100,01.
- **O que mudaria:** para uso contínuo, eu exporia o dataset via API ou Athena
  para uma ferramenta de BI (QuickSight, Metabase).

## pipeline integrado

- **Problema:** rodar os estágios a partir do diretório bruto e consolidar o resumo.
- **Escolha:**
  - um orquestrador Python chama o `executar` de cada estágio em ordem e grava
    as saídas intermediárias num diretório temporário;
  - os estágios encadeados (`sql → dw → viz`) recebem a saída do anterior;
  - uma única SparkSession é compartilhada pelos estágios Spark;
  - a opção `--artefatos <dir>` guarda os intermediários para a API.
- **Alternativas consideradas:**
  - chamar `./run.sh` em subprocessos: isolamento total, mas 3 partidas de JVM
    (cerca de 5 s cada) e duplicação de lógica;
  - Airflow ou Make: um orquestrador externo para 9 passos lineares é exagero e
    não roda no container sem instalação.
- **Por que a escolha:**
  - reaproveitar a JVM reduz o tempo do pipeline;
  - os resultados são idênticos aos dos estágios isolados, porque é o mesmo código;
  - cada etapa registra o tempo no log.
- **Limitações e riscos:**
  - uma falha em qualquer estágio aborta o pipeline (comportamento desejado aqui);
  - não há retomada parcial.
- **O que mudaria:** com execuções agendadas e longas, eu usaria Step Functions
  ou Airflow, com retentativas por etapa.

## api

- **Problema:** servir os resultados por HTTP, com requisições concorrentes,
  sem rede, sem AWS e em até 30 s.
- **Escolha:**
  - `http.server.ThreadingHTTPServer` da biblioteca padrão, uma thread por conexão;
  - os dados são carregados em memória na inicialização e ficam imutáveis;
  - as respostas JSON saem com `sort_keys=True`;
  - roteamento manual com 404 e 405 (com o cabeçalho `Allow`);
  - `SIGTERM` encerra de forma limpa.
- **Alternativas consideradas:**
  - FastAPI + uvicorn ou Flask: melhor ergonomia e documentação OpenAPI, mas
    estão fora do `requirements.txt` e o container é construído só com ele;
  - `asyncio` com servidor próprio: mais código para o mesmo resultado nesta carga.
- **Por que a escolha:**
  - zero dependências novas;
  - sobe em menos de 1 s;
  - é um processo HTTP real e concorrente (`test_requisicoes_concorrentes`: 100 requisições com 20 clientes);
  - os dados são poucos e só de leitura, então as threads não precisam de trava.
- **Limitações e riscos:**
  - uma thread por conexão não escala para milhares de conexões simultâneas;
  - não há TLS, autenticação nem cache HTTP;
  - o servidor da biblioteca padrão não é recomendado para exposição pública.
- **O que mudaria:** para tráfego externo, FastAPI atrás de um *proxy* (nginx ou
  API Gateway), com autenticação, e dados lidos do Athena ou de um banco.

## Nuvem (AWS)

### Alternativa ao recurso bloqueado para criar o bucket
- **Problema:** o pipeline precisa de um bucket S3 privado criado e destruído
  pelo Terraform. No Learner Lab, `aws_s3_bucket` é negado por SCP.
- **Escolha:**
  - `aws_cloudformation_stack` com um `AWS::S3::Bucket`, com bloqueio de acesso
    público, SSE-S3 e `BucketOwnerEnforced`;
  - ciclo de vida que expira `athena-results/` em 7 dias e `tmp/` em 3;
  - o nome do bucket é lido do `outputs["BucketName"]` do stack;
  - um `terraform_data.esvaziar_bucket` com `local-exec when = destroy` roda
    `aws s3 rm --recursive` antes da remoção do stack.
- **Alternativas consideradas:**
  - criar o bucket à mão (`aws s3 mb`) e passar o nome como variável;
  - `aws_s3_bucket` com `force_destroy`, que é bloqueado.
- **Por que a escolha:**
  - o bucket continua sendo código: é recriado com `apply` e removido no `destroy`;
  - a criação passa pelo CloudFormation, que o Lab permite;
  - se fosse criado à mão, o `destroy` não o apagaria e cerca de 1 GB de raw
    ficaria entre as sessões.
- **Limitações e riscos:**
  - o esvaziamento depende da AWS CLI com credenciais válidas no `destroy`; com
    a sessão expirada, o stack fica em `DELETE_FAILED` e o `rm` tem de ser feito à mão;
  - o `plan` não mostra o diff fino das propriedades do bucket;
  - versionamento desligado (com ele ligado, o `rm` não apagaria as versões).
- **O que mudaria:**
  - numa conta sem SCP, `aws_s3_bucket` mais os recursos auxiliares de bloqueio
    público, criptografia e ciclo de vida;
  - em produção, versionamento ligado e `force_destroy = false`.

### Definição e propósito de cada camada (raw, silver, gold)
- **Problema:** separar o dado como chegou, o dado confiável e as respostas de
  negócio, para reprocessar quando uma regra muda sem perder o original.
- **Escolha:**
  - **raw** (`raw/`): arquivos do gerador byte a byte, via `aws s3 sync`, nunca alterados;
  - **silver** (`silver/<tabela>/`): Parquet+Snappy tipado (`price` em
    `decimal(12,2)`, ids em `bigint`, `event_date` em UTC), com eventos
    particionados por `ano`/`mes`;
  - **quarentena** (`quarentena/<tabela>/`): rejeitados com `motivo` e `data_processamento`;
  - **gold** (`gold/<tabela>/`): agregados pequenos, catalogados pelo crawler e consultados no Athena;
  - o job reprocessa tudo e sobrescreve, então é idempotente.
- **Alternativas consideradas:**
  - duas camadas (raw direto para gold);
  - silver em Iceberg/Delta com MERGE incremental;
  - silver com partição diária.
- **Por que a escolha:**
  - sem silver, cada tabela gold repetiria a validação;
  - Iceberg exige configuração extra no Glue e é desnecessário para reprocessar cerca de 1 GB;
  - partição diária daria cerca de 3.470 pastas de cerca de 1.440 eventos
    (arquivos de KB), enquanto a mensal dá cerca de 115 partições de 43 mil eventos;
  - o Parquet tem 13,5% do tamanho do JSONL (84,5 contra 624 MiB).
- **Limitações e riscos:**
  - o reprocessamento completo não escala barato: no cenário de 1 TB por base,
    o Glue é cerca de 72% do custo (`aws-lab/nuvem.md` §2);
  - a raw guarda o mesmo dado em dois formatos.
- **O que mudaria:** com chegada diária em TB, raw particionada por data de
  chegada, silver incremental (Iceberg com MERGE por `event_id`) e raw antiga no Glacier IR.

### Regras de validação da silver e tratamento dos rejeitados
- **Problema:** garantir que a gold use só eventos válidos e únicos, sem
  descartar nada em silêncio.
- **Escolha:**
  - leitura com esquema todo `string`, para que um preço "abc" chegue à
    validação em vez de virar nulo na leitura;
  - lista ordenada de regras, em que vale o primeiro motivo aplicável:
    `json_malformado`, `event_id_nulo`, `user_id_invalido`, `product_id_invalido`,
    `event_type_invalido`, `preco_invalido` (nulo, não numérico, ≤ 0 ou > 1000,00),
    `ts_invalido`, `produto_inexistente`, `preco_divergente_catalogo` e, por
    último, `duplicado` (mantém o menor `ts`);
  - rejeitados vão para `quarentena/` com as colunas originais e o motivo;
  - o job falha se lidos ≠ aceitos + rejeitados.

  Detalhes em `aws-lab/REGRAS_SILVER.md`.
- **Alternativas consideradas:**
  - inferência de esquema com `dropna`;
  - corrigir em vez de rejeitar (normalizar "PURCHASE", categoria "desconhecida");
  - deduplicar antes das demais regras.
- **Por que a escolha:**
  - com inferência, o motivo da rejeição se perde;
  - corrigir esconderia bugs da origem;
  - um evento sem produto sumiria em silêncio do *inner join* da receita;
  - deduplicar primeiro deixaria uma cópia inválida tomar o lugar da válida (há teste para isso);
  - o teto vem dos dados: catálogo de 10 a 500 com ±10% no evento dá máximo de 550;
  - localmente, os 20 eventos e 8 reviews sujos injetados foram para a
    quarentena com o motivo esperado, e os 20.000 eventos limpos chegaram à silver.
- **Limitações e riscos:**
  - teto e razão de preço são heurísticas;
  - uma linha com dois problemas registra só o primeiro motivo;
  - a deduplicação só pega `event_id` exato;
  - a janela de deduplicação é o maior shuffle do job.
- **O que mudaria:**
  - erros de caixa conhecidos: normalizar e registrar a correção;
  - produtos que chegam atrasados: área "pendente" em vez de quarentena definitiva.

### Escolha das tabelas gold
- **Problema:** ao menos 2 tabelas de negócio, uma delas a receita por
  categoria com a regra do estágio `sql`.
- **Escolha:**
  - `receita_por_categoria`: soma em DECIMAL dos `purchase`, *inner join* com produtos, mais `qtd_compras`;
  - `funil_por_categoria`: views, carrinhos, compras e taxas de conversão;
  - `receita_diaria`: receita e compras por `event_date`.
- **Alternativas consideradas:**
  - receita por usuário (espelho do `rdd`);
  - top-5 (espelho do `dw`);
  - tabela larga desnormalizada.
- **Por que a escolha:**
  - a receita por categoria é obrigatória e prova coerência: localmente bateu
    centavo a centavo com o cálculo independente em Decimal (ex.: moda 107189.71);
  - o funil diz se a categoria vende pouco por falta de tráfego ou por baixa
    conversão (localmente, moda converte 17,87% e casa 15,66%);
  - a receita diária alimenta séries do dashboard sem escanear a silver;
  - o top-5 sai da tabela de receita com `LIMIT 5`;
  - receita por usuário teria só 50 linhas;
  - a tabela larga faria o BI escanear eventos.
- **Limitações e riscos:**
  - as tabelas são recalculadas inteiras;
  - a conversão é por agregados, não por sessão;
  - a receita usa o preço do evento (mesma regra do `sql`).
- **O que mudaria:** com identificador de sessão, funil por sessão; com volume
  diário grande, `receita_diaria` incremental.

### Tipo e número de workers do job
- **Problema:** dimensionar o Glue para 5M eventos (cerca de 1 GB na raw) no
  Learner Lab e projetar o cenário de 1 TB por base.
- **Escolha:**
  - no lab: `G.1X` × 2 workers (o mínimo do Glue 4.0), timeout de 30 min, `max_retries = 0`;
  - para 1 TB por base: `G.2X` × 10 com auto scaling.
- **Alternativas consideradas:** `G.1X` × 10 (padrão do console) e `G.2X` já no lab.
- **Por que a escolha:**
  - o maior arquivo (624 MiB) e o shuffle da deduplicação cabem num executor de 16 GB;
  - mais workers não reduzem a partida do Glue e cobram DPU ociosa;
  - localmente, 20 mil eventos processaram em 83 s;
  - no cenário de 1 TB, o `G.2X` dá 32 GB por executor pelo mesmo preço por DPU-hora.
- **Limitações e riscos:**
  - a vazão de 100 GB/DPU-h usada na estimativa é premissa e deve ser trocada
    pelo `ExecutionTime` medido no Lab;
  - com 2 workers há um só executor, sem tolerância a falha de nó.
- **O que mudaria:**
  - spill em disco ou mais de cerca de 10 min no volume completo: 4 a 5 workers ou `G.2X`;
  - em produção sem SLA rígido: Flex execution (US$ 0,29/DPU-h) e processamento incremental.

### Organização física dos dados comparada no Athena
- **Problema:** mostrar com bytes escaneados e tempo do Athena como a
  organização física muda custo e latência (US$ 5 por TB escaneado).
- **Escolha:** a tabela de eventos em três versões
  (`aws-lab/scripts/06_comparar_organizacao.sh`), cada uma consultada com Q1
  (receita de um mês) e Q2 (agregação por tipo na tabela inteira):
  - (A) JSON sem partição;
  - (B) Parquet sem partição;
  - (C) Parquet particionado por `ano`/`mes`.
- **Alternativas consideradas:** comparar só formato ou só partição.
- **Por que a escolha:** três versões separam os dois efeitos:
  - A→B mostra o efeito do formato colunar (leitura só das colunas usadas, dicionário);
  - B→C mostra a poda de partição (Q1 lê 1 de cerca de 115 meses);
  - a Q2 mostra que partição sem filtro não ajuda.

  **Preencher com os números do Athena após a execução no Lab.**
- **Limitações e riscos:**
  - em volume pequeno, o overhead fixo do Athena domina o tempo; usar a mediana de 3 execuções no volume completo;
  - partição por mês não ajuda filtros por `product_id`.
- **O que mudaria:** com filtros típicos por produto, ordenar ou fazer bucketing por `product_id`.
