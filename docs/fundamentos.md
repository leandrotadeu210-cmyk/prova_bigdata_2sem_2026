# Fundamentos de Big Data na MercadoFacil

Este documento justifica, com números medidos nos próprios dados, por que o
problema da MercadoFacil é de Big Data, qual estratégia de escalabilidade
adotamos e que riscos de privacidade o domínio traz.

## 0. De onde vêm os números

Todos os números abaixo foram medidos, ou calculados com a conta mostrada, a
partir dos arquivos gerados por `gerar_dados.py` com `--seed 42`:

```bash
# dataset em escala (5.000.000 eventos; levou 4 min 12,7 s nesta máquina)
python gerar_dados.py --modo escala --seed 42 --saida aws-lab/data/escala

# métricas (tamanhos, linhas, distribuição, qualidade, tempos de leitura)
python scripts/metricas_fundamentos.py --entrada aws-lab/data/escala \
    --saida aws-lab/data/metricas_escala.json --medir-leitura
python scripts/metricas_fundamentos.py --entrada data/amostra \
    --saida aws-lab/data/metricas_amostra.json
```

O script conta as linhas dos arquivos texto em blocos binários (sem carregar
o JSONL de 624 MiB em memória), lê o nº de linhas dos Parquet só pelo
rodapé de metadados e calcula as distribuições lendo apenas as colunas
necessárias do `events.parquet`. Os tempos foram medidos num notebook com
Windows 10 e Python 3.14 (pyarrow), em um único processo: servem para
comparar formatos entre si, não como referência absoluta.

### Inventário medido

| Arquivo | Formato | Registros (escala) | Bytes (escala) | MiB | Registros (amostra) | Bytes (amostra) |
|---|---|---:|---:|---:|---:|---:|
| `events.jsonl` | JSON Lines | 5.000.000 | 653.947.457 | 623,65 | 60 | 7.730 |
| `events.parquet` | Parquet (snappy) | 5.000.000 | 88.591.951 | 84,49 | 60 | 5.798 |
| `features.parquet` | Parquet (snappy) | 5.000.000 | 48.019.826 | 45,80 | 60 | 6.009 |
| `reviews.jsonl` | JSON Lines | 1.250.000 | 150.439.717 | 143,47 | 15 | 1.772 |
| `products.json` | array JSON indentado | 250.000 | 35.255.819 | 33,62 | 10 | 1.416 |
| `products.parquet` | Parquet (snappy) | 250.000 | 2.448.535 | 2,34 | 10 | 4.068 |
| `titles.txt` | texto, 1 título por linha | 250.000 | 5.231.908 | 4,99 | 10 | 215 |
| **Total** | 4 formatos | | **983.935.213** | **938,35** | | **27.008** |

## 1. Características de Big Data (com números)

Escolhemos os "Vs" que os dados **sustentam com medição** e deixamos explícito
o que eles **não** sustentam. Usamos cinco: volume, variedade, veracidade e
valor são confirmados; velocidade é discutida e descartada como
característica dominante.

### 1.1 Volume (confirmado)

- O dataset em escala tem **983.935.213 bytes (938,35 MiB)** em 7 arquivos, com
  **5.000.000 de eventos**, 250.000 produtos e 1.250.000 reviews. Só o
  `events.jsonl` tem **653.947.457 bytes** (130,79 bytes por evento).
- **O volume cresce linearmente com `--volume`.** Pelas regras do gerador,
  `events = volume`, `products = volume // 20`, `reviews = volume // 4` e
  `features = volume` (uma linha por evento). Medimos três volumes para
  confirmar a taxa de bytes por evento do JSONL:

  | `--volume` | `events.jsonl` (bytes) | bytes/evento | total dos 7 arquivos (bytes) |
  |---:|---:|---:|---:|
  | 50.000 | 6.460.179 | 129,20 | 10.149.418 |
  | 500.000 | 64.948.403 | 129,90 | 97.046.437 |
  | 5.000.000 | 653.947.457 | 130,79 | 983.935.213 |

  A taxa fica entre 129 e 131 bytes por evento (cresce um pouco porque
  `product_id` ganha dígitos com mais produtos). Logo, a extrapolação linear é
  justa: com 196,79 bytes de dataset por evento (983.935.213 / 5.000.000),
  **1 TB de dataset** corresponde a 10^12 / 196,79 ≈ **5,08 bilhões de
  eventos** (`--volume` ≈ 1.016 vezes o padrão); e **1 TB só de
  `events.jsonl`** (o cenário de custo de `aws-lab/nuvem.md`) corresponde a
  10^12 / 130,79 ≈ **7,65 bilhões de eventos**.
- **Uma máquina não acompanha esse crescimento.** O gerador, que materializa
  tudo em memória num único processo, levou 2,6 s para 50 mil eventos,
  11,7 s para 500 mil e 252,7 s para 5 milhões: 10 vezes mais dados custaram
  21,6 vezes mais tempo entre os dois últimos pontos. A leitura do
  `events.jsonl` inteiro com `pyarrow.json` levou 4,518 s, isto é, 144,7 MB/s;
  só para interpretar 1 TB de JSONL nesse ritmo seriam 10^12 / 144,7·10^6 ≈
  6.909 s ≈ **1,9 hora** num processo, antes de qualquer junção ou agregação.

### 1.2 Variedade (confirmada)

- **4 formatos** em 7 arquivos: JSON Lines (`events`, `reviews`), array JSON
  indentado (`products.json`), Parquet colunar (`events`, `products`,
  `features`) e texto puro (`titles.txt`).
- **3 graus de estrutura**: estruturado e tipado (Parquet), semiestruturado
  (JSON, sem schema imposto) e não estruturado (texto livre das reviews e dos
  títulos, que só vira dado depois de tokenizado nos estágios `wordcount` e
  `nlp`).
- A mesma informação muda muito de custo conforme o formato: o
  `events.jsonl` é **7,38 vezes** maior que o `events.parquet`
  (653.947.457 / 88.591.951) e o `products.json` é **14,4 vezes** maior que o
  `products.parquet` (35.255.819 / 2.448.535). Ler só a coluna `event_type`
  do Parquet levou 0,138 s contra 4,518 s do JSONL inteiro (**32,7 vezes**
  mais rápido); o Parquet completo levou 0,440 s (10,3 vezes). Na amostra a
  razão JSONL/Parquet é só 1,33 (7.730 / 5.798), porque o rodapé de metadados
  do Parquet pesa mais que os dados: o ganho colunar só aparece em volume.

### 1.3 Veracidade (confirmada: os dados exigem validação)

O dataset gerado é limpo em chaves e tipos, mas tem problemas de coerência que
afetam as análises:

| Indicador (escala) | Valor medido | Consequência |
|---|---:|---|
| `event_id` duplicados | 0 de 5.000.000 | a regra de deduplicação da silver continua necessária para dados reais (reenvio de eventos), mas não remove nada aqui |
| nulos em `events` | 0 | idem |
| preços ≤ 0 | 0 | idem |
| `price_ratio` (preço do evento / preço de catálogo) | 0,8997 a 1,1004 | o preço do evento difere do catálogo em até ±10%: a receita deve usar `events.price`, como pede o contrato, e não o preço do produto |
| produtos cujo substantivo do título não combina com a categoria (ex.: "livro" em `eletronicos`) | 181.100 de 250.000 (**72,44%**) | o título não serve para inferir categoria; análises por categoria dependem do campo `category`, cuja qualidade não dá para conferir |
| textos distintos nas reviews | 9 em 1.250.000 | o vocabulário é artificial: o sentimento por léxico parece perfeito aqui e seria pior com texto real |
| cobertura da amostra | 3 de 5 categorias, 39 de 50 usuários | a amostra de 60 eventos não representa o domínio; resultados da amostra não se generalizam |

O critério "substantivo combina com a categoria" está definido em
`CATEGORIA_PLAUSIVEL` no script (fone/monitor → eletronicos, livro → livros,
panela/cadeira → casa, tenis/camiseta/mochila → esporte ou moda).

### 1.4 Valor (confirmado)

Os dados respondem perguntas de negócio diretas (escala):

- **Funil**: 3.002.011 `view` (60,04%), 1.497.651 `add_to_cart` (29,95%) e
  500.338 `purchase` (10,01%). A conversão compra/visualização é
  500.338 / 3.002.011 = **16,67%** e compra/carrinho = 33,41%.
- **Receita**: soma de `price` das compras = **127.579.287,65** (unidade
  monetária não informada nos dados), com ticket médio de
  127.579.287,65 / 500.338 = **254,99** por compra.
- **Cliente**: são só **50 usuários distintos** (`user_id` 1000 a 1049), com
  média de **100.000 eventos por usuário**. Cada usuário tem um histórico
  longo e detalhado: ótimo para segmentação e recomendação, e exatamente por
  isso um risco de privacidade (seção 3).
- **Catálogo e opinião**: 250.000 produtos em 5 categorias e 5 marcas
  (só 200 títulos distintos) e 1.250.000 reviews com nota média 3,0005.

### 1.5 Velocidade (não confirmada pelos dados)

O `ts` do gerador é uma sequência fixa de **1 evento a cada 60 s**: os
5.000.000 de eventos vão de 2024-01-01 00:00:00 a 2033-07-04 05:19:00 UTC
(299.999.940 s ≈ 3.472,2 dias ≈ 9,5 anos), o que dá **0,0167 evento/s, ou
1.440 eventos por dia**. Essa taxa é pequena: o mesmo processo que mediu as
métricas interpreta o JSONL a 5.000.000 / 4,518 ≈ 1,1 milhão de eventos/s.
Mesmo se os 5 milhões chegassem em um único dia, seriam 5.000.000 / 86.400 ≈
57,9 eventos/s. Por isso **não usamos velocidade para justificar Big Data**.
Tratamos os eventos como fluxo no estágio `stream` porque é o modelo natural
de um marketplace (eventos chegam continuamente), não porque a taxa atual
exija.

## 2. Estratégia de escalabilidade

**Escolha: escala horizontal, com armazenamento em objeto (S3) separado do
processamento distribuído (Spark no AWS Glue) e dados em formato colunar
particionado (Parquet) nas camadas silver e gold.**

Justificativa ligada aos números acima:

1. **Processamento horizontal (Spark/Glue).** Um processo leva cerca de 1,9 h
   só para interpretar 1 TB de JSONL (seção 1.1), e o gerador mostrou que
   manter tudo em memória numa máquina cresce mais que linearmente. O Spark
   divide os arquivos em partições processadas em paralelo por vários
   workers. As etapas sem *shuffle* (leitura, validação, filtro) são
   independentes por partição, então mais workers do Glue (DPUs) reduzem o
   tempo de parede delas; agregações e junções pagam o *shuffle* pela rede e
   escalam menos que isso (o ganho real precisa ser medido no Glue). O mesmo código PySpark roda localmente sobre a amostra
   e no Glue sobre o volume cheio.
2. **Armazenamento em objeto (S3) no lugar de HDFS.** O S3 escala sem
   gerenciar nós nem NameNode, é pago por GB armazenado e permite desligar o
   processamento quando não há job (o Glue cobra só pelo tempo de execução).
   A camada raw fica imutável e barata; silver e gold são recriáveis.
3. **Colunar + compressão.** O Parquet reduziu os eventos em 7,38 vezes e a
   leitura de uma coluna foi 32,7 vezes mais rápida que o JSONL. No Athena, que
   cobra por volume escaneado, isso vira custo menor diretamente.
4. **Particionamento por data, ajustado ao volume.** Partições por `ano_mes`
   (derivado de `ts`) permitem ao Athena e ao Spark pular dados fora do
   período consultado. Mas o volume atual pede cautela: os eventos em escala
   cobrem 115 meses; particionar o Parquet de 88.591.951 bytes por mês daria
   ≈ 770 KB por partição, arquivos pequenos demais (cada arquivo custa uma
   requisição e uma tarefa). Para 5 milhões de eventos, particionamos por
   ano (10 partições, de 2024 a 2033, ≈ 8,9 MB em média: 88.591.951 / 10); a partição mensal passa a valer a pena
   no cenário de 1 TB.

Trade-offs aceitos:

| Ganho | Custo |
|---|---|
| Escala até TB sem trocar de máquina | Para os 938 MiB atuais, uma máquina basta: o script de métricas leu e agregou tudo em 18 s. O Spark/Glue tem partida de minutos e sobrecarga de JVM, que domina em volumes pequenos |
| S3 separa armazenamento e processamento | sem localidade de dados: cada leitura atravessa a rede (o HDFS leva o processamento até o bloco, seção 4) |
| Parquet comprimido e tipado | escrita mais cara e arquivo imutável: atualizar ou apagar uma linha exige reescrever o arquivo (relevante para o direito de eliminação, seção 3) |
| Particionamento reduz o escaneamento | partição demais gera arquivos pequenos; a chave precisa acompanhar as consultas mais comuns |
| Glue gerenciado | menos controle de versão e configuração do Spark, e dependência das permissões da `LabRole` no Learner Lab |

Alternativa considerada: **escala vertical** (uma VM grande com pandas/pyarrow
ou DuckDB). É mais simples e mais rápida no volume atual, mas tem teto de
memória e de disco, vira ponto único de falha e não acompanha a extrapolação
para TB.

## 3. Riscos éticos e de privacidade

### 3.1 Quais dados exigem cuidado

| Dado | Por que é sensível | Norma |
|---|---|---|
| `user_id` em `events` | identifica uma pessoa natural **identificável** pela empresa (que tem o cadastro). Pseudonimizado **não é anonimizado**: continua sendo dado pessoal | LGPD (Lei 13.709/2018), art. 5º, I (dado pessoal) e art. 13, §4º (pseudonimização: a informação adicional fica mantida separadamente) |
| histórico de `view`/`add_to_cart`/`purchase` com `ts` e `price` | permite **perfilamento** comportamental (hábitos de horário, renda presumida pelo ticket, interesses). Com 50 usuários e 100.000 eventos cada, o perfil individual é muito detalhado | LGPD, art. 12, §2º (dados usados para formar perfil comportamental de pessoa identificada são pessoais) e art. 20 (revisão de decisões automatizadas, inclusive perfis de consumo e crédito) |
| texto livre das reviews | o cliente pode escrever nome, telefone, endereço, CPF ou até dado sensível (ex.: saúde: "comprei para meu tratamento de ...") | LGPD, art. 5º, II e art. 11 (dado sensível) |
| `revenue_by_user.csv` (estágio `rdd`) | é a receita **por pessoa**: saída individualizada, não agregado | LGPD, art. 6º, III (necessidade) |
| dados na região `us-east-1` | o armazenamento e o processamento ficam nos EUA | LGPD, art. 33 (transferência internacional) |
| registros de acesso à aplicação | o Marco Civil obriga guardar registros de acesso a aplicações por 6 meses, o que conflita com descartar cedo | Lei 12.965/2014, art. 15 |

Ponto que os dados mostram: o `user_id` vai de 1000 a 1049, **50 valores
possíveis**. Um hash simples (SHA-256 do id, sem segredo) seria revertido
testando os 50 valores; mesmo com milhões de clientes, o espaço de ids
sequenciais é pequeno o bastante para força bruta. Por isso a pseudonimização
precisa de **segredo**, não só de hash.

### 3.2 Medidas que adotaríamos

1. **Base legal e finalidade** (LGPD, arts. 6º, I e 7º): eventos de compra
   tratados para execução do contrato (art. 7º, V); análises de funil e
   recomendação com legítimo interesse (arts. 7º, IX e 10), com teste de
   balanceamento documentado; e relatório de impacto (RIPD, art. 38) para o
   modelo de ML, por envolver perfilamento.
2. **Minimização** (art. 6º, III): a silver e a gold guardam só as colunas
   usadas; a gold de negócio é agregada por categoria/marca/mês e não tem
   `user_id`. A API publica só agregados por categoria.
3. **Pseudonimização com segredo**: `user_hash = HMAC-SHA256(chave, user_id)`
   (ou SHA-256 com *salt* secreto), com a chave em variável de ambiente ou
   AWS Secrets Manager, nunca no repositório. A tabela que liga hash e
   `user_id` fica separada e com acesso restrito (art. 13, §4º). É o que faz
   a `dim_usuario` do modelo dimensional.
4. **Anonimização dos agregados** (art. 12): suprimir grupos com menos de *k*
   usuários distintos (ex.: *k* = 10) antes de publicar. Com 50 usuários, um
   recorte categoria × marca × hora pode isolar uma pessoa.
5. **Texto livre**: mascarar padrões de PII (e-mail, telefone, CPF, CEP)
   por expressão regular já na silver; o modelo de sentimento só precisa dos
   tokens do léxico.
6. **Segurança** (art. 46): bucket privado com *Block Public Access*;
   criptografia em repouso (SSE-S3 ou SSE-KMS) e em trânsito (TLS; política
   do bucket negando `aws:SecureTransport = false`); IAM de menor privilégio
   (só leitura em `raw/`, escrita em `silver/`/`gold/`, ver `aws-lab/nuvem.md`);
   logs sem `user_id`; plano de comunicação de incidente (art. 48).
7. **Retenção e eliminação** (arts. 15, 16 e 18, VI): regra de ciclo de vida
   do S3 para a raw (ex.: 6 meses, alinhado ao Marco Civil), silver/gold
   reprocessáveis. Para atender o pedido de eliminação de um titular em
   arquivos Parquet imutáveis: apagar a linha da tabela de correspondência
   (o hash deixa de ser ligável à pessoa) e reprocessar as partições afetadas
   na próxima carga; numa evolução, formato de tabela com exclusão por linha
   (Apache Iceberg, suportado por Glue e Athena).
8. **Não discriminação e transparência** (art. 6º, IX e VI; art. 20):
   `user_bucket` e preço não devem ser usados para decisões automatizadas que
   prejudiquem o cliente (ex.: preço dinâmico por perfil) sem revisão humana
   e explicação dos critérios.

## 4. Seção extra: HDFS

Cenário: o `events.jsonl` em escala, de **653.947.457 bytes** (medido), num
HDFS com bloco de **128 MB = 134.217.728 bytes** (`dfs.blocksize`) e fator de
replicação **3** (`dfs.replication`).

**Número de blocos**

```
653.947.457 / 134.217.728 = 4,872...
blocos = ceil(4,872...) = 5
  4 blocos cheios: 4 × 134.217.728 = 536.870.912 bytes
  último bloco:    653.947.457 − 536.870.912 = 117.076.545 bytes (≈ 111,65 MiB)
```

**Réplicas e espaço bruto**

```
réplicas de bloco = 5 × 3 = 15
espaço bruto      = 653.947.457 × 3 = 1.961.842.371 bytes ≈ 1.870,96 MiB ≈ 1,83 GiB
```

O último bloco ocupa no disco só os 117.076.545 bytes que contém: o HDFS não
preenche o bloco até 128 MB. Se cada bloco ocupasse 128 MB inteiros, a conta
daria 5 × 134.217.728 × 3 = 2.013.265.920 bytes, superestimando em
51.423.549 bytes (≈ 49,04 MiB). Para comparação, o `events.parquet`
(88.591.951 bytes) cabe em **1 bloco** e ocuparia 265.775.853 bytes brutos.

**O que cada parâmetro garante**

- **Tamanho do bloco (128 MB): paralelismo e localidade.** Cada bloco é uma
  unidade de leitura independente: o arquivo vira 5 *input splits* e até 5
  tarefas *map* processam o arquivo em paralelo (o leitor de linhas do
  Hadoop trata a linha que atravessa a fronteira entre blocos). O escalonador
  tenta rodar cada tarefa num nó que já tem uma réplica do bloco (**localidade
  de dados**), levando o processamento até o dado em vez de mover 128 MB pela
  rede. Blocos grandes também reduzem o custo de busca no disco em relação à
  leitura sequencial e mantêm baixo o número de objetos no NameNode.
- **Fator de replicação (3): tolerância a falhas e disponibilidade.** Cada
  bloco existe em 3 DataNodes; o arquivo continua legível com a perda de até
  **2 nós** que tenham réplicas do mesmo bloco, e o NameNode recria as
  réplicas que faltam. Com *rack awareness*, a política padrão põe uma réplica
  num rack e as outras duas em nós diferentes de outro rack: a queda de um
  rack inteiro não perde dados, sem pagar tráfego entre racks para todas as
  cópias. As 3 réplicas também dão ao escalonador 3 nós possíveis para
  localidade.
- **Custos.** O armazenamento triplica (1.961.842.371 bytes para um arquivo de
  653.947.457). No Hadoop 3, *erasure coding* (ex.: RS-6-3) reduz a sobra para
  1,5 vez, com mais CPU e rede na reconstrução. Cada arquivo e bloco ocupa
  memória no NameNode (regra prática da documentação de Hadoop/Cloudera:
  cerca de 150 bytes por objeto): 1 arquivo + 5 blocos são irrelevantes, mas
  gravar os 5.000.000 de eventos como 5.000.000 de arquivos pequenos seria
  5.000.000 × 2 objetos × 150 bytes ≈ 1,5 GB de memória do NameNode só em
  metadados: é o problema dos arquivos pequenos, o mesmo que limita o
  particionamento fino na seção 2.
- **Em 1 TB** (10^12 bytes de JSONL): ceil(10^12 / 134.217.728) = 7.451 blocos,
  22.353 réplicas e 3 TB brutos.
