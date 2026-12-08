# Modelo dimensional da MercadoFacil

DDL completo e consulta analítica: [`modelo-dimensional.sql`](modelo-dimensional.sql).

## 1. Processo de negócio e perguntas

O processo central é a **jornada de compra**: cada interação do cliente com um
produto (`view → add_to_cart → purchase`). As perguntas que o modelo precisa
responder:

- quanto cada categoria e marca fatura, por mês;
- como está o funil (visualização → carrinho → compra) por categoria, marca,
  faixa de preço e horário;
- o que os clientes acham dos produtos (nota e sentimento das reviews).

Escolhemos o **esquema estrela** (fatos no centro, dimensões desnormalizadas
ao redor) em vez de um floco de neve: as dimensões são pequenas (categoria e
marca cabem como colunas de `dim_produto`), as consultas ficam com uma junção
por dimensão e o Athena/Spark lida melhor com poucas junções largas.

## 2. Diagrama

```mermaid
erDiagram
    dim_tempo ||--o{ fato_evento : "sk_tempo"
    dim_produto ||--o{ fato_evento : "sk_produto"
    dim_usuario ||--o{ fato_evento : "sk_usuario"
    dim_tipo_evento ||--o{ fato_evento : "sk_tipo_evento"
    dim_produto ||--o{ fato_review : "sk_produto"

    fato_evento {
        varchar event_id PK "dimensão degenerada"
        int sk_tempo FK
        int sk_produto FK
        int sk_usuario FK
        smallint sk_tipo_evento FK
        timestamp ts_evento
        numeric preco_evento
        numeric razao_preco
        smallint quantidade
        smallint flag_compra
        numeric receita
    }
    fato_review {
        varchar review_id PK "dimensão degenerada"
        int sk_produto FK
        smallint rating
        smallint qtd_tokens
        smallint tokens_positivos
        smallint tokens_negativos
        varchar sentimento
        smallint quantidade
    }
    dim_tempo {
        int sk_tempo PK "AAAAMMDDHH"
        date data
        smallint ano
        smallint trimestre
        smallint mes
        char ano_mes
        smallint dia
        smallint hora
        smallint dia_semana
        varchar nome_dia_semana
        boolean fim_de_semana
        varchar periodo_dia
    }
    dim_produto {
        int sk_produto PK "1 por versão (SCD2)"
        int product_id "chave natural"
        varchar title
        varchar category
        varchar brand
        numeric preco_catalogo
        varchar faixa_preco
        timestamp valido_de
        timestamp valido_ate
        boolean versao_atual
    }
    dim_usuario {
        int sk_usuario PK
        char user_hash "HMAC-SHA256 do user_id"
        smallint user_bucket
    }
    dim_tipo_evento {
        smallint sk_tipo_evento PK
        varchar event_type "chave natural"
        smallint etapa_funil
        varchar descricao
        boolean gera_receita
    }
```

## 3. Grão

| Fato | Grão | Por quê |
|---|---|---|
| `fato_evento` | **1 linha por evento** (`event_id`) | é o grão mais fino que a origem oferece (atômico). Qualquer agregado (dia, mês, categoria, usuário) sai dele, e o funil precisa de cada etapa separada. Agregar já na carga (ex.: 1 linha por produto/dia) perderia a ordem das etapas e o vínculo com o usuário, e não poderia ser "desagregado" depois |
| `fato_review` | **1 linha por review** (`review_id`) | a review é outro processo (opinião, não navegação), com outra cardinalidade (1 review para cada 4 eventos no gerador) e sem `user_id` nem data. Misturá-la na `fato_evento` criaria linhas com metade das colunas nulas |

Volumes esperados no dataset em escala (medidos com
`scripts/metricas_fundamentos.py`, ver `docs/fundamentos.md`): `fato_evento`
com 5.000.000 linhas, `fato_review` com 1.250.000, `dim_produto` com 250.000
versões iniciais, `dim_usuario` com 50 linhas e `dim_tipo_evento` com 3. A
`dim_tempo` no grão de hora cobre de 2024-01-01 00h a 2033-07-04 05h:
⌊299.999.940 s / 3.600⌋ + 1 = **83.334 linhas**.

## 4. Dimensões

| Dimensão | Chave substituta | Chave natural | Atributos | Decisões |
|---|---|---|---|---|
| `dim_tempo` | `sk_tempo` = `AAAAMMDDHH` (inteiro) | o próprio instante, truncado na hora | data, ano, trimestre, mês, `ano_mes`, dia, hora, dia da semana, fim de semana, período do dia | derivada de `ts` (epoch em segundos, UTC). **Grão de hora**, não de minuto: o gerador produz 1 evento por minuto, então uma dimensão por minuto teria 1 linha por evento (5.000.000) e não agruparia nada; por hora são 83.334 linhas. O instante exato fica na fato (`ts_evento`). A chave "inteligente" AAAAMMDDHH é estável entre cargas e ordenável, o que simplifica partições |
| `dim_produto` | `sk_produto` (sequencial, 1 por versão) | `product_id` | `title`, `category`, `brand`, `preco_catalogo`, `faixa_preco`, `valido_de`, `valido_ate`, `versao_atual` | **SCD tipo 2** (ver 4.1) |
| `dim_usuario` | `sk_usuario` (sequencial) | `user_hash` (o `user_id` não entra no DW) | `user_bucket` (`user_id % 10`, o mesmo de `features.parquet`) | **pseudonimizada**: `user_hash = HMAC-SHA256(chave secreta, user_id)`. Com só 50 ids possíveis (1000 a 1049), um hash sem segredo seria revertido por tentativa. A tabela de correspondência hash ↔ `user_id` fica fora do DW, com acesso restrito; apagá-la atende pedidos de eliminação (LGPD, ver `docs/fundamentos.md`). SCD tipo 1: não há atributo histórico |
| `dim_tipo_evento` | `sk_tipo_evento` (1, 2, 3) | `event_type` | `etapa_funil`, `descricao`, `gera_receita` | dimensão pequena e estática (carregada no próprio DDL). Guarda a ordem do funil, que a string `event_type` não tem, e evita repetir a regra "só `purchase` gera receita" em cada consulta |

Por que **chaves substitutas** em vez das naturais: (1) o SCD 2 exige uma
chave por versão do produto, e `product_id` se repete entre versões; (2)
isolam o DW de mudanças na origem (renumeração de produtos, troca do id do
usuário); (3) inteiros pequenos tornam a fato menor e as junções mais
baratas que `VARCHAR`; (4) no caso do usuário, a chave natural é dado pessoal
e não deve circular no DW. As chaves naturais ficam nas dimensões para a
carga localizar a linha certa.

### 4.1 Por que SCD tipo 2 em `dim_produto`

Preço e categoria de um produto mudam ao longo do tempo, e as perguntas de
receita por categoria precisam da categoria **vigente na data da venda**:

- nos dados, o preço praticado no evento já difere do preço de catálogo em
  até ±10% (`price_ratio` medido entre 0,8997 e 1,1004 nos 5.000.000 de
  eventos): o catálogo é revisto, e a análise de faixa de preço precisa saber
  qual era o preço de tabela quando o evento aconteceu;
- 72,44% dos produtos (181.100 de 250.000) têm título incoerente com a
  categoria (ex.: "livro" em `eletronicos`). Uma recategorização do catálogo é
  provável; com SCD tipo 1 (sobrescrever), toda a receita histórica do
  produto "mudaria de categoria" e os relatórios passados deixariam de bater.

Com SCD tipo 2, cada mudança de `category`, `brand` ou `preco_catalogo` fecha a
versão atual (`valido_ate` = instante da mudança, `versao_atual = FALSE`) e
abre outra com nova `sk_produto`. Na carga da fato, o evento recebe a
`sk_produto` cuja vigência contém `ts_evento`
(`valido_de <= ts_evento < valido_ate`). `title` é tratado como tipo 1
(corrigir o texto não muda a análise). O custo é a dimensão crescer a cada
mudança e a carga ficar mais complexa (busca por intervalo), aceitável para
250.000 produtos.

## 5. Medidas

| Medida | Fato | Definição | Aditividade |
|---|---|---|---|
| `quantidade` | evento | sempre 1 | aditiva: `SUM` conta eventos em qualquer recorte |
| `flag_compra` | evento | 1 se `event_type = 'purchase'`, senão 0 | aditiva: `SUM` = nº de compras |
| `receita` | evento | `preco_evento` se compra, senão 0 | aditiva: `SUM` = receita (mesma regra do estágio `sql`) |
| `preco_evento` | evento | `events.price` (2 casas) | semiaditiva: somar só faz sentido filtrando o tipo de evento; nos demais casos usar média |
| `razao_preco` | evento | `preco_evento / preco_catalogo` (= `price_ratio`) | não aditiva: usar `AVG`, `MIN`, `MAX` |
| `rating` | review | nota de 1 a 5 | não aditiva: usar `AVG` e distribuição |
| `qtd_tokens`, `tokens_positivos`, `tokens_negativos` | review | contagens do estágio `nlp` | aditivas |
| `sentimento` | review | `pos`/`neu`/`neg` pela regra do estágio `nlp` | atributo (conta-se com `COUNT` por valor) |

Medidas derivadas, calculadas na consulta e não armazenadas: taxa de conversão
(`SUM(flag_compra) / visualizações`), ticket médio (`SUM(receita) /
SUM(flag_compra)`) e participação na receita. Guardar razões na fato levaria a
somas erradas em agregações.

`event_id` e `review_id` ficam na fato como **dimensões degeneradas**: não têm
atributos próprios, mas garantem a unicidade do grão (PK) e permitem rastrear
a linha até a silver e a raw.

## 6. Carga (a partir da silver)

1. `dim_tempo`: gerada para o intervalo de `ts` da silver (uma linha por hora).
2. `dim_tipo_evento`: estática (DDL).
3. `dim_usuario`: `user_hash` dos `user_id` novos; nova `sk_usuario` para cada hash inédito.
4. `dim_produto`: compara o catálogo novo com a versão vigente; atributos
   mudados geram nova versão (SCD 2).
5. `fato_evento`: eventos válidos da silver (já sem duplicatas de `event_id`,
   tipos fora do domínio e preços inválidos), com as chaves das dimensões
   buscadas por chave natural (e pela vigência, no produto).
6. `fato_review`: reviews com tokens e sentimento do estágio `nlp`; ligadas à
   versão **vigente** do produto, porque a review não tem data.

No Athena a fato é uma tabela externa Parquet particionada por `ano_mes`
(variante comentada no fim do `.sql`); com o volume atual a partição por ano
é suficiente (ver `docs/fundamentos.md`, seção 2).

## 7. Consulta analítica

**Pergunta de negócio:** *"Em cada mês, quais pares categoria × marca
convertem melhor? Para cada par: visualizações, carrinhos, compras, taxa de
conversão (compras / visualizações), receita, ticket médio e a posição no
ranking de receita do mês."*

Ela orienta onde investir em mídia (pares com muitas visualizações e
conversão baixa) e quais marcas negociar melhor (pares que lideram a receita).
A consulta completa está no fim de [`modelo-dimensional.sql`](modelo-dimensional.sql):
agrega a fato por `ano_mes`, `category` e `brand` com `SUM(CASE ...)`,
calcula as razões com `NULLIF` (evita divisão por zero) e ordena com
`RANK() OVER (PARTITION BY ano_mes ORDER BY receita DESC)`.

**Validação.** Carregamos a amostra (`data/amostra`, 60 eventos, 10 produtos,
15 reviews) num SQLite em memória, executamos o DDL do arquivo `.sql` sem
alterações (com `PRAGMA foreign_keys = ON`) e depois a consulta. Resultado
(a amostra cobre só uma hora de 2024-01, por isso há um único mês):

| ano_mes | category | brand | visualizacoes | carrinhos | compras | taxa_conversao_pct | receita | ticket_medio | rank_receita_mes |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|
| 2024-01 | livros | globex | 7 | 1 | 1 | 14.29 | 520.12 | 520.12 | 1 |
| 2024-01 | eletronicos | acme | 5 | 1 | 1 | 20.00 | 401.43 | 401.43 | 2 |
| 2024-01 | livros | acme | 3 | 3 | 1 | 33.33 | 365.40 | 365.40 | 3 |
| 2024-01 | eletronicos | umbrella | 8 | 3 | 1 | 12.50 | 278.15 | 278.15 | 4 |
| 2024-01 | moda | umbrella | 3 | 2 | 2 | 66.67 | 251.16 | 125.58 | 5 |
| 2024-01 | eletronicos | globex | 3 | 0 | 0 | 0.00 | 0.00 | (nulo) | 6 |
| 2024-01 | livros | soylent | 6 | 3 | 0 | 0.00 | 0.00 | (nulo) | 6 |
| 2024-01 | moda | initech | 5 | 1 | 0 | 0.00 | 0.00 | (nulo) | 6 |

Conferências: a soma da receita da fato (1.816,26, 6 compras em 60 eventos)
é igual à calculada direto no `events.parquet` pelo script de métricas, e a
receita por categoria na fato (eletronicos 679,58; livros 885,52; moda
251,16) segue a mesma regra do estágio `sql`. Leitura: `livros × globex`
lidera a receita com uma única compra cara, enquanto `moda × umbrella`
converte 66,67% das visualizações com ticket menor; com 60 eventos isso é só
ilustrativo, e a mesma consulta no dataset em escala daria 115 meses.

O estágio `dw` (top 5 categorias) é um caso particular desse modelo:
`SUM(receita)` agrupada só por `category`, com `RANK()` sem partição por mês.
