-- =============================================================================
-- MercadoFacil: modelo dimensional (esquema estrela)
-- Justificativas em docs/modelo-dimensional.md.
--
-- Dialeto: SQL padrão no estilo PostgreSQL 13+ (tipos, PK/FK, CHECK, janelas).
-- A consulta analítica do fim usa só SQL ANSI (CASE, NULLIF, RANK() OVER) e
-- roda também no Amazon Athena (Trino). No Athena não existem PK/FK nem
-- CHECK: a versão "EXTERNAL TABLE" da fato está comentada no fim do arquivo.
-- O DDL e a consulta foram executados sobre a amostra (data/amostra) num
-- SQLite em memória para conferir sintaxe e resultado (ver o .md).
-- =============================================================================

-- -----------------------------------------------------------------------------
-- Dimensão de tempo (grão: 1 linha por hora)
-- sk_tempo = AAAAMMDDHH (chave substituta "inteligente", estável e ordenável)
-- -----------------------------------------------------------------------------
CREATE TABLE dim_tempo (
    sk_tempo        INTEGER      NOT NULL PRIMARY KEY,  -- ex.: 2024010113
    data            DATE         NOT NULL,
    ano             SMALLINT     NOT NULL,
    trimestre       SMALLINT     NOT NULL CHECK (trimestre BETWEEN 1 AND 4),
    mes             SMALLINT     NOT NULL CHECK (mes BETWEEN 1 AND 12),
    ano_mes         CHAR(7)      NOT NULL,              -- 'AAAA-MM'
    dia             SMALLINT     NOT NULL,
    hora            SMALLINT     NOT NULL CHECK (hora BETWEEN 0 AND 23),
    dia_semana      SMALLINT     NOT NULL,              -- 1 = segunda ... 7 = domingo (ISO)
    nome_dia_semana VARCHAR(10)  NOT NULL,
    fim_de_semana   BOOLEAN      NOT NULL,
    periodo_dia     VARCHAR(10)  NOT NULL               -- madrugada, manha, tarde, noite
);

-- -----------------------------------------------------------------------------
-- Dimensão de produto (SCD tipo 2: preço e categoria mudam com o tempo)
-- -----------------------------------------------------------------------------
CREATE TABLE dim_produto (
    sk_produto      INTEGER       NOT NULL PRIMARY KEY, -- chave substituta (1 por versão)
    product_id      INTEGER       NOT NULL,             -- chave natural (catálogo)
    title           VARCHAR(200)  NOT NULL,
    category        VARCHAR(50)   NOT NULL,
    brand           VARCHAR(50)   NOT NULL,
    preco_catalogo  NUMERIC(12,2) NOT NULL CHECK (preco_catalogo > 0),
    faixa_preco     VARCHAR(20)   NOT NULL,             -- ex.: 'ate 100', '100-250', 'acima 250'
    valido_de       TIMESTAMP     NOT NULL,
    valido_ate      TIMESTAMP     NOT NULL,             -- '9999-12-31' na versão vigente
    versao_atual    BOOLEAN       NOT NULL,
    CONSTRAINT uq_produto_versao UNIQUE (product_id, valido_de)
);
CREATE INDEX ix_dim_produto_nk ON dim_produto (product_id, versao_atual);

-- -----------------------------------------------------------------------------
-- Dimensão de usuário (pseudonimizada: o user_id bruto não entra no DW)
-- -----------------------------------------------------------------------------
CREATE TABLE dim_usuario (
    sk_usuario      INTEGER      NOT NULL PRIMARY KEY,
    user_hash       CHAR(64)     NOT NULL UNIQUE,       -- HMAC-SHA256(chave secreta, user_id), hex
    user_bucket     SMALLINT     NOT NULL CHECK (user_bucket BETWEEN 0 AND 9)
);

-- -----------------------------------------------------------------------------
-- Dimensão de tipo de evento (etapas do funil)
-- -----------------------------------------------------------------------------
CREATE TABLE dim_tipo_evento (
    sk_tipo_evento  SMALLINT     NOT NULL PRIMARY KEY,
    event_type      VARCHAR(20)  NOT NULL UNIQUE,       -- chave natural
    etapa_funil     SMALLINT     NOT NULL,              -- 1 view, 2 add_to_cart, 3 purchase
    descricao       VARCHAR(60)  NOT NULL,
    gera_receita    BOOLEAN      NOT NULL
);

INSERT INTO dim_tipo_evento (sk_tipo_evento, event_type, etapa_funil, descricao, gera_receita) VALUES
    (1, 'view',        1, 'visualizacao da pagina do produto', FALSE),
    (2, 'add_to_cart', 2, 'inclusao no carrinho',              FALSE),
    (3, 'purchase',    3, 'compra concluida',                  TRUE);

-- -----------------------------------------------------------------------------
-- Fato principal: 1 linha por evento (event_id)
-- -----------------------------------------------------------------------------
CREATE TABLE fato_evento (
    event_id        VARCHAR(20)   NOT NULL PRIMARY KEY, -- dimensão degenerada (chave natural)
    sk_tempo        INTEGER       NOT NULL REFERENCES dim_tempo (sk_tempo),
    sk_produto      INTEGER       NOT NULL REFERENCES dim_produto (sk_produto),
    sk_usuario      INTEGER       NOT NULL REFERENCES dim_usuario (sk_usuario),
    sk_tipo_evento  SMALLINT      NOT NULL REFERENCES dim_tipo_evento (sk_tipo_evento),
    ts_evento       TIMESTAMP     NOT NULL,             -- instante exato (UTC), derivado de ts
    preco_evento    NUMERIC(12,2) NOT NULL CHECK (preco_evento > 0),
    razao_preco     NUMERIC(8,4)  NOT NULL,             -- preco_evento / preco_catalogo (não aditiva)
    quantidade      SMALLINT      NOT NULL DEFAULT 1 CHECK (quantidade = 1),
    flag_compra     SMALLINT      NOT NULL CHECK (flag_compra IN (0, 1)),
    receita         NUMERIC(12,2) NOT NULL CHECK (receita >= 0)  -- preco_evento se purchase, senão 0
);
CREATE INDEX ix_fato_evento_tempo   ON fato_evento (sk_tempo);
CREATE INDEX ix_fato_evento_produto ON fato_evento (sk_produto);

-- -----------------------------------------------------------------------------
-- Fato secundária: 1 linha por review (review_id)
-- Reviews não têm usuário nem data na origem: só se ligam ao produto.
-- -----------------------------------------------------------------------------
CREATE TABLE fato_review (
    review_id       VARCHAR(20)   NOT NULL PRIMARY KEY, -- dimensão degenerada
    sk_produto      INTEGER       NOT NULL REFERENCES dim_produto (sk_produto),
    rating          SMALLINT      NOT NULL CHECK (rating BETWEEN 1 AND 5),
    qtd_tokens      SMALLINT      NOT NULL,
    tokens_positivos SMALLINT     NOT NULL,
    tokens_negativos SMALLINT     NOT NULL,
    sentimento      VARCHAR(3)    NOT NULL CHECK (sentimento IN ('pos', 'neu', 'neg')),
    quantidade      SMALLINT      NOT NULL DEFAULT 1
);
CREATE INDEX ix_fato_review_produto ON fato_review (sk_produto);

-- =============================================================================
-- Consulta analítica
-- Pergunta de negócio: "Em cada mês, quais pares categoria x marca convertem
-- melhor? Para cada par: visualizações, compras, taxa de conversão
-- (compras / visualizações), receita, ticket médio e a posição da categoria
-- x marca no ranking de receita do mês."
-- =============================================================================
WITH funil AS (
    SELECT
        t.ano_mes,
        p.category,
        p.brand,
        SUM(CASE WHEN te.event_type = 'view' THEN f.quantidade ELSE 0 END) AS visualizacoes,
        SUM(CASE WHEN te.event_type = 'add_to_cart' THEN f.quantidade ELSE 0 END) AS carrinhos,
        SUM(f.flag_compra) AS compras,
        SUM(f.receita) AS receita
    FROM fato_evento f
    JOIN dim_tempo t        ON t.sk_tempo = f.sk_tempo
    JOIN dim_produto p      ON p.sk_produto = f.sk_produto
    JOIN dim_tipo_evento te ON te.sk_tipo_evento = f.sk_tipo_evento
    GROUP BY t.ano_mes, p.category, p.brand
)
SELECT
    ano_mes,
    category,
    brand,
    visualizacoes,
    carrinhos,
    compras,
    ROUND(100.0 * compras / NULLIF(visualizacoes, 0), 2) AS taxa_conversao_pct,
    ROUND(receita, 2) AS receita,
    ROUND(receita / NULLIF(compras, 0), 2) AS ticket_medio,
    RANK() OVER (PARTITION BY ano_mes ORDER BY receita DESC) AS rank_receita_mes
FROM funil
ORDER BY ano_mes, rank_receita_mes, category, brand;

-- =============================================================================
-- Variante para Amazon Athena (tabela externa sobre Parquet no S3, particionada
-- por ano_mes). Sem PK/FK/CHECK: a integridade é garantida pelo job na silver.
-- =============================================================================
-- CREATE EXTERNAL TABLE fato_evento (
--     event_id       STRING,
--     sk_tempo       INT,
--     sk_produto     INT,
--     sk_usuario     INT,
--     sk_tipo_evento SMALLINT,
--     ts_evento      TIMESTAMP,
--     preco_evento   DECIMAL(12,2),
--     razao_preco    DECIMAL(8,4),
--     quantidade     SMALLINT,
--     flag_compra    SMALLINT,
--     receita        DECIMAL(12,2)
-- )
-- PARTITIONED BY (ano_mes STRING)
-- STORED AS PARQUET
-- LOCATION 's3://<bucket>/gold/dw/fato_evento/'
-- TBLPROPERTIES ('parquet.compression' = 'SNAPPY');
