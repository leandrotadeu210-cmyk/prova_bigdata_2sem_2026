# Visualização

Os gráficos são gerados por `scripts/gerar_graficos.py`, a partir das saídas
do pipeline sobre a amostra (seed 42): `dashboard_dataset.csv` (estágio
`viz`), `pipeline_summary.json` e `sentiment.csv`.

```bash
./run.sh pipeline --input data/amostra --output saida/pipeline_summary.json --artefatos saida
python scripts/gerar_graficos.py --artefatos saida --dados data/amostra --saida docs/img
```

Decisões comuns aos três gráficos:

- **Destaque com parcimônia:** só o item mais importante recebe cor (azul) e o resto fica em cinza.
- **Rótulos diretos:** os valores ficam escritos sobre as barras, sem legenda para ler à parte.
- **Formato brasileiro:** números com vírgula decimal e "R$".

## Gráfico 1: Quais categorias concentram a receita?

![Receita por categoria](img/receita_por_categoria.png)

**Pergunta de negócio:** onde está o faturamento e quanto depende de uma única
categoria?

**Leitura:** na amostra, `livros` gera R$ 885,52, ou 48,76% da receita de
R$ 1.816,26. Livros e eletrônicos somam 86,18%, e `moda` fica com 13,83%. As
categorias `casa` e `esporte` não têm compras na amostra.

**Por que barras horizontais ordenadas:**

- comparar comprimentos sobre uma base comum é a tarefa visual mais precisa;
- a ordenação pelo `rank` deixa o ranking evidente;
- a barra horizontal acomoda nomes de categoria longos sem girar o texto;
- a participação (`pct_share`) vai no rótulo, em vez de um gráfico de pizza,
  porque fatias com ângulos parecidos (37% contra 49%) são difíceis de comparar.

## Gráfico 2: Onde o funil perde clientes?

![Funil de eventos](img/funil_eventos.png)

**Pergunta de negócio:** de cada 100 visualizações, quantas viram carrinho e
quantas viram compra?

**Leitura:** dos 40 eventos `view` da amostra, há 14 `add_to_cart` (35% das
views) e 6 `purchase` (15%). A maior perda está entre visualizar e colocar no
carrinho. Na escala, a proporção é 3.002.011 : 1.497.651 : 500.338, ou seja,
50% e 16,7% das views (ver `docs/fundamentos.md`).

**Por que colunas em sequência:**

- o funil é uma sequência ordenada de etapas;
- colunas com a mesma escala mostram a queda absoluta, e o rótulo traz a taxa relativa às views;
- não usei o "funil" trapezoidal porque ele distorce as áreas.

## Gráfico 3: O sentimento calculado concorda com a nota do cliente?

![Sentimento por rating](img/sentimento_por_rating.png)

**Pergunta de negócio:** o classificador por léxico pode substituir a leitura
das reviews quando o cliente não dá nota?

**Leitura:** nas 15 reviews da amostra, todas as notas 1 e 2 saem `neg`, as
notas 3 saem `neu` e as notas 4 saem `pos`, ou seja, concordância de 100%.
Essa concordância é um efeito do gerador, que tem só 9 frases fixas (ver as
limitações em `docs/analise.md`).

**Por que barras empilhadas:**

- o rating é ordinal e fica no eixo x;
- as cores mostram a composição de sentimentos em cada nota;
- uma matriz de confusão em mapa de calor seria a alternativa, mas com 15
  reviews as barras mostram também o volume por nota.
