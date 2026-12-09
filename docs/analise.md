# Análise dos resultados

Resultados obtidos com o código deste repositório, seed 42, sobre:

- a **amostra** (`data/amostra`, 60 eventos);
- o **dataset em escala**: 5.000.000 eventos, 250.000 produtos e 1.250.000
  reviews, gerados com `python gerar_dados.py --modo escala --seed 42 --saida aws-lab/data/escala`.

## 1. Resultados

### Amostra (`pipeline_summary.json`)

```json
{
  "categorias_ranqueadas": ["livros", "eletronicos", "moda"],
  "event_counts": {"add_to_cart": 14, "purchase": 6, "view": 40},
  "ml_accuracy": 0.9444,
  "products_por_categoria": {"eletronicos": 4, "livros": 3, "moda": 3},
  "sentiment_counts": {"neg": 10, "neu": 3, "pos": 2},
  "top_category": "livros",
  "usuarios_com_receita": 6
}
```

| Categoria | Receita | Rank | Participação |
|---|---:|---:|---:|
| livros | 885,52 | 1 | 48,76% |
| eletronicos | 679,58 | 2 | 37,42% |
| moda | 251,16 | 3 | 13,83% |

- **Receita:** a receita total é R$ 1.816,26, concentrada em 6 dos 39 usuários
  ativos. Só 3 das 5 categorias aparecem na amostra.
- **Palavras mais frequentes:** `premium` e `umbrella` (4 cada).

### Escala (tempos medidos num notebook Windows, `local[*]`)

| Estágio | Resultado | Tempo |
|---|---|---:|
| `wordcount` (250 mil títulos) | `initech` 50.505, `ultra` 50.413, `premium` 50.288 | 3 s |
| `nosql` (250 mil produtos) | casa 50.240, eletronicos 50.217, moda 50.167, livros 49.879, esporte 49.497 | 15 s |
| `sql` (5M eventos × 250 mil produtos) | 5 categorias, total R$ 127.579.287,65 | 36 s |
| `rdd` (5M eventos JSONL) | 50 usuários com receita (todos) | 139 s |
| `ml` (5M linhas) | acurácia **0,8112** | 108 s |
| `nlp` (1,25M reviews) | neg 416.584, neu 416.760, pos 416.656 | 12 s |
| contagem por tipo (medida em `docs/fundamentos.md`) | view 3.002.011, add_to_cart 1.497.651, purchase 500.338 | n/a |

| Categoria | Receita | Rank | Participação |
|---|---:|---:|---:|
| casa | 25.766.547,13 | 1 | 20,20% |
| eletronicos | 25.745.953,17 | 2 | 20,18% |
| moda | 25.674.345,26 | 3 | 20,12% |
| livros | 25.315.759,77 | 4 | 19,84% |
| esporte | 25.076.682,32 | 5 | 19,66% |

**Leitura crítica:**

- **A amostra engana.** Nela, `livros` tem quase metade da receita. Na
  escala, as 5 categorias ficam entre 19,7% e 20,2%, o que é coerente com um
  gerador que sorteia categorias de forma uniforme. Decisões tomadas sobre 60
  eventos (como "priorizar livros") seriam erradas: 6 compras não sustentam
  conclusão nenhuma.
- **O `rdd` é o estágio mais lento.** Ele desserializa JSON em Python, linha a
  linha (139 s). O `sql` lê Parquet colunar na JVM (36 s), mesmo fazendo um join.

## 2. Avaliação crítica do modelo

### Linha de base escolhida: classe majoritária

Escolhi como linha de base o modelo que prevê sempre "não converte" (`DummyClassifier(strategy="most_frequent")`):

- é o que qualquer modelo precisa superar para ter valor;
- a classe é desbalanceada: só cerca de 10% dos eventos são `purchase`
  (500.338 de 5.000.000, ou 10,01%).

| Conjunto | Acurácia do modelo | Linha de base (sempre 0) | Diferença |
|---|---:|---:|---:|
| Amostra (teste = 18 eventos, 2 compras) | 0,9444 | 0,8889 | +0,056 (1 acerto a mais) |
| Escala (teste = 1,5M eventos) | 0,8112 | ≈ 0,90 (fração de não compras) | **≈ −0,09** |

Na escala, o modelo é **pior que não prever nada**.

**Na amostra:** o ganho é de 1 evento em 18. A matriz de confusão é
`[[16, 0], [1, 1]]` (acerta 1 de 2 compras). Isso é ruído, não evidência.

**Na escala**, a árvore sem limite de profundidade memoriza o treino:

- `price` é contínuo e quase único por evento, então a árvore consegue separar
  cada exemplo de treino;
- no teste, ela erra mais compras inventadas do que acerta.

### Por que as features não têm sinal

No gerador:

- o tipo do evento é sorteado com pesos 6:3:1, **independente** de usuário, produto e preço;
- `price` é o preço do produto × U(0,9; 1,1);
- `price_ratio` é esse fator;
- `user_bucket` é `user_id % 10`.

Nenhuma dessas variáveis carrega informação sobre se o evento é compra. O
máximo atingível é a linha de base.

### Por que `event_type_idx` não pode ser feature

`event_type_idx` é o índice do próprio `event_type` (0 = view, 1 = add_to_cart,
2 = purchase), e o rótulo é `converteu = 1` se e só se `event_type ==
"purchase"`, ou seja, se e só se `event_type_idx == 2`. Usar essa coluna é
**vazamento de rótulo** (*target leakage*):

- o rótulo é uma função determinística da feature;
- na amostra, a correlação entre as duas é 0,78;
- incluída no modelo, a acurácia vai a **1,0**.

O modelo pareceria perfeito, mas é inútil em produção: no momento em que
queremos prever a conversão (durante a navegação), o tipo "purchase" ainda não
aconteceu. Se já soubéssemos o `event_type`, não precisaríamos do modelo.

### O que eu faria diferente

- **Métrica:** acurácia engana com 10% de positivos; usaria *recall*,
  precisão, F1 e AUC-PR.
- **Modelo:** poda (`max_depth`, `min_samples_leaf`) e validação cruzada estratificada.
- **Unidade de previsão:** prever na sessão ("esta sessão termina em
  compra?"), não no evento isolado.
- **Features com sinal real:** nº de views do produto pelo usuário,
  `add_to_cart` prévio, tempo desde o último evento, histórico de compras do
  usuário. Todas podem ser derivadas da `fato_evento` (`docs/modelo-dimensional.md`).

## 3. Sentimento calculado × `rating`

| Rating | neg | neu | pos |
|---:|---:|---:|---:|
| 1 | 5 | 0 | 0 |
| 2 | 5 | 0 | 0 |
| 3 | 0 | 3 | 0 |
| 4 | 0 | 0 | 2 |
| 5 | 0 | 0 | 0 |

Na amostra, a concordância é **100%**: rating 1 e 2 → `neg`, 3 → `neu`, 4 e 5
→ `pos` (gráfico em `docs/visualizacao.md`).

Na escala, a distribuição sai quase uniforme entre as três classes (416 mil
cada). Isso bate com o gerador, que sorteia uniformemente uma de 9 frases (3
de cada sentimento) e atribui o rating coerente com o rótulo da frase.

A concordância perfeita **não** mede a qualidade do léxico. Ela acontece
porque as 9 frases fixas foram escritas com as palavras do próprio léxico.
Exemplos:

- "pessimo quebrou rapido nao recomendo" tem 3 negativas (`pessimo`, `quebrou`,
  `nao`) e 1 positiva (`recomendo`), então dá `neg`. Está certo, mas por margem
  pequena;
- "produto ok dentro do esperado nada demais" não tem nenhuma palavra do
  léxico e cai em `neu` pelo empate 0 a 0. Está certo por acaso: qualquer
  texto fora do vocabulário vira `neu`.

## 4. Limitações da abordagem de sentimento

1. **Negação:** em "nao recomendo", "nao" conta como negativo e "recomendo"
   como positivo, e os dois se anulam. "nao gostei" vira empate, ou seja, `neu`.
2. **Intensificadores contados como sentimento:** `muito`, `super` e
   `bastante` são positivos no léxico. Por isso "muito ruim" vira empate
   (`neu`) e "super lento" vira `pos`.
3. **Sem normalização:** "Ótima", "otima!" e "ÓTIMA" não casam com `otima`
   (acentos, caixa e pontuação).
4. **Vocabulário fechado:** palavras fora do léxico são ignoradas, e textos
   reais sem nenhuma palavra do léxico viram `neu`.
5. **Ironia e contexto:** "excelente, quebrou no primeiro dia" sai `neu`.
6. **Contagem simétrica:** "defeito" e "perda" pesam igual, sem graduação de intensidade.

## 5. O que eu melhoraria

- **Pré-processamento:** minúsculas, remoção de acentos e pontuação, e
  tokenização que separa a pontuação.
- **Regras:** negação em janela (inverter a polaridade dos 2 ou 3 tokens após
  `nao`/`nunca`); intensificadores como multiplicadores, não como positivos.
- **Avaliação:** usar o `rating` como rótulo fraco (1–2 neg, 3 neu, 4–5 pos)
  para medir precisão e *recall* por classe em reviews reais, e não nas 9 frases do gerador.
- **Modelo supervisionado:** TF-IDF com bigramas (captura "nao recomendo") +
  regressão logística, treinado com o rótulo do `rating`. Com volume e
  orçamento, um modelo pré-treinado em português (BERTimbau).
