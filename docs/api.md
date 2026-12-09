# API de consulta (estágio `api`)

Serviço HTTP somente leitura sobre os resultados do pipeline. Implementação:
`src/mercadofacil/estagios/api.py` (`http.server.ThreadingHTTPServer`, uma
thread por conexão). Testes: `tests/test_api.py`.

## Como subir

A API lê um diretório com estes quatro arquivos, todos gerados pelo pipeline:
`revenue_by_category.csv`, `top_categories.csv`, `dashboard_dataset.csv` e
`pipeline_summary.json`.

```bash
# 1. gerar os artefatos (o --artefatos guarda as saídas intermediárias)
./run.sh pipeline --input data/amostra --output saida/pipeline_summary.json --artefatos saida

# 2. subir a API (porta padrão 8000; escuta em 0.0.0.0)
./run.sh api --input saida --port 8000
```

No container:

```bash
docker build -t mercadofacil .
docker run --rm -p 8000:8000 mercadofacil bash -c \
  "./run.sh pipeline --input data/amostra --output /tmp/s/pipeline_summary.json --artefatos /tmp/s \
   && ./run.sh api --input /tmp/s"
```

A API fica pronta em menos de 1 s, porque só lê quatro arquivos pequenos e não
inicia o Spark. Ela roda em primeiro plano até receber Ctrl+C ou `SIGTERM`, e
nos dois casos encerra com código 0. Se faltar algum arquivo de entrada, ela
encerra com código diferente de 0.

## Contrato

Todas as respostas são JSON em UTF-8 (`Content-Type: application/json; charset=utf-8`)
com chaves ordenadas. Os valores monetários e percentuais vêm como texto com 2 casas.

| Método e caminho | Status | Resposta |
|---|---|---|
| `GET /health` | 200 | `{"status": "ok"}` |
| `GET /receita-por-categoria` | 200 | lista de `{"category", "revenue"}` ordenada por `category` |
| `GET /receita-por-categoria/{categoria}` | 200 / 404 | `{"category", "revenue"}`; se a categoria não existir: 404 e `{"erro": ...}` |
| `GET /top-categorias` | 200 | linhas de `dashboard_dataset.csv`: `{"category", "pct_share", "rank", "revenue"}` ordenadas por `rank` (`rank` inteiro) |
| `GET /resumo` | 200 | conteúdo de `pipeline_summary.json` |

### Erros

| Situação | Status | Corpo |
|---|---|---|
| Caminho inexistente | 404 | `{"erro": "caminho não encontrado: /x"}` |
| Categoria inexistente | 404 | `{"erro": "categoria não encontrada: x"}` |
| Método diferente de GET num caminho existente | 405 | `{"erro": "método POST não permitido em /health"}`, com o cabeçalho `Allow: GET` |

Detalhes:

- A barra final é ignorada: `/health/` equivale a `/health`.
- A query string é ignorada.
- O nome da categoria aceita *percent-encoding*: `/receita-por-categoria/eletr%C3%B4nicos`.

## Exemplos

```bash
$ curl -s localhost:8000/health
{"status": "ok"}

$ curl -s localhost:8000/receita-por-categoria
[{"category": "eletronicos", "revenue": "679.58"}, {"category": "livros", "revenue": "885.52"}, {"category": "moda", "revenue": "251.16"}]

$ curl -s localhost:8000/receita-por-categoria/moda
{"category": "moda", "revenue": "251.16"}

$ curl -s -i localhost:8000/receita-por-categoria/brinquedos
HTTP/1.1 404 Not Found
{"erro": "categoria não encontrada: brinquedos"}

$ curl -s localhost:8000/top-categorias
[{"category": "livros", "pct_share": "48.76", "rank": 1, "revenue": "885.52"}, {"category": "eletronicos", "pct_share": "37.42", "rank": 2, "revenue": "679.58"}, {"category": "moda", "pct_share": "13.83", "rank": 3, "revenue": "251.16"}]

$ curl -s localhost:8000/resumo
{"categorias_ranqueadas": ["livros", "eletronicos", "moda"], "event_counts": {"add_to_cart": 14, "purchase": 6, "view": 40}, "ml_accuracy": 0.9444, "products_por_categoria": {"eletronicos": 4, "livros": 3, "moda": 3}, "sentiment_counts": {"neg": 10, "neu": 3, "pos": 2}, "top_category": "livros", "usuarios_com_receita": 6}

$ curl -s -i -X POST localhost:8000/health
HTTP/1.1 405 Method Not Allowed
Allow: GET
{"erro": "método POST não permitido em /health"}
```

Os valores acima são os da amostra (seed 42). A API foi chamada de verdade,
via `./run.sh api`, e ficou pronta em cerca de 2 s.

Em Python, só com a biblioteca padrão:

```python
import json, urllib.request
with urllib.request.urlopen("http://localhost:8000/top-categorias") as r:
    print(json.load(r))
```

## Concorrência

Cada conexão é atendida numa thread própria (`daemon_threads=True`).

- **Dados:** são carregados uma vez, antes de o servidor abrir a porta, e
  depois só são lidos. Por isso as threads não precisam de trava.
- **Teste:** `test_requisicoes_concorrentes` faz 100 requisições com 20
  clientes simultâneos.
