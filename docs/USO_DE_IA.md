# Relatório de uso de IA

> **Revisar antes de entregar.** Este relatório foi rascunhado pela própria
> ferramenta de IA com base no que ela fez nesta sessão. Ajuste com a sua
> participação real (o que você revisou, mudou, testou e decidiu).

## Ferramenta

- **Claude Code** (modelo Claude Opus 5.5, da Anthropic), usado como extensão do VS Code.
- **Data:** dezembro de 2026.
- **Agentes:** a pedido do aluno, a sessão principal dividiu o trabalho com
  dois subagentes paralelos, um para a parte AWS e outro para fundamentos,
  modelo dimensional e diagrama.
- **Registro da conversa:** `docs/ia/` (ver `docs/ia/README.md`).

## O que foi pedido à IA

O pedido foi resolver a prova a partir do enunciado (`README.md`), com estas instruções do aluno:

- distribuir as tarefas entre agentes para acelerar;
- não fazer push nem publicar nada;
- não fazer commits, que o aluno faz localmente.

## O que a IA produziu

| Parte | Arquivos | Papel da IA |
|---|---|---|
| Código dos 11 estágios, CLI e `run.sh` | `src/mercadofacil/`, `run.sh` | escreveu o código |
| Ambiente | `Dockerfile`, `.dockerignore`, `.gitattributes` | escreveu |
| Testes | `tests/` | escreveu e executou (ver abaixo) |
| Nuvem | `aws-lab/` (Terraform, job Glue, scripts, `REGRAS_SILVER.md`, `nuvem.md`) | escreveu (subagente) |
| Documentação | `docs/*.md`, `docs/img/*` | escreveu e gerou os gráficos a partir das saídas reais |
| Métricas | `scripts/metricas_fundamentos.py`, `scripts/gerar_graficos.py` | escreveu e executou |

## Como o resultado foi verificado

- **Testes próprios** (`pytest`) num ambiente local com Python 3.10.22, as
  versões do `requirements.txt` e o JDK 17 (Temurin):
  - os testes dos estágios em Python e da API passaram (34 testes);
  - os testes Spark de `rdd` e `sql` passaram e conferem com uma referência
    independente calculada em pandas.
- **Pipeline e API:** o `pipeline` rodou de ponta a ponta com o `stream`
  substituído por uma contagem simples, e gerou o mesmo `pipeline_summary.json`
  da análise. A API rodou via `./run.sh api` e respondeu 200, 404 e 405 como
  documentado.
- **No container da prova** (imagem do `Dockerfile`, `docker run --network none`):
  - os 11 estágios rodaram via `./run.sh` com código 0;
  - o `stream` processou 3 micro-lotes;
  - estágio desconhecido e entrada inexistente terminaram com código 2;
  - a suíte `pytest` (`tests/` + `aws-lab/job/`) teve 69 testes, todos passando;
  - a API, rodando no container, respondeu ao host e encerrou com `SIGTERM`;
  - o job do Glue rodou localmente sobre 200 mil eventos (64 s), e a
    conferência passou (`aws-lab/nuvem.md` §1.2).
- **Execução na AWS (sessão de 09/12/2026, Learner Lab do aluno):**
  - a pedido do aluno, a IA configurou a AWS CLI com as credenciais
    temporárias da sessão do Lab, rodou `terraform apply`, os scripts de
    `aws-lab/scripts/` e o `terraform destroy` em janelas do cmd no computador
    do aluno, e capturou essas janelas como evidências;
  - os prints em `aws-lab/evidencias/` são capturas reais dessas execuções;
    a IA só recortou as imagens e cobriu o número da conta e o `UserId` com
    retângulos opacos;
  - o print 01 foi tirado pelo aluno; os demais foram capturados pela IA;
  - no print 06, o `date -u` foi digitado na mesma janela logo depois do
    `destroy`, porque o horário do início já tinha rolado para fora da tela;
  - o print 02 mostra `Resources: 0 added`: a saída original do primeiro
    `apply` (6 recursos criados) foi apagada por um `cls` antes da captura,
    e o `apply` foi repetido sobre a infraestrutura já criada;
  - correção feita durante a execução: `aws-lab/scripts/comum.sh` passou a
    converter o caminho da raiz com `cygpath`, porque o `terraform.exe` do
    Windows não aceitava caminhos `/c/...` vindos do Git Bash;
  - a primeira execução do job no Glue gravou silver e gold, mas terminou em
    `FAILED` com `SystemExit: 0`: o Glue trata qualquer `SystemExit` como
    falha. O `aws-lab/job/etl_job.py` passou a só chamar `SystemExit` com
    código de erro, e o job foi executado de novo.
- **Números da documentação:** vêm de execuções reais dos scripts sobre a
  amostra e sobre o dataset em escala (seed 42), não de estimativa da IA.

## Erros da IA corrigidos durante a sessão

- **Workers sem o pacote:** os workers Python do Spark não encontravam o
  pacote `mercadofacil` quando o código era chamado sem o `run.sh`. Correção:
  `obter_spark()` passou a incluir `src/` no `PYTHONPATH`.
- **Legenda sobreposta:** no gráfico de sentimento, a legenda ficava em cima
  das barras. Correção: ajuste do eixo y.

## Limites e responsabilidade

- **Revisão:** o aluno deve ler e entender cada arquivo antes de entregar, e
  validar no container (`docker build` + `./run.sh` em cada estágio).
- **Justificativas:** as do `DECISOES.md` foram escritas pela IA a partir dos
  dados medidos; o aluno deve confirmar que concorda com elas.
- **Preços:** os preços da AWS em `aws-lab/nuvem.md` devem ser conferidos nas
  páginas oficiais na data da entrega.
