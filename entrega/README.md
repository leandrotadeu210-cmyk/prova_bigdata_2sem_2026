# Entrega da Prova Final de Big Data

Cada aluno entrega **um arquivo** nesta pasta (`entrega/`), com o nome `<SEU_RA>.md`
(somente o RA, por exemplo `entrega/2512345.md`), por meio de uma Pull Request
para este repositório.

A PR deve conter **apenas** esse arquivo. PRs com outros arquivos são fechadas.

## Modelo do arquivo

Copie o bloco abaixo para `entrega/<SEU_RA>.md` e preencha:

```markdown
# Entrega - Prova Final de Big Data

- Nome: <seu nome completo>
- RA: <seu RA>
- Repositório: https://github.com/<seu-usuario>/<seu-fork>
- Commit final: <hash completo do último commit da entrega>
```

## Passo a passo

```bash
# no clone do SEU fork, depois de terminar a prova
git log -1 --format=%H          # copie o hash para "Commit final"

# a branch de entrega parte da master do professor, NÃO da sua,
# para que a PR leve só o arquivo de entrega (e não o seu código)
git remote add professor <URL_DO_REPOSITORIO_DA_PROVA>.git
git fetch professor
git checkout -b entrega-<SEU_RA> professor/master
# crie entrega/<SEU_RA>.md a partir do modelo
git add entrega/<SEU_RA>.md
git commit -m "Entrega prova final - <SEU_RA>"
git push -u origin entrega-<SEU_RA>
```

Abra a Pull Request da branch `entrega-<SEU_RA>` do seu fork para a `master`
deste repositório. Na aba "Files changed" deve aparecer **um único arquivo**.
Confira também que o seu fork está **público** e que o link e o hash abrem no
navegador.
