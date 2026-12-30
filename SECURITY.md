# Política de Segurança

## Versões suportadas

Este é um projeto de referência/portfólio em evolução; correções de segurança são
aplicadas na branch `main`.

## Reportando uma vulnerabilidade

Não abra uma issue pública com detalhes de credenciais ou vulnerabilidades exploráveis.
Entre em contato privadamente com o mantenedor pelo GitHub
([@marcofpereira-ai](https://github.com/marcofpereira-ai)) e inclua:

- descrição do problema e impacto;
- passos mínimos de reprodução;
- versão/commit afetado.

## Segredos e acesso

- Tokens do Databricks e do GitHub nunca são versionados.
- Use `.env` local (ignorado pelo `.gitignore`) ou GitHub Secrets.
- Prefira PATs de curta duração e com menor privilégio possível; revogue tokens após
  o uso.
- O workflow de ingestão só recebe as credenciais via `secrets`/`vars` do GitHub.

## Boas práticas

- Revise permissões de Unity Catalog e conceda apenas o necessário.
- Não desative os controles de proteção de branch sem justificativa.
- Dados de exemplo devem ser públicos ou sintéticos.
