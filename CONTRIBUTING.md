# Contribuindo

Obrigado por considerar contribuir com este projeto. O foco é manter o pipeline
confiável, governado, testável e reproduzível.

## Ambiente local

```bash
python -m venv .venv
# Windows: .venv\Scripts\activate  |  Linux/macOS: source .venv/bin/activate
python -m pip install -r requirements-dev.txt
python -m pytest -q
python -m pyflakes src tests
```

Os testes rápidos do CI não exigem Spark/Java. A execução local completa dos notebooks
requer Java 17, `pyspark` e `delta-spark`.

## Fluxo

1. Crie uma branch descritiva: `feat/...`, `fix/...` ou `docs/...`.
2. Faça mudanças pequenas e focadas; mantenha compatibilidade com serverless.
3. Rode `pytest` e `pyflakes` antes de abrir o PR.
4. Atualize `README.md`, `spec.md` e `docs/evidence/` quando a mudança afetar
   arquitetura, contratos de dados ou evidências.
5. Abra o Pull Request preenchendo o template.

## Regras importantes

- **Nunca** faça commit de `.env`, tokens, PATs, chaves ou dados sensíveis.
- Segredos somente em GitHub Secrets ou no `.env` local (ignorado pelo Git).
- Não use `spark._jvm`, `input_file_name()` ou APIs incompatíveis com serverless nos
  notebooks das camadas.
- Mudanças de schema devem ser refletidas no dicionário de `spec.md`.
- Use SQL com nomes explícitos de catálogo/schema e mantenha idempotência (`MERGE`/recalc).

## Estilo

- Python 3.11, tipagem quando ajudar na clareza, nomes em português ou inglês
  consistentes com o módulo.
- Commits no padrão Conventional Commits (`feat:`, `fix:`, `docs:`, `test:`).
- Mantenha o código dos notebooks autocontido e legível no Databricks.
