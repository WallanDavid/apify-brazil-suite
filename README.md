# apify-brazil-suite

Actors da Apify para dados públicos do Brasil, com exemplos de uso por API, Python, n8n e MCP.

[![Testes](https://github.com/WallanDavid/apify-brazil-suite/actions/workflows/test.yml/badge.svg)](https://github.com/WallanDavid/apify-brazil-suite/actions/workflows/test.yml)
[![Licença: MIT](https://img.shields.io/badge/licen%C3%A7a-MIT-blue)](LICENSE)

## Demo

https://wallandavid.github.io/apify-brazil-suite/

## Actors

| Actor | O que faz | Código |
|---|---|---|
| [CNPJ](https://apify.com/wallandavid/brazil-cnpj-pj-lookup) | Valida e consulta empresas | [`actors/cnpj-lookup`](actors/cnpj-lookup) |
| [Gupy](https://apify.com/wallandavid/brazil-gupy-jobs-scraper) | Busca vagas | fechado |
| [InfoJobs](https://apify.com/wallandavid/brazil-infojobs-scraper) | Busca vagas | fechado |
| [SEO](https://apify.com/wallandavid/seo-aeo-auditor) | Audita SEO e acesso de robôs de IA | [`actors/seo-aeo-auditor`](actors/seo-aeo-auditor) |

O código do Actor de CNPJ aqui é mais antigo que a versão publicada na loja.

## Uso

Crie um token no [Apify Console](https://console.apify.com/settings/integrations). As chamadas são cobradas na sua conta.

```bash
export APIFY_TOKEN=...
bash examples/curl.sh
python examples/client.py
```

- [Fluxos para n8n](n8n)
- [Configuração para MCP](examples/mcp.json)

## Documentação

- [Preços](docs/pricing.md)
- [Limites](docs/limites.md)
- [LGPD](docs/lgpd.md)

## Desenvolvimento

```bash
cd actors/cnpj-lookup && python -m pytest
cd site && npm install && npm run dev
```

## Licença

[MIT](LICENSE)
