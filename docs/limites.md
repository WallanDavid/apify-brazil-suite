# Limites

- **CNPJ:** o código deste repositório aceita 25 CNPJs por execução, com 1 segundo entre consultas. A versão publicada na loja é mais nova; veja os limites na página dela.
- **Gupy e InfoJobs:** use `maxJobs` para limitar o custo de cada execução.
- **SEO:** lê só o HTML e o `robots.txt`. Não executa JavaScript.
- A chamada síncrona da API da Apify expira em 300 segundos. Para listas grandes, inicie a execução e busque o dataset depois.
- As fontes são de terceiros e podem mudar, atrasar ou sair do ar.
