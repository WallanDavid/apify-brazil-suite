# Fluxos para n8n

1. No n8n, abra **Workflows → Import from File** e escolha um arquivo `.json`.
2. Defina a variável de ambiente `APIFY_TOKEN` no servidor do n8n. Se a sua instalação bloqueia `$env`, troque o cabeçalho por uma credencial do tipo Header Auth.
3. Ajuste os termos ou CNPJs no nó HTTP e execute.

| Arquivo | O que faz |
|---|---|
| `cnpj_enrichment_n8n.json` | Consulta uma lista de CNPJs |
| `gupy_remote_jobs_n8n.json` | Busca vagas remotas na Gupy |
| `infojobs_monitor_n8n.json` | Busca vagas no InfoJobs |
