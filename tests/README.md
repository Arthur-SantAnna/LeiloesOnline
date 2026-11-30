# Suíte de Testes — Leilões Online em Tempo Real

Organização conforme a Seção 2.8 do artigo (`overleaf/artigo.tex`) e Seção 4 do `AGENTS.md`:

- `functional/`: Testes de unidade e integração com Jest (incremento mínimo, encerramento, prorrogação *soft close*, limite de 5 min e fluxo completo).
- `concurrency/`: Testes de rajadas simultâneas e verificador das invariantes `(i)` a `(vi)` sobre o histórico persistido (comparando `E1`, `E2` e estratégia `naive`).
- `k6/`: Scripts de carga e escalabilidade (50/100/250/500 VUs; 1/2/4 réplicas; estratégias E1 e E2).
- `fault/`: Scripts de injeção de falhas (`docker kill` em réplicas sob carga) e validação de ausência de perda de lances.
