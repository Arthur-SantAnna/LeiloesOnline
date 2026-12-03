# Suíte de Testes Automatizados — Leilões Online em Tempo Real

Organização conforme a Seção 2.8 do artigo (`overleaf/artigo.tex`) e Seção 4 do `AGENTS.md`:

## 1. Testes Funcionais (`tests/functional/`) — Jest

- `unit.rules.test.js`: testes unitários puros (regra de *soft close* com reset para 30s, teto máximo de 5 min, incremento mínimo, serialização Redis+PostgreSQL, *rate limiter* por usuário e validação de eventos).
- `integration.flow.test.js`: testes de integração *end-to-end* contra o cluster Docker Compose via NGINX (autenticação JWT, ciclo agendado/aberto/encerrado, incremento mínimo, difusão WebSocket em tempo real + *replay* por sequência na reconexão, *soft close*, teto de 5 min e coleta Prometheus/Grafana).

```bash
npm run test:unit
npm run test:integration
npm test
```

## 2. Corretude sob Concorrência e Verificador de Invariantes (`tests/concurrency/`)

- `invariantChecker.js`: audita no PostgreSQL e nos observadores WebSocket todas as invariantes `(i)` a `(vi)`.
- `verify-invariants.js`: dispara rajadas simultâneas de 300 lances (incluindo 100 lances com o mesmo valor exato e *sniping* próximo ao fim) + cenário de bots cobrindo lances continuamente até o teto rígido de 5 minutos (`fim_original + 300s`).
- `run-all-strategies.sh`: executa automaticamente contra `E2 (redis)`, `E1 (postgres)` e `naive` (demonstrando as violações de condição de corrida na estratégia ingênua) e exporta `results/concurrency/summary.csv` e `summary.json`.

```bash
npm run test:concurrency
npm run test:concurrency:all
```

## 3. Carga e Escalabilidade (`tests/k6/`)

- `auction-load.js`: script k6 combinando participantes ativos enviando lances HTTP e espectadores mantendo salas WebSocket abertas.
- `run-scenarios.sh`: executa cenários parametrizados (`VUs = 50, 100, 250, 500`; `réplicas = 1, 2, 4`; `estratégias = postgres, redis`; `3 repetições`), usando `k6` local ou `grafana/k6:0.54.0` via Docker, audita as invariantes após cada rodada e exporta JSON/CSV + especificações de hardware em `results/k6/`.

```bash
# Piloto rápido (50 VUs, 2 réplicas, E2 e E1):
npm run test:k6:pilot

# Ponto individual customizado:
./tests/k6/run-scenarios.sh --single --strategy redis --vus 250 --replicas 4 --duration 30s

# Matriz fatorial completa do artigo:
npm run test:k6:matrix
```

## 4. Tolerância a Falhas / Fault Injection (`tests/fault/`)

- `fault-injection.js` / `fault-injection.sh`: sob carga contínua de 16 licitantes e 8 espectadores WebSocket, executa `docker kill` em réplicas ativas de `bid-service` e `notification-service`, validando redirecionamento do NGINX, reconexão automática com *replay* sem perda de eventos, reinício automático pelo Docker Compose e zero perda de lances aceitos (`results/fault/fault-injection-latest.json`).

```bash
npm run test:fault
```
