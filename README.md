# Leilões Online em Tempo Real (`LeiloesOnline`)

Sistema distribuído de leilões online em tempo real com foco em **consistência de lances concorrentes** e **difusão escalável** via WebSockets, desenvolvido como projeto final da disciplina **Sistemas Distribuídos e Programação Paralela** (SENAI CIMATEC, 2026.2 — Prof. Claudio Junior Nascimento da Silva, Tema 18).

**Equipe:** Arthur Sant'Anna de Carvalho Santos, Daniel Telles de Oliveira, Guilherme Garcia Oliveira e Luca Torres Villela.

---

## Visão Geral e Invariantes

O sistema prioriza **corretude sob concorrência** (especialmente em cenários de *sniping* nos segundos finais) e garante seis invariantes principais:

1. **(i)** Um lance só é aceito se `valor >= maior_lance + incremento_minimo`.
2. **(ii)** Nenhum lance é aceito após o encerramento do leilão.
3. **(iii)** Dois lances concorrentes nunca são aceitos com base no mesmo valor vigente (sem *lost update*).
4. **(iv)** Nenhum lance aceito é perdido, mesmo em caso de falha de uma réplica.
5. **(v)** Todos os participantes observam a mesma sequência ordenada de lances aceitos (número de sequência monotônico por leilão, sem lacunas).
6. **(vi)** Todo leilão termina em tempo finito, mesmo com prorrogações.

### Regra de *Soft Close* (Anti-*sniping*)

Quando um lance é aceito a menos de `30s` do encerramento vigente (`T_fim`), o prazo é redefinido (não somado) para `30s` a partir do instante de aceite `t` (medido pelo relógio do servidor de dados), respeitando um teto máximo de `5 minutos` além do encerramento original (`T_orig`):

```text
if (T_fim - t) < 30s:
    T_fim = min(t + 30s, T_orig + 5min)
```

---

## Arquitetura

A arquitetura separa o **caminho de escrita** (HTTP/REST) do **caminho de leitura em tempo real** (WebSockets), desacoplados pelo RabbitMQ:

```text
Clientes (navegador / celular)
  -> Cloudflare Tunnel (HTTPS público na demonstração)
  -> NGINX (porta 80: balanceamento least_conn, rate limiting por CF-Connecting-IP, WebSocket, cliente web)
       -> auth-service            (login por apelido, emissão de JWT)
       -> auction-service         (ciclo de vida dos leilões e agendador de encerramento)
       -> bid-service (x N)       (stateless; validação concorrente E1/E2 + publisher confirms)
       -> notification-service (x M) (Socket.IO, salas por leilão, fila exclusiva no RabbitMQ)
  bid-service -> PostgreSQL (E1) ou Redis Lua (E2)
  bid-service -> RabbitMQ exchange (lance.aceito) -> notification-service (x M) & persistence-worker -> PostgreSQL
  Prometheus + Grafana (coleta e visualização de métricas)
```

### Estratégias de Concorrência (`BID_STRATEGY`)

Configurada via variável de ambiente no `bid-service`:

- **`redis` (E2 — padrão):** estado ativo em *hash* no Redis + script Lua atômico (validação, sequência monotônica, *soft close* e atualização do *Sorted Set*) com persistência assíncrona via `persistence-worker` e Redis AOF habilitado.
- **`postgres` (E1):** transação no PostgreSQL com bloqueio pessimista (`SELECT ... FOR UPDATE`) sobre a linha do leilão.
- **`naive` (apenas testes):** leitura e escrita separadas, utilizada exclusivamente nos testes de corretude para demonstrar condições de corrida.

---

## Estrutura do Repositório

```text
.
├── docker-compose.yml          # Orquestração dos contêineres, rede interna, volumes e healthchecks
├── .env.example                # Variáveis de ambiente padrão
├── AGENTS.md                   # Especificação técnica e checklist de progresso do projeto
├── infra/
│   ├── nginx/nginx.conf        # Proxy reverso, least_conn, rate limit e WebSocket
│   ├── postgres/init/          # Schema inicial (usuarios, leiloes, lances + índice)
│   ├── prometheus/             # Configuração de scraping de métricas
│   └── grafana/provisioning/   # Datasources e dashboards provisionados
├── services/
│   ├── auth-service/           # Autenticação simples por apelido (JWT)
│   ├── auction-service/        # Gestão de leilões e agendador de encerramento
│   ├── bid-service/            # Recebimento e validação concorrente de lances
│   ├── notification-service/   # Difusão em tempo real via Socket.IO + replay por sequência
│   └── persistence-worker/     # Persistência idempotente de lances no PostgreSQL
├── web/                        # Cliente web estático servido pelo NGINX
├── scripts/                    # Scripts de seed/reset para demonstração
├── tests/                      # Testes funcionais (Jest), verificador de invariantes, k6 e falhas
├── overleaf/                   # Artigo científico em LaTeX (template SBC)
└── docs/                       # Especificação da disciplina
```

---

## Como Executar

### 1. Configurar variáveis de ambiente (opcional)

O `docker-compose.yml` já possui valores padrão para desenvolvimento local. Caso queira customizar:

```bash
cp .env.example .env
```

### 2. Subir a stack completa (com réplicas escaladas)

```bash
docker compose up -d --build --scale bid-service=3 --scale notification-service=2
```

Apenas o **NGINX** expõe porta no host (`http://localhost:80`). Para verificar o estado dos contêineres:

```bash
docker compose ps
```

### 3. Preparar leilões de demonstração (Seed / Reset)

Antes da apresentação ao vivo (ou sempre que quiser limpar lances anteriores), execute o script de seed para zerar o estado residual no PostgreSQL e no Redis e recriar os leilões padrão de demonstração:

```bash
./scripts/seed.sh
```

As durações podem ser ajustadas por parâmetros ou variáveis de ambiente conforme o tempo disponível da demonstração:

```bash
./scripts/seed.sh --short 60 --medium 180 --long 300 --scheduled 240
```

Depois, acesse o cliente web em `http://localhost:80`.

### 4. Expor para demonstração ao vivo (Cloudflare Tunnel)

```bash
cloudflared tunnel --url http://localhost:80
```

O comando gera uma URL pública `https://*.trycloudflare.com` para acesso pelos participantes via navegador ou celular.

### 5. Parar os contêineres

```bash
docker compose down
```

---

## Documentação e Artigo

- **Guia técnico e status de implementação:** [AGENTS.md](AGENTS.md)
- **Artigo científico (SBC / LaTeX):** [overleaf/artigo.tex](overleaf/artigo.tex)
- **Plano e documentação de testes:** [tests/README.md](tests/README.md)
