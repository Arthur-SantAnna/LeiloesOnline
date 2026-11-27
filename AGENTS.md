# AGENTS.md: Real-Time Online Auction System (Distributed Systems Final Project)

Instructions for AI coding agents (Claude Code, Codex, Cursor, etc.) and humans continuing this project.

## 1. Context

- **Course:** Sistemas Distribuídos e Programação Paralela, SENAI CIMATEC, 2026.2. Prof. Claudio Junior Nascimento da Silva.
- **Team:** Arthur Sant'Anna de Carvalho Santos, Daniel Telles de Oliveira, Guilherme Garcia Oliveira, Luca Torres Villela.
- **Topic 18:** Sistema de Leilões Online em Tempo Real (real-time auctions with instant bid updates).
- **Deliverables:**
  1. A distributed application with Docker Compose (multiple containers, inter-service communication, persistence, scalability, load balancing, concurrency, simulated users, fault tolerance, monitoring/logs).
  2. A scientific article in **Portuguese**, **SBC LaTeX template**, at least 3 pages, sections: Introdução, Metodologia, Resultados e Discussão, Conclusão, Referências.
- **Deadlines:** partial delivery (Introdução + Metodologia) was 13/11 and is done. **Final delivery of project and article: 04/12 and 07/12.**

## 2. Core idea (do not change without the team agreeing)

The focus is **consistency under concurrency**, not raw speed. Many users bid on the same item at the same millisecond (especially in the last seconds, "sniping"). The system must never accept an invalid bid, and every participant must see the same ordered bid history.

There is **no numeric latency target**. The live demo runs over a public Cloudflare Tunnel, so latency depends on the network. Latency is only *monitored* (and measured locally to compare strategies). **Success = zero invariant violations.**

### Invariants (the article numbers them (i) to (vi); keep the numbering)

1. (i) A bid is accepted only if `amount >= current_highest + min_increment` (strictly greater than the current highest).
2. (ii) No bid is accepted after the auction ends.
3. (iii) Two concurrent bids are never both accepted against the same current value (no lost update).
4. (iv) No accepted bid is ever lost, even if a replica dies.
5. (v) All participants observe the same sequence of accepted bids for an auction (monotonic per-auction sequence number, no gaps).
6. (vi) Every auction ends in finite time, even with extensions.

### Soft close (anti-sniping) rule

The auction ends only after 30 s without new bids, with a hard cap:

```
if (T_end - t) < 30s:
    T_end = min(t + 30s, T_orig + 5min)
```

- `t` = acceptance time of the bid, **taken from the data server clock** (Redis `TIME` / Postgres `now()`), never from the replica's clock.
- The extension **resets** the remaining time to 30 s. It does NOT add 30 s on top.
- The 5-minute cap past the original end guarantees invariant (vi), even against bots.
- The extension must happen **inside the same atomic operation** that accepts the bid.

## 3. Architecture (as described in the article's Metodologia)

```
Clients (browser/phone)
   -> Cloudflare Tunnel (HTTPS, public demo URL)
   -> NGINX (load balancer, rate limiting, WebSocket upgrade, serves static web client)
        -> auth-service            (nickname login, issues JWT)
        -> auction-service         (auction lifecycle, closing scheduler)
        -> bid-service      x N    (stateless, validates bids, publishes events)
        -> notification-service x M (Socket.IO, one room per auction)
   bid-service -> Redis (Lua script, E2) or PostgreSQL (row lock, E1)
   bid-service -> RabbitMQ exchange
   RabbitMQ -> every notification-service replica (exclusive queue each)
   RabbitMQ -> persistence-worker (durable queue) -> PostgreSQL
   Prometheus + Grafana scrape all services
```

All services are **Node.js** (Express). Writes (bids) go via HTTP; real-time reads go via WebSocket. These two paths are decoupled by RabbitMQ pub/sub.

### Services

| Service | Responsibility |
|---|---|
| `nginx` | Reverse proxy, `least_conn` balancing, rate limiting, WebSocket upgrade, static client |
| `auth-service` | `POST` nickname, returns JWT; other services verify JWT locally |
| `auction-service` | Create/list/open/close auctions. On open, loads state into Redis. A scheduler checks a Redis sorted set of end times, settles the winner and publishes `leilao.encerrado`. Runs as a single instance (restart policy) |
| `bid-service` (replicated) | `POST /api/lances` (`auction_id`, `amount`, JWT). Applies the concurrency strategy, publishes `lance.aceito` with publisher confirms, then answers the client. Rejections return a reason (`valor insuficiente` / `leilão encerrado`) |
| `notification-service` (replicated) | Socket.IO, rooms `auction:{id}`. Each replica has its own exclusive queue bound to the exchange, so all replicas get all events. Supports a "resend events after sequence N" request on reconnect |
| `persistence-worker` | Consumes the durable queue and writes bids to Postgres **idempotently** (bid UUID primary key, `ON CONFLICT DO NOTHING`) |
| `postgres`, `redis`, `rabbitmq` | Durable data / hot state + atomic scripts / event exchange |
| `prometheus`, `grafana` | Metrics: bids received/accepted/rejected, processing latency, active connections |

### Concurrency strategies (the experimental core: keep both)

Selected by an env var on `bid-service`, e.g. `BID_STRATEGY=postgres|redis` (E1|E2).

- **E1, pessimistic lock (PostgreSQL):** one transaction with `SELECT ... FOR UPDATE` on the auction row, check amount and deadline, insert bid, update highest, apply soft close, commit. Durable immediately; expected to bottleneck under contention.
- **E2, atomic Lua script (Redis):** auction hot state in a hash (highest, leader, end time, sequence). One Lua script validates, updates, assigns the next sequence number and applies soft close atomically. Persistence to Postgres is async via the worker. Redis runs with **AOF enabled**.
- A **naive strategy** (separate read then write) is only for the correctness test, to demonstrate the race condition that E1/E2 fix. Never enable it in the demo.

### Data model (PostgreSQL)

- `usuarios` (id, apelido)
- `leiloes` (id, descricao, preco_inicial, incremento_minimo, inicio, fim_original, fim, maior_lance, vencedor_id)
- `lances` (id UUID PK, leilao_id, usuario_id, valor, sequencia, aceito_em), index on `(leilao_id, sequencia)`

Names are in Portuguese because the article references them (`usuarios`, `leiloes`, `lances`, events `lance.aceito`, `leilao.encerrado`). Keep them consistent with the article.

### Important deployment details

- Only NGINX exposes a port to the host. Everything else is on the internal Docker network.
- Every container has a `healthcheck` and `restart: unless-stopped` (or similar). App services wait for dependencies to be healthy.
- Scaling: `docker compose up -d --scale bid-service=3 --scale notification-service=2`. NGINX finds replicas via Docker DNS.
- **Behind the tunnel all requests come from the same local IP.** So:
  - rate limiting must key on the `CF-Connecting-IP` header (NGINX `real_ip` module), plus a per-user limit in bid-service;
  - do NOT use `ip_hash` stickiness (it would send everyone to one replica);
  - configure the Socket.IO client with `transports: ['websocket']` (no long polling), so no sticky sessions are needed.
- Named volumes for Postgres, Redis and RabbitMQ.
- Provide a seed/reset script to recreate demo auctions before the presentation.

### Live demo

```bash
docker compose up -d --scale bid-service=3 --scale notification-service=2
cloudflared tunnel --url http://localhost:80   # prints a random https://*.trycloudflare.com URL
```

The URL changes on every restart. Show it as a QR code. During the demo, `docker kill` a replica to show fault tolerance.

## 4. Test plan (the article promises these; Resultados must report them)

1. **Functional:** Jest unit + integration (min increment, closing, soft close reset, 5-min cap, full bid flow).
2. **Correctness under concurrency:** hundreds of simultaneous bids on one auction, same values, near the deadline. A verifier script checks invariants (i) to (vi) on the persisted history: strictly increasing values, no sequence gaps, nothing after the end, end never past the cap, API-accepted bids == persisted bids. Also run against the naive strategy to show violations. Include a "bots outbidding each other forever" scenario that must end exactly at the cap.
3. **Load and scalability (k6):** virtual users 50/100/250/500; replicas 1/2/4; strategies E1/E2; 3 repetitions each. **Main metric: number of invariant violations (expected 0).** Secondary: bids/s throughput, error rate, local acceptance latency (p50/p95/p99, without the tunnel). Record the hardware specs used.
4. **Fault tolerance:** `docker kill` bid-service and notification-service replicas during load. Check traffic reroutes, clients reconnect without missing events, the restart policy brings replicas back, and no accepted bid is lost.

Save raw results (CSV/JSON) and Grafana screenshots: the article needs screenshots, tables and charts.

## 5. The article

- Source files: `artigo.tex` (main), `referencias.bib`, `sbc-template.sty`, `sbc.bst`. The diagram is TikZ inside the `.tex` (no image files needed).
- Build locally: `latexmk -pdf artigo.tex` (needs TeX Live with `babel-portuges`, `tikz`, `booktabs`, `tabularx`, `enumitem`). On Overleaf: set `artigo.tex` as the main document.
- Prefer the **official** SBC `sbc-template.sty` / `sbc.bst` from the Overleaf template (https://www.overleaf.com/latex/templates/sbc-conferences-template/blbxwjwzdngr). The local copies only reproduce its formatting.
- **Done:** Resumo/Abstract, 1 Introdução, 2 Metodologia (partial delivery).
- **To do:** 3 Resultados e Discussão (system working, screenshots, test results, critical analysis, difficulties, limitations, performance) and 4 Conclusão (summary, final analysis, lessons learned, future work). Update the Resumo/Abstract with the actual results at the end.
- If the implementation diverges from the Metodologia, **update the Metodologia** so the article matches the real system.
- Style rules: write in Brazilian Portuguese, academic register. **Do not use the em dash character (Unicode U+2014)** anywhere in the article; use commas, parentheses or colons instead. Citations as `\cite{key}` with SBC style `[Autor Ano]`. New references go in `referencias.bib` in SBC/ABNT style.
- Honest limitations to mention in Resultados: the demo runs on a single host (not a true multi-node deployment); E2 durability depends on Redis AOF + the durable queue; auction-service is a single instance.
- Future work ideas: Kubernetes (HPA autoscaling, self-healing), auction-service leader election, optimistic locking as a third strategy.

## 6. Current status (fill this in and keep it updated)

- [x] Partial article (Introdução + Metodologia) delivered on 13/11
- [ ] Repository structure and `docker-compose.yml`
- [ ] auth-service
- [ ] auction-service + closing scheduler
- [ ] bid-service with E1 and E2 (+ naive, test only)
- [ ] notification-service (Socket.IO + RabbitMQ fan-out + replay by sequence)
- [ ] persistence-worker
- [ ] NGINX config (least_conn, rate limit with CF-Connecting-IP, WebSocket)
- [ ] Web client (login, auction list, live auction page with countdown)
- [ ] Prometheus metrics + Grafana dashboard
- [ ] Seed/reset script
- [ ] Tests: Jest, invariant verifier, k6 scenarios, fault injection
- [ ] Results collected + screenshots
- [ ] Article sections 3 and 4 + updated abstract
- [ ] Demo rehearsal with the tunnel and several phones

## 7. Working agreements for agents

- Correctness first: any change to bid handling must keep invariants (i) to (vi). Add or update the verifier test when touching that logic.
- Keep services stateless (except the data stores) so they can be scaled with `--scale`.
- Keep the two strategies switchable by env var; the comparison is the core of the article.
- Don't introduce new infrastructure (Kafka, Kubernetes, etc.) without the team agreeing. Kubernetes is future work.
- Code and comments may be in English or Portuguese, but user-facing UI text and the article are in Portuguese.
- Ask before destructive actions (dropping volumes, force-pushing, rewriting history).
