# Resumo Consolidado dos Experimentos — Fase 7 (LeiloesOnline)

Gerado em: `2026-12-04T02:56:27.068Z`

## 1. Especificações de Hardware e Ambiente

- **SO:** Darwin 27.2.0 arm64
- **CPU:** Apple M4 (10 núcleos)
- **Memória RAM:** 24 GiB
- **Docker:** Docker version 29.3.0, build 5927d80c76

## 2. Testes Funcionais (Jest)

```text
PASS tests/functional/integration.flow.test.js (5.606 s)
PASS tests/functional/unit.rules.test.js
Test Suites: 2 passed, 2 total
Tests:       15 passed, 15 total
Snapshots:   0 total
Time:        5.834 s, estimated 6 s
```

## 3. Corretude sob Concorrência (Invariantes i–vi)

| Estratégia | Violações Totais | (i) | (ii) | (iii) | (iv) | (v) | (vi) | Onda 1 (mesmo valor) | Aceitos (burst) | p50 (ms) | p95 (ms) | p99 (ms) | Bots aceitos | Extensão bots (s) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| redis | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 1 | 17 | 42.06 | 103.07 | 108.7 | 395 | 300 |
| postgres | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 1 | 15 | 79.95 | 202.61 | 209.7 | 362 | 300 |
| naive | 846 | 96 | 0 | 225 | 0 | 525 | 0 | 3 | 110 | 69.57 | 109.85 | 127.26 | 414 | 300 |

## 4. Carga e Escalabilidade (k6 — 72 rodadas executadas)

| Estratégia | Réplicas | VUs | Reps | Violações | Vazão Total (lances/s) | Aceitos/s | Taxa Erro (%) | Aceite p50 (ms) | Aceite p95 (ms) | Aceite p99 (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| postgres | 1 | 50 | 3 | 0 | 135.1 | 27.6 | 0.00% | 4.26 | 9.29 | 23.64 |
| postgres | 1 | 100 | 3 | 0 | 267.5 | 47.2 | 0.00% | 3.49 | 8.08 | 22.91 |
| postgres | 1 | 250 | 3 | 0 | 647.2 | 81.5 | 0.00% | 6.47 | 23.38 | 47.53 |
| postgres | 1 | 500 | 3 | 0 | 963.6 | 39.2 | 0.00% | 55.81 | 130.97 | 182.53 |
| postgres | 2 | 50 | 3 | 0 | 134.1 | 27.2 | 0.00% | 4.11 | 9.89 | 20.42 |
| postgres | 2 | 100 | 3 | 0 | 270.6 | 45.3 | 0.00% | 3.60 | 8.96 | 21.24 |
| postgres | 2 | 250 | 3 | 0 | 648.0 | 82.4 | 0.00% | 5.16 | 17.83 | 39.84 |
| postgres | 2 | 500 | 3 | 0 | 1092.0 | 71.3 | 0.00% | 14.13 | 78.98 | 130.80 |
| postgres | 4 | 50 | 3 | 0 | 135.6 | 27.0 | 0.00% | 4.23 | 7.78 | 12.89 |
| postgres | 4 | 100 | 3 | 0 | 265.3 | 45.4 | 0.00% | 4.31 | 9.84 | 23.18 |
| postgres | 4 | 250 | 3 | 0 | 641.1 | 80.0 | 0.00% | 5.57 | 24.08 | 42.63 |
| postgres | 4 | 500 | 3 | 0 | 993.5 | 65.1 | 0.00% | 18.58 | 67.87 | 99.19 |
| redis | 1 | 50 | 3 | 0 | 134.4 | 29.6 | 0.00% | 3.21 | 8.86 | 14.41 |
| redis | 1 | 100 | 3 | 0 | 270.0 | 55.8 | 0.00% | 2.57 | 7.05 | 15.14 |
| redis | 1 | 250 | 3 | 0 | 659.0 | 113.1 | 0.00% | 4.46 | 13.91 | 25.88 |
| redis | 1 | 500 | 3 | 0 | 1125.1 | 87.5 | 0.00% | 20.10 | 69.14 | 95.30 |
| redis | 2 | 50 | 3 | 0 | 134.3 | 30.0 | 0.00% | 3.26 | 6.77 | 15.18 |
| redis | 2 | 100 | 3 | 0 | 268.9 | 55.6 | 0.00% | 2.86 | 7.39 | 12.44 |
| redis | 2 | 250 | 3 | 0 | 651.5 | 115.2 | 0.00% | 3.83 | 14.17 | 22.92 |
| redis | 2 | 500 | 3 | 0 | 1120.6 | 148.2 | 0.00% | 8.29 | 27.23 | 43.24 |
| redis | 4 | 50 | 3 | 0 | 135.1 | 29.9 | 0.00% | 3.92 | 7.34 | 15.48 |
| redis | 4 | 100 | 3 | 0 | 267.4 | 53.9 | 0.00% | 3.23 | 7.66 | 15.84 |
| redis | 4 | 250 | 3 | 0 | 652.0 | 108.6 | 0.00% | 4.57 | 18.68 | 27.97 |
| redis | 4 | 500 | 3 | 0 | 841.9 | 106.5 | 0.00% | 13.39 | 42.56 | 86.88 |

## 5. Tolerância a Falhas (Fault Injection)

```json
{
  "executedAt": "2026-12-04T02:56:18.965Z",
  "passed": true,
  "checks": {
    "dockerKillReplicaStoppedAndRerouted": true,
    "websocketReconnectedAfterKill": true,
    "websocketZeroMissingEvents": true,
    "composeAutoRestartedBidReplica": true,
    "composeAutoRestartedNotifReplica": true,
    "zeroAcceptedBidsLost": true,
    "zeroInvariantViolations": true
  },
  "faultTargets": {
    "dockerKillBidReplica": {
      "before": {
        "id": "4632672a31ede542204cfee6951281e4bdf8720be745f3d965382aeafb7bebae",
        "shortId": "4632672a31ed",
        "name": "leiloesonline-bid-service-1",
        "hostname": "4632672a31ed",
        "running": true,
        "status": "running",
        "exitCode": 0,
        "health": "healthy",
        "restartCount": 0
      },
      "duringOutage": {
        "id": "4632672a31ede542204cfee6951281e4bdf8720be745f3d965382aeafb7bebae",
        "shortId": "4632672a31ed",
        "name": "leiloesonline-bid-service-1",
        "hostname": "4632672a31ed",
        "running": false,
        "status": "exited",
        "exitCode": 137,
        "health": "unhealthy",
        "restartCount": 0
      }
    },
    "crashedBidReplica": {
      "before": {
        "id": "4fd4f3ac80cd5cc57d3a93b7278918126471514071242bb30d7c9abc5d464bf6",
        "shortId": "4fd4f3ac80cd",
        "name": "leiloesonline-bid-service-2",
        "hostname": "4fd4f3ac80cd",
        "running": true,
        "status": "running",
        "exitCode": 0,
        "health": "healthy",
        "restartCount": 0
      },
      "afterAutoRestart": {
        "id": "4fd4f3ac80cd5cc57d3a93b7278918126471514071242bb30d7c9abc5d464bf6",
        "shortId": "4fd4f3ac80cd",
        "name": "leiloesonline-bid-service-2",
        "hostname": "4fd4f3ac80cd",
        "running": true,
        "status": "running",
        "exitCode": 0,
        "health": "healthy",
        "restartCount": 1
      }
    },
    "crashedNotificationReplica": {
      "before": {
        "id": "a1ac587b183926555fa6eceddb1f23643324e96da939dda1a46bf33f395c8442",
        "shortId": "a1ac587b1839",
        "name": "leiloesonline-notification-service-1",
        "hostname": "a1ac587b1839",
        "running": true,
        "status": "running",
        "exitCode": 0,
        "health": "healthy",
        "restartCount": 0
      },
      "afterAutoRestart": {
        "id": "a1ac587b183926555fa6eceddb1f23643324e96da939dda1a46bf33f395c8442",
        "shortId": "a1ac587b1839",
        "name": "leiloesonline-notification-service-1",
        "hostname": "a1ac587b1839",
        "running": true,
        "status": "running",
        "exitCode": 0,
        "health": "healthy",
        "restartCount": 1
      }
    }
  },
  "loadSummary": {
    "beforeKillAccepted": 122,
    "duringKillWindowAccepted": 191,
    "afterKillAccepted": 204,
    "http5xxCount": 3,
    "transientSocketDropsRetried": 0,
    "totalRequests": 902,
    "totalAccepted": 517
  },
  "websocketSummary": {
    "totalWatchers": 8,
    "watchersDisconnectedAndReconnected": 4,
    "watchers": [
      {
        "label": "watcher_1",
        "initialReplica": "506955aa62e0",
        "reconnectedReplica": null,
        "disconnectCount": 0,
        "reconnectCount": 0,
        "replayRecoveredCount": 0,
        "totalUniqueEvents": 517
      },
      {
        "label": "watcher_2",
        "initialReplica": "a1ac587b1839",
        "reconnectedReplica": "a1ac587b1839",
        "disconnectCount": 1,
        "reconnectCount": 1,
        "replayRecoveredCount": 60,
        "totalUniqueEvents": 517
      },
      {
        "label": "watcher_3",
        "initialReplica": "a1ac587b1839",
        "reconnectedReplica": "506955aa62e0",
        "disconnectCount": 1,
        "reconnectCount": 1,
        "replayRecoveredCount": 9,
        "totalUniqueEvents": 517
      },
      {
        "label": "watcher_4",
        "initialReplica": "506955aa62e0",
        "reconnectedReplica": null,
        "disconnectCount": 0,
        "reconnectCount": 0,
        "replayRecoveredCount": 0,
        "totalUniqueEvents": 517
      },
      {
        "label": "watcher_5",
        "initialReplica": "506955aa62e0",
        "reconnectedReplica": null,
        "disconnectCount": 0,
        "reconnectCount": 0,
        "replayRecoveredCount": 0,
        "totalUniqueEvents": 517
      },
      {
        "label": "watcher_6",
        "initialReplica": "a1ac587b1839",
        "reconnectedReplica": "a1ac587b1839",
        "disconnectCount": 1,
        "reconnectCount": 1,
        "replayRecoveredCount": 56,
        "totalUniqueEvents": 517
      },
      {
        "label": "watcher_7",
        "initialReplica": "a1ac587b1839",
        "reconnectedReplica": "a1ac587b1839",
        "disconnectCount": 1,
        "reconnectCount": 1,
        "replayRecoveredCount": 60,
        "totalUniqueEvents": 517
      },
      {
        "label": "watcher_8",
        "initialReplica": "506955aa62e0",
        "reconnectedReplica": null,
        "disconnectCount": 0,
        "reconnectCount": 0,
        "replayRecoveredCount": 0,
        "totalUniqueEvents": 517
      }
    ]
  },
  "invariantAudit": {
    "auctionId": 884,
    "descricao": "Leilão Tolerância a Falhas (Fault Injection)",
    "status": "aberto",
    "persistedBidsCount": 517,
    "acceptedApiBidsCount": 517,
    "precoInicial": 100,
    "incrementoMinimo": 5,
    "maiorLance": 3610,
    "vencedorId": 34516,
    "fimOriginalIso": "2026-12-04T03:00:07.960Z",
    "fimIso": "2026-12-04T03:00:07.960Z",
    "extensionSeconds": 0,
    "totalViolations": 0,
    "passed": true,
    "countsByInvariant": {
      "i": 0,
      "ii": 0,
      "iii": 0,
      "iv": 0,
      "v": 0,
      "vi": 0
    },
    "violations": {
      "i_incremento_minimo": [],
      "ii_apos_encerramento": [],
      "iii_lost_update": [],
      "iv_durabilidade_api_vs_db": [],
      "v_sequencia_monotonica": [],
      "vi_terminacao_teto_5min": []
    }
  }
}
```
