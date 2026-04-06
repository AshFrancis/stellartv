# StellarTV

Real-time Stellar network visualiser. Watches every ledger close, decodes transactions by type, and streams live data to a WebSocket dashboard.

**Live**: [stellartv.ashfrancis.com](https://stellartv.ashfrancis.com)

![StellarTV screenshot](https://img.shields.io/badge/network-mainnet-blue) ![Status](https://img.shields.io/badge/status-live-green)

## What it shows

- **Recent Blocks** — latest ledger closes with tx/op counts and a relative fill bar
- **Transaction Grid** — colour-coded blocks per tx type (payment, DEX, contract, account, failed), filed away and refilled each ledger
- **Network Activity chart** — 60-second rolling TPS and ops/s waveform
- **TX Types donut** — live category breakdown with hover tooltips
- **Block Throughput bars** — last 10 ledgers as a spectrum analyser
- **Live Feed** — every ledger close and transaction as it arrives

## How it works

Three containers, no stellar-core node required:

```
Stellar RPC  →  horizon-tracker  →  Redis  →  web  →  browser
```

- **horizon-tracker** polls `getLatestLedger`, `getLedgers`, and `getTransactions` every ~5s. Uses `stellar-sdk` to decode envelope XDR and categorise ops. Publishes `stellar:ledger` and `stellar:tx` events to Redis pub/sub.
- **web** subscribes to Redis, maintains rolling state (100 ledgers, 300 txs, 60s TPS history), and streams to connected browsers over WebSocket.
- **redis** is the message bus between tracker and web.

## Quick start

```bash
docker compose up
```

Open [http://localhost:8082](http://localhost:8082).

## Configuration

| Variable | Default | Description |
|---|---|---|
| `STELLAR_RPC_URL` | Ankr public endpoint | Primary Stellar RPC endpoint |
| `STELLAR_RPC_URL_2` | Gateway.fm public endpoint | Fallback RPC endpoint |
| `STELLAR_RPC_URL_3` | — | Optional third endpoint |
| `POLL_INTERVAL` | `5` | Seconds between polls |

The tracker tries endpoints in order and automatically switches to the next on failure. Set custom endpoints in a `.env` file:

```env
STELLAR_RPC_URL=https://your-rpc-endpoint
```

## Stack

- Python 3.11, `stellar-sdk`, `requests`, `redis`
- `aiohttp`, `redis.asyncio`
- Vanilla JS, Canvas API, WebSocket
- Docker Compose, nginx, Let's Encrypt
