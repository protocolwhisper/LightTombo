# LightTombo

Transaction stream service for the Movement ecosystem MVP.

## Architecture

**gRPC Transaction Stream as the source, REST only for enrichment**

- **Real-time**: gRPC `aptos.indexer.v1.RawData/GetTransactions` (Transaction Stream – Real-time data)
- **Backfill + lookups**: REST for extra context

## REST Endpoints

### Health / Chain Info
- `GET /-/healthy` - Health check
- `GET /` - Ledger info

### Transactions (fallback + debugging)
- `GET /transactions?start=&limit=` - List transactions
- `GET /transactions/by_version/{version}` - Get transaction by version
- `GET /transactions/by_hash/{hash}` - Get transaction by hash

### Enrichment
- `GET /accounts/{addr}/resource/{type}` - Account resources (e.g., balances)

## WebSocket

`GET /ws` - Real-time transaction stream

Subscribes to:
- `transfers`
- `swaps` (decoded from DEX events)
- `mints/burns`
- `account_activity`

Messages include `tx_version` cursor for client resumption.

## Configuration

Set environment variables:
- `MOVEMENT_NODE_URL` - REST API endpoint (default: `http://localhost:8080`)
- `MOVEMENT_GRPC_ENDPOINT` - gRPC endpoint (defaults to `MOVEMENT_NODE_URL`)

## Limitations

Currently running on a test server at home for hackathon purposes. Service availability may be limited.

## What's Not Included (MVP Scope)

- Table item endpoints (`/tables/...`)
- Batch submit / simulation endpoints (wallet/relayer territory)


