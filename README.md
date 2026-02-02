# LightTombo

Transaction stream service for the Movement ecosystem MVP.

## Frontend

A web-based dashboard is available at [https://lightombo.vercel.app/](https://lightombo.vercel.app/)

The frontend source code is available at [https://github.com/protocolwhisper/FELightombo](https://github.com/protocolwhisper/FELightombo)

The frontend provides:
- Wallet connection (Petra, Razor, and other Move-compatible wallets)
- Real-time transaction stream dashboard
- DEX swap detection, transfers, mints, and burns
- Contract address filtering for event streams

## Getting Started

### Backend

1. Set the Ankr endpoint (the code will automatically append `/v1` if needed):
```bash
# For Ankr premium endpoint with API key:
export MOVEMENT_NODE_URL=https://rpc.ankr.com/premium-http/movement_mainnet/YOUR_API_KEY

# Or use the free testnet endpoint:
export MOVEMENT_NODE_URL=https://rpc.ankr.com/http/movement_testnet/v1
```

2. Run the backend in release mode:
```bash
cargo run --release
```

The server will start on `http://localhost:3001`

### Frontend

1. Navigate to the frontend directory (or clone from [FELightombo](https://github.com/protocolwhisper/FELightombo))

2. Install dependencies and run:
```bash
pnpm install
pnpm dev
```

The frontend will be available at `http://localhost:3000` and will connect to the backend automatically.

## Architecture

**gRPC Transaction Stream as the source, REST only for enrichment**

- **Real-time**: gRPC `move.indexer.v1.RawData/GetTransactions` (Transaction Stream – Real-time data)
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

`GET /ws?contract=<address>` - Real-time transaction stream

**Query Parameters:**
- `contract` (optional) - Filter events by contract address. If provided, only events related to this contract will be sent.

**Event Types:**
- `transfers` - Token transfers
- `swaps` - DEX swaps (decoded from DEX events)
- `mints/burns` - Token minting and burning events
- `account_activity` - General account activity

Messages include `tx_version` cursor for client resumption.

**Example:**
```bash
# Connect to all events
websocat "ws://localhost:3001/ws"

# Filter by contract address
websocat "ws://localhost:3001/ws?contract=0x46566b4a16a1261ab400ab5b9067de84ba152b5eb4016b217187f2a2ca980c5a"
```

## Configuration

Set environment variables:
- `MOVEMENT_NODE_URL` - REST API endpoint. The code will automatically append `/v1` if not present. 
  - Default: `https://rpc.ankr.com/http/movement_testnet/v1`
  - Ankr premium: `https://rpc.ankr.com/premium-http/movement_mainnet/YOUR_API_KEY`
- `MOVEMENT_GRPC_ENDPOINT` - gRPC endpoint (defaults to `MOVEMENT_NODE_URL`)

The server runs on port **3001** by default.

## Limitations

Currently running on a test server at home for hackathon purposes. Service availability may be limited.

## What's Not Included (MVP Scope)

- Table item endpoints (`/tables/...`)
- Batch submit / simulation endpoints (wallet/relayer territory)


