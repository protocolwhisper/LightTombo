mod error;
mod service;
mod types;

use axum::{
    extract::{
        ws::{Message, WebSocket},
        Path, Query, State, WebSocketUpgrade,
    },
    response::Response,
    routing::get,
    Json, Router,
};
use error::ServiceError;
use futures_util::{SinkExt, StreamExt};
use service::{AppState, GrpcClient, MovementGrpcClient, MovementRestClient, RestClient, stream_transactions};
use std::sync::Arc;
use tokio::sync::broadcast;
use tower_http::cors::CorsLayer;
use tracing::info;
use types::*;

fn format_message_human_readable(msg: &WebSocketMessage) -> String {
    match msg.type_.as_str() {
        "swap" => {
            if let (Some(account), Some(amount_in), Some(amount_out), Some(token_in), Some(token_out)) = (
                msg.data.get("account").and_then(|v| v.as_str()),
                msg.data.get("amount_in").and_then(|v| v.as_u64()),
                msg.data.get("amount_out").and_then(|v| v.as_u64()),
                msg.data.get("token_in").and_then(|v| v.as_str()),
                msg.data.get("token_out").and_then(|v| v.as_str()),
            ) {
                let token_in_short = token_in.split("::").last().unwrap_or(token_in);
                let token_out_short = token_out.split("::").last().unwrap_or(token_out);
                
                format!(
                    "[SWAP] Account: {} | {} {} -> {} {} | Hash: {} | Version: {}",
                    &account[..10],
                    amount_in,
                    token_in_short,
                    amount_out,
                    token_out_short,
                    &msg.data.get("hash").and_then(|v| v.as_str()).unwrap_or("?")[..10],
                    msg.cursor
                )
            } else {
                serde_json::to_string_pretty(&msg).unwrap_or_default()
            }
        }
        "transfer" => {
            if let (Some(from), Some(to), Some(amount), Some(token_type)) = (
                msg.data.get("from").and_then(|v| v.as_str()),
                msg.data.get("to").and_then(|v| v.as_str()),
                msg.data.get("amount").and_then(|v| v.as_u64()),
                msg.data.get("token_type").and_then(|v| v.as_str()),
            ) {
                let token_short = token_type.split("::").last().unwrap_or(token_type);
                format!(
                    "[TRANSFER] {} -> {} | Amount: {} {} | Version: {}",
                    &from[..10],
                    &to[..10],
                    amount,
                    token_short,
                    msg.cursor
                )
            } else {
                serde_json::to_string_pretty(&msg).unwrap_or_default()
            }
        }
        "dex_event" => {
            if let (Some(event_type), Some(contract), Some(account)) = (
                msg.data.get("event_type").and_then(|v| v.as_str()),
                msg.data.get("contract_address").and_then(|v| v.as_str()),
                msg.data.get("account").and_then(|v| v.as_str()),
            ) {
                // Extract key data from event_data for common events
                let details = match event_type {
                    "CollectFeeEvent" => {
                        if let (Some(amount_0), Some(amount_1)) = (
                            msg.data.get("event_data").and_then(|d| d.get("amount_0")),
                            msg.data.get("event_data").and_then(|d| d.get("amount_1")),
                        ) {
                            format!("amount_0: {}, amount_1: {}", 
                                amount_0.as_str().unwrap_or("0"), 
                                amount_1.as_str().unwrap_or("0"))
                        } else {
                            String::new()
                        }
                    }
                    "AddLiquidityEvent" | "RemoveLiquidityEvent" => {
                        if let (Some(amount_0), Some(amount_1)) = (
                            msg.data.get("event_data").and_then(|d| d.get("amount_0")),
                            msg.data.get("event_data").and_then(|d| d.get("amount_1")),
                        ) {
                            format!("amount_0: {}, amount_1: {}", 
                                amount_0.as_str().unwrap_or("0"), 
                                amount_1.as_str().unwrap_or("0"))
                        } else {
                            String::new()
                        }
                    }
                    "SwapEvent" => {
                        if let (Some(amount_in), Some(amount_out)) = (
                            msg.data.get("event_data").and_then(|d| d.get("amount_in")),
                            msg.data.get("event_data").and_then(|d| d.get("amount_out")),
                        ) {
                            format!("amount_in: {}, amount_out: {}", 
                                amount_in.as_str().unwrap_or("0"), 
                                amount_out.as_str().unwrap_or("0"))
                        } else {
                            String::new()
                        }
                    }
                    _ => String::new(),
                };
                
                format!(
                    "[DEX EVENT] Type: {} | Contract: {} | Account: {} | {} | Version: {}",
                    event_type,
                    &contract[..10],
                    &account[..10],
                    details,
                    msg.cursor
                )
            } else {
                serde_json::to_string_pretty(&msg).unwrap_or_default()
            }
        }
        _ => {
            serde_json::to_string_pretty(&msg).unwrap_or_default()
        }
    }
}

async fn health_handler(State(state): State<Arc<AppState>>) -> Result<Json<HealthResponse>, ServiceError> {
    let ledger_info = state.rest_client.get_ledger_info().await?;
    Ok(Json(HealthResponse {
        status: "healthy".to_string(),
        version: env!("CARGO_PKG_VERSION").to_string(),
        ledger_version: ledger_info.ledger_version,
    }))
}

async fn ledger_info_handler(
    State(state): State<Arc<AppState>>,
) -> Result<Json<LedgerInfo>, ServiceError> {
    let info = state.rest_client.get_ledger_info().await?;
    Ok(Json(info))
}

async fn transactions_handler(
    State(state): State<Arc<AppState>>,
    Query(params): Query<TransactionQuery>,
) -> Result<Json<Vec<Transaction>>, ServiceError> {
    let start = params.start.unwrap_or(0);
    let limit = params.limit.unwrap_or(100).min(1000);
    let txs = state.grpc_client.get_transactions(start, limit).await?;
    Ok(Json(txs))
}

async fn transaction_by_version_handler(
    State(state): State<Arc<AppState>>,
    Path(version): Path<u64>,
) -> Result<Json<Transaction>, ServiceError> {
    let tx = state.rest_client.get_transaction_by_version(version).await?;
    Ok(Json(tx))
}

async fn transaction_by_hash_handler(
    State(state): State<Arc<AppState>>,
    Path(hash): Path<String>,
) -> Result<Json<Transaction>, ServiceError> {
    let tx = state.rest_client.get_transaction_by_hash(&hash).await?;
    Ok(Json(tx))
}

async fn account_resource_handler(
    State(state): State<Arc<AppState>>,
    Path((address, resource_type)): Path<(String, String)>,
) -> Result<Json<serde_json::Value>, ServiceError> {
    let resource = state
        .rest_client
        .get_account_resource(&address, &resource_type)
        .await?;
    Ok(Json(resource))
}

/// Get or set the DEX contract address filter
/// GET: returns current filter
/// Query param ?address=0x... sets the filter
async fn contract_filter_handler(
    State(state): State<Arc<AppState>>,
    Query(params): Query<std::collections::HashMap<String, String>>,
) -> Json<serde_json::Value> {
    // If address parameter is provided, set the filter
    if let Some(address) = params.get("address") {
        let filter = if address.is_empty() || address == "none" {
            None
        } else {
            Some(address.clone())
        };
        *state.contract_filter.write().await = filter.clone();
        Json(serde_json::json!({
            "status": "updated",
            "contract_filter": filter
        }))
    } else {
        // Return current filter
        let current = state.contract_filter.read().await.clone();
        Json(serde_json::json!({
            "contract_filter": current
        }))
    }
}

/// Decode events from a specific contract address
/// Returns decoded swap/transfer events from transactions
async fn decode_events_handler(
    State(state): State<Arc<AppState>>,
    Path(contract_address): Path<String>,
    Query(params): Query<TransactionQuery>,
) -> Result<Json<Vec<WebSocketMessage>>, ServiceError> {
    let start = params.start.unwrap_or(0);
    let limit = params.limit.unwrap_or(100).min(1000);
    
    let txs = state.grpc_client.get_transactions(start, limit).await?;
    
    let mut all_messages = Vec::new();
    for tx in txs {
        let messages = service::decode_transaction(&tx, Some(&contract_address));
        all_messages.extend(messages);
    }
    
    Ok(Json(all_messages))
}

async fn websocket_handler(
    ws: WebSocketUpgrade,
    Query(params): Query<std::collections::HashMap<String, String>>,
    State(state): State<Arc<AppState>>,
) -> Response {
    let contract_address = params.get("contract").cloned().unwrap_or_default();
    let pretty = params.get("pretty").map(|s| s == "true" || s == "1").unwrap_or(false);
    ws.on_upgrade(move |socket| handle_socket(socket, state, contract_address, pretty))
}

async fn handle_socket(socket: WebSocket, state: Arc<AppState>, contract_address: String, pretty: bool) {
    let (mut sender, mut receiver) = socket.split();
    let mut rx = state.tx_broadcast.subscribe();
    let mut cursor = *state.cursor.read().await;
    let filter_address = contract_address.trim().to_lowercase();

    let mut send_task = tokio::spawn(async move {
        while let Ok(msg) = rx.recv().await {
            if msg.cursor > cursor {
                cursor = msg.cursor;
                
                // Filter by contract address if provided
                if !filter_address.is_empty() {
                    // Check contract_address field in decoded messages (swap/transfer/dex_event)
                    let contract_in_data = msg.data
                        .get("contract_address")
                        .and_then(|v| v.as_str())
                        .map(|s| s.to_lowercase().contains(&filter_address))
                        .unwrap_or(false);
                    
                    // Check activity_type for AccountActivity messages (contains full event type)
                    let contract_in_activity = msg.data
                        .get("activity_type")
                        .and_then(|v| v.as_str())
                        .map(|s| s.to_lowercase().contains(&filter_address))
                        .unwrap_or(false);
                    
                    // Skip events not matching the contract address
                    if !contract_in_data && !contract_in_activity {
                        continue;
                    }
                }
                
                // Format message based on type for human readability
                let text = if pretty {
                    format_message_human_readable(&msg)
                } else {
                    serde_json::to_string(&msg).unwrap_or_default()
                };
                
                if sender.send(Message::Text(text.into())).await.is_err() {
                    break;
                }
            }
        }
    });

    let mut recv_task = tokio::spawn(async move {
        while let Some(Ok(msg)) = receiver.next().await {
            if let Message::Close(_) = msg {
                break;
            }
        }
    });

    tokio::select! {
        _ = (&mut send_task) => recv_task.abort(),
        _ = (&mut recv_task) => send_task.abort(),
    };
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt::init();

    let node_url = std::env::var("MOVEMENT_NODE_URL")
        .unwrap_or_else(|_| "https://rpc.ankr.com/http/movement_mainnet/v1".to_string());
    let grpc_endpoint = std::env::var("MOVEMENT_GRPC_ENDPOINT")
        .unwrap_or_else(|_| node_url.clone());

    let grpc_client: Arc<dyn GrpcClient + Send + Sync> = Arc::new(MovementGrpcClient::new(grpc_endpoint));
    let rest_client: Arc<dyn RestClient + Send + Sync> = Arc::new(MovementRestClient::new(node_url));

    let (tx_broadcast, _) = broadcast::channel::<WebSocketMessage>(1000);
    let cursor = Arc::new(tokio::sync::RwLock::new(0u64));
    let contract_filter = Arc::new(tokio::sync::RwLock::new(None));

    let state = Arc::new(AppState {
        grpc_client,
        rest_client,
        tx_broadcast,
        cursor,
        contract_filter,
    });

    let state_clone = state.clone();
    tokio::spawn(async move {
        stream_transactions(state_clone).await;
    });

    let app = Router::new()
        .route("/-/healthy", get(health_handler))
        .route("/", get(ledger_info_handler))
        .route("/transactions", get(transactions_handler))
        .route("/transactions/by_version/{version}", get(transaction_by_version_handler))
        .route("/transactions/by_hash/{hash}", get(transaction_by_hash_handler))
        .route(
            "/accounts/{address}/resource/{resource_type}",
            get(account_resource_handler),
        )
        // New endpoints for contract-specific decoding
        .route("/contract-filter", get(contract_filter_handler))
        .route("/decode/{contract_address}", get(decode_events_handler))
        .route("/ws", get(websocket_handler))
        .layer(CorsLayer::permissive())
        .with_state(state);

    let addr = std::net::SocketAddr::from(([0, 0, 0, 0], 3001));
    info!("Server listening on {}", addr);

    let listener = tokio::net::TcpListener::bind(addr).await?;
    axum::serve(listener, app).await?;

    Ok(())
}
