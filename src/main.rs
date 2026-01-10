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

async fn websocket_handler(
    ws: WebSocketUpgrade,
    Query(params): Query<std::collections::HashMap<String, String>>,
    State(state): State<Arc<AppState>>,
) -> Response {
    let contract_address = params.get("contract").cloned().unwrap_or_default();
    ws.on_upgrade(move |socket| handle_socket(socket, state, contract_address))
}

async fn handle_socket(socket: WebSocket, state: Arc<AppState>, contract_address: String) {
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
                    let contract_addr = msg.data
                        .get("contract_address")
                        .and_then(|v| v.as_str())
                        .unwrap_or("")
                        .to_lowercase();
                    
                    let event_account = msg.data
                        .get("account")
                        .or_else(|| msg.data.get("from"))
                        .or_else(|| msg.data.get("to"))
                        .and_then(|v| v.as_str())
                        .unwrap_or("")
                        .to_lowercase();
                    
                    let matches = contract_addr == filter_address || event_account.contains(&filter_address);
                    
                    if !matches {
                        continue;
                    }
                }
                
                let text = serde_json::to_string(&msg).unwrap_or_default();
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
        .unwrap_or_else(|_| "https://rpc.ankr.com/http/movement_testnet/v1".to_string());
    let grpc_endpoint = std::env::var("MOVEMENT_GRPC_ENDPOINT")
        .unwrap_or_else(|_| node_url.clone());

    let grpc_client: Arc<dyn GrpcClient + Send + Sync> = Arc::new(MovementGrpcClient::new(grpc_endpoint));
    let rest_client: Arc<dyn RestClient + Send + Sync> = Arc::new(MovementRestClient::new(node_url));

    let (tx_broadcast, _) = broadcast::channel::<WebSocketMessage>(1000);
    let cursor = Arc::new(tokio::sync::RwLock::new(0u64));

    let state = Arc::new(AppState {
        grpc_client,
        rest_client,
        tx_broadcast,
        cursor,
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
        .route("/ws", get(websocket_handler))
        .layer(CorsLayer::permissive())
        .with_state(state);

    let addr = std::net::SocketAddr::from(([0, 0, 0, 0], 3001));
    info!("Server listening on {}", addr);

    let listener = tokio::net::TcpListener::bind(addr).await?;
    axum::serve(listener, app).await?;

    Ok(())
}
