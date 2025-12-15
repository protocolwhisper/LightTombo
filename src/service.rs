use crate::error::ServiceError;
use crate::types::*;
use std::{pin::Pin, sync::Arc};
use tokio::sync::broadcast;
use tracing::warn;

pub struct AppState {
    pub grpc_client: Arc<dyn GrpcClient + Send + Sync>,
    pub rest_client: Arc<dyn RestClient + Send + Sync>,
    pub tx_broadcast: broadcast::Sender<WebSocketMessage>,
    pub cursor: Arc<tokio::sync::RwLock<u64>>,
}

pub trait GrpcClient {
    fn get_transactions(
        &self,
        start_version: u64,
        limit: u64,
    ) -> Pin<Box<dyn std::future::Future<Output = Result<Vec<Transaction>, ServiceError>> + Send + '_>>;
}

pub trait RestClient {
    fn get_transaction_by_version(
        &self,
        version: u64,
    ) -> Pin<Box<dyn std::future::Future<Output = Result<Transaction, ServiceError>> + Send + '_>>;

    fn get_transaction_by_hash(
        &self,
        hash: &str,
    ) -> Pin<Box<dyn std::future::Future<Output = Result<Transaction, ServiceError>> + Send + '_>>;

    fn get_ledger_info(
        &self,
    ) -> Pin<Box<dyn std::future::Future<Output = Result<LedgerInfo, ServiceError>> + Send + '_>>;

    fn get_account_resource(
        &self,
        address: &str,
        resource_type: &str,
    ) -> Pin<Box<dyn std::future::Future<Output = Result<serde_json::Value, ServiceError>> + Send + '_>>;
}

pub struct MovementGrpcClient {
    endpoint: String,
    client: reqwest::Client,
}

impl MovementGrpcClient {
    pub fn new(endpoint: String) -> Self {
        Self {
            endpoint,
            client: reqwest::Client::new(),
        }
    }
}

impl GrpcClient for MovementGrpcClient {
    fn get_transactions(
        &self,
        start_version: u64,
        limit: u64,
    ) -> Pin<Box<dyn std::future::Future<Output = Result<Vec<Transaction>, ServiceError>> + Send + '_>> {
        let url = format!(
            "{}/transactions?start={}&limit={}",
            self.endpoint, start_version, limit
        );
        let client = self.client.clone();
        Box::pin(async move {
            let response = client.get(&url).send().await?;
            let txs: Vec<Transaction> = response.json().await?;
            Ok(txs)
        })
    }
}

pub struct MovementRestClient {
    base_url: String,
    client: reqwest::Client,
}

impl MovementRestClient {
    pub fn new(base_url: String) -> Self {
        Self {
            base_url: base_url.clone(),
            client: reqwest::Client::new(),
        }
    }
}

impl RestClient for MovementRestClient {
    fn get_transaction_by_version(
        &self,
        version: u64,
    ) -> Pin<Box<dyn std::future::Future<Output = Result<Transaction, ServiceError>> + Send + '_>> {
        let url = format!("{}/transactions/by_version/{}", self.base_url, version);
        let client = self.client.clone();
        Box::pin(async move {
            let response = client.get(&url).send().await?;
            let tx: Transaction = response.json().await?;
            Ok(tx)
        })
    }

    fn get_transaction_by_hash(
        &self,
        hash: &str,
    ) -> Pin<Box<dyn std::future::Future<Output = Result<Transaction, ServiceError>> + Send + '_>> {
        let url = format!("{}/transactions/by_hash/{}", self.base_url, hash);
        let client = self.client.clone();
        Box::pin(async move {
            let response = client.get(&url).send().await?;
            let tx: Transaction = response.json().await?;
            Ok(tx)
        })
    }

    fn get_ledger_info(
        &self,
    ) -> Pin<Box<dyn std::future::Future<Output = Result<LedgerInfo, ServiceError>> + Send + '_>> {
        let url = format!("{}/", self.base_url);
        let client = self.client.clone();
        Box::pin(async move {
            let response = client.get(&url).send().await?;
            let info: LedgerInfo = response.json().await?;
            Ok(info)
        })
    }

    fn get_account_resource(
        &self,
        address: &str,
        resource_type: &str,
    ) -> Pin<Box<dyn std::future::Future<Output = Result<serde_json::Value, ServiceError>> + Send + '_>> {
        let url = format!(
            "{}/accounts/{}/resource/{}",
            self.base_url, address, resource_type
        );
        let client = self.client.clone();
        Box::pin(async move {
            let response = client.get(&url).send().await?;
            let resource: serde_json::Value = response.json().await?;
            Ok(resource)
        })
    }
}

pub fn decode_transaction(tx: &Transaction) -> Vec<WebSocketMessage> {
    let mut messages = Vec::new();
    let version = tx.version;
    let hash = tx.hash.clone();

    for event in &tx.events {
        let event_type = event.type_.clone();
        let data = event.data.clone();

        if event_type.contains("TransferEvent") || event_type.contains("DepositEvent") {
            if let Some(transfer) = decode_transfer(&tx, event) {
                messages.push(WebSocketMessage {
                    type_: "transfer".to_string(),
                    data: serde_json::to_value(transfer).unwrap_or_default(),
                    cursor: version,
                });
            }
        } else if event_type.contains("SwapEvent") || event_type.contains("Swap") {
            if let Some(swap) = decode_swap(&tx, event) {
                messages.push(WebSocketMessage {
                    type_: "swap".to_string(),
                    data: serde_json::to_value(swap).unwrap_or_default(),
                    cursor: version,
                });
            }
        } else if event_type.contains("MintEvent") || event_type.contains("BurnEvent") {
            if let Some(mint_burn) = decode_mint_burn(&tx, event) {
                messages.push(WebSocketMessage {
                    type_: if mint_burn.is_mint {
                        "mint".to_string()
                    } else {
                        "burn".to_string()
                    },
                    data: serde_json::to_value(mint_burn).unwrap_or_default(),
                    cursor: version,
                });
            }
        }

        messages.push(WebSocketMessage {
            type_: "account_activity".to_string(),
            data: serde_json::to_value(AccountActivity {
                version,
                hash: hash.clone(),
                account: tx.sender.clone(),
                activity_type: event_type,
                details: data,
                timestamp: tx.timestamp,
            })
            .unwrap_or_default(),
            cursor: version,
        });
    }

    messages
}

fn decode_transfer(tx: &Transaction, event: &Event) -> Option<Transfer> {
    let data = event.data.as_object()?;
    let from = data.get("from")?.as_str()?.to_string();
    let to = data.get("to")?.as_str()?.to_string();
    let amount = data.get("amount")?.as_u64()?;
    let token_type = data
        .get("token_type")
        .and_then(|v| v.as_str())
        .unwrap_or("unknown")
        .to_string();

    Some(Transfer {
        version: tx.version,
        hash: tx.hash.clone(),
        from,
        to,
        amount,
        token_type,
        timestamp: tx.timestamp,
    })
}

fn decode_swap(tx: &Transaction, event: &Event) -> Option<Swap> {
    let data = event.data.as_object()?;
    let account = tx.sender.clone();
    let token_in = data
        .get("token_in")
        .and_then(|v| v.as_str())
        .unwrap_or("unknown")
        .to_string();
    let token_out = data
        .get("token_out")
        .and_then(|v| v.as_str())
        .unwrap_or("unknown")
        .to_string();
    let amount_in = data.get("amount_in")?.as_u64()?;
    let amount_out = data.get("amount_out")?.as_u64()?;

    Some(Swap {
        version: tx.version,
        hash: tx.hash.clone(),
        account,
        token_in,
        token_out,
        amount_in,
        amount_out,
        timestamp: tx.timestamp,
    })
}

fn decode_mint_burn(tx: &Transaction, event: &Event) -> Option<MintBurn> {
    let data = event.data.as_object()?;
    let is_mint = event.type_.contains("Mint");
    let account = data
        .get("account")
        .and_then(|v| v.as_str())
        .unwrap_or(&tx.sender)
        .to_string();
    let token_type = data
        .get("token_type")
        .and_then(|v| v.as_str())
        .unwrap_or("unknown")
        .to_string();
    let amount = if is_mint {
        data.get("amount")?.as_u64()? as i64
    } else {
        -(data.get("amount")?.as_u64()? as i64)
    };

    Some(MintBurn {
        version: tx.version,
        hash: tx.hash.clone(),
        account,
        token_type,
        amount,
        is_mint,
        timestamp: tx.timestamp,
    })
}

pub async fn stream_transactions(state: Arc<AppState>) {
    let mut current_version = 0u64;
    loop {
        match state.grpc_client.get_transactions(current_version, 100).await {
            Ok(txs) => {
                if txs.is_empty() {
                    tokio::time::sleep(tokio::time::Duration::from_secs(1)).await;
                    continue;
                }

                for tx in txs {
                    let messages = decode_transaction(&tx);
                    for msg in messages {
                        if state.tx_broadcast.send(msg).is_err() {
                            warn!("No WebSocket subscribers");
                        }
                    }
                    current_version = current_version.max(tx.version + 1);
                }

                *state.cursor.write().await = current_version;
            }
            Err(e) => {
                warn!("Error fetching transactions: {}", e);
                tokio::time::sleep(tokio::time::Duration::from_secs(5)).await;
            }
        }
    }
}

