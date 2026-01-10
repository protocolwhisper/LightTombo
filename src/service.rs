use crate::error::ServiceError;
use crate::types::*;
use std::{pin::Pin, sync::Arc};
use tokio::sync::broadcast;
use tracing::{info, warn};

pub struct AppState {
    pub grpc_client: Arc<dyn GrpcClient + Send + Sync>,
    pub rest_client: Arc<dyn RestClient + Send + Sync>,
    pub tx_broadcast: broadcast::Sender<WebSocketMessage>,
    pub cursor: Arc<tokio::sync::RwLock<u64>>,
    pub contract_filter: Arc<tokio::sync::RwLock<Option<String>>>,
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
        // Use /v1/ path for Movement API
        let base = self.endpoint.trim_end_matches('/');
        let path = if base.ends_with("/v1") { "" } else { "/v1" };
        let url = format!(
            "{}{}/transactions?start={}&limit={}",
            base, path, start_version, limit
        );
        let client = self.client.clone();
        Box::pin(async move {
            let response = client.get(&url).send().await?;
            
            // Check status first
            if !response.status().is_success() {
                let error_text = response.text().await.unwrap_or_default();
                warn!("API error for version {}: {}", start_version, &error_text[..error_text.len().min(200)]);
                return Ok(Vec::new()); // Return empty instead of error
            }
            
            // Try to parse as JSON
            let text = response.text().await?;
            
            // Check if it's an error response
            if text.contains("\"error\"") || text.contains("\"message\"") {
                warn!("API returned error for version {}: {}", start_version, &text[..text.len().min(200)]);
                return Ok(Vec::new());
            }
            
            // Parse as transactions
            match serde_json::from_str::<Vec<Transaction>>(&text) {
                Ok(txs) => Ok(txs),
                Err(e) => {
                    warn!("Failed to parse transactions at version {}: {}", start_version, e);
                    Ok(Vec::new()) // Return empty instead of failing
                }
            }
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
        let base = self.base_url.trim_end_matches('/');
        let path = if base.ends_with("/v1") { "" } else { "/v1" };
        let url = format!("{}{}/transactions/by_version/{}", base, path, version);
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
        let base = self.base_url.trim_end_matches('/');
        let path = if base.ends_with("/v1") { "" } else { "/v1" };
        let url = format!("{}{}/transactions/by_hash/{}", base, path, hash);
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
        let base = self.base_url.trim_end_matches('/');
        let path = if base.ends_with("/v1") { "" } else { "/v1" };
        let url = format!("{}{}/", base, path);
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
        let base = self.base_url.trim_end_matches('/');
        let path = if base.ends_with("/v1") { "" } else { "/v1" };
        let url = format!(
            "{}{}/accounts/{}/resource/{}",
            base, path, address, resource_type
        );
        let client = self.client.clone();
        Box::pin(async move {
            let response = client.get(&url).send().await?;
            let resource: serde_json::Value = response.json().await?;
            Ok(resource)
        })
    }
}

/// Decode transaction events, optionally filtering by contract address.
/// The contract_filter should be a hex address like "0x46566b4a16a1261ab400ab5b9067de84ba152b5eb4016b217187f2a2ca980c5a"
pub fn decode_transaction(tx: &Transaction, contract_filter: Option<&str>) -> Vec<WebSocketMessage> {
    let mut messages = Vec::new();
    let version = tx.version;
    let hash = tx.hash.clone();

    for event in &tx.events {
        let event_type = event.type_.clone();
        let data = event.data.clone();

        // If contract filter is set, check if this event's type contains the contract address
        if let Some(filter) = contract_filter {
            if !filter.is_empty() {
                let filter_lower = filter.to_lowercase();
                let event_type_lower = event_type.to_lowercase();
                
                // Check if event type contains the contract address
                // Event types look like: "0x46566b4a...::liquidity_pool::SwapEvent"
                if !event_type_lower.contains(&filter_lower) {
                    // Also check the payload function for the contract address
                    let payload_matches = tx.payload.as_ref()
                        .and_then(|p| p.function.as_ref())
                        .map(|f| f.to_lowercase().contains(&filter_lower))
                        .unwrap_or(false);
                    
                    if !payload_matches {
                        continue; // Skip events not from this contract
                    }
                }
            }
        }

        // Use Case 1: Decode Coin Transfers
        if event_type.contains("0x1::coin::TransferEvent") 
            || event_type.contains("0x1::coin::DepositEvent")
            || event_type.contains("0x1::coin::WithdrawEvent")
            || event_type.contains("TransferEvent")
            || event_type.contains("DepositEvent")
            || event_type.contains("0x1::fungible_asset::Deposit")
            || event_type.contains("0x1::fungible_asset::Withdraw") {
            
            // Extract contract address from event type
            let contract_addr = event_type.split("::").next().map(|s| s.to_string());
            
            if let Some(mut transfer) = decode_transfer(tx, event) {
                transfer.contract_address = contract_addr;
                messages.push(WebSocketMessage {
                    type_: "transfer".to_string(),
                    data: serde_json::to_value(transfer).unwrap_or_default(),
                    cursor: version,
                });
            }
        } 
        // Use Case 2: Decode DEX Swaps (specific swap decoding)
        else if event_type.contains("SwapEvent") 
            || (event_type.contains("Swap") && !event_type.contains("CollectFee") && !event_type.contains("AddLiquidity") && !event_type.contains("RemoveLiquidity"))
            || tx.payload.as_ref().and_then(|p| p.function.as_ref()).map(|f| f.contains("swap")).unwrap_or(false) {
            
            // Extract contract address from event type (e.g., "0x46566b4a...::liquidity_pool::SwapEvent")
            let contract_addr = event_type.split("::").next().map(|s| s.to_string());
            
            if let Some(mut swap) = decode_swap(tx, event) {
                swap.contract_address = contract_addr;
                messages.push(WebSocketMessage {
                    type_: "swap".to_string(),
                    data: serde_json::to_value(swap).unwrap_or_default(),
                    cursor: version,
                });
            }
        }
        // Use Case 3: Decode other DEX events (CollectFee, AddLiquidity, RemoveLiquidity, etc.)
        else if event_type.contains("liquidity_pool::") 
            || event_type.contains("CollectFee")
            || event_type.contains("AddLiquidity")
            || event_type.contains("RemoveLiquidity")
            || event_type.contains("Position")
            || (event_type.contains("Event") && !event_type.starts_with("0x1::")) {
            
            // Extract contract address and event name
            let parts: Vec<&str> = event_type.split("::").collect();
            let contract_addr = parts.first().map(|s| s.to_string()).unwrap_or_else(|| "unknown".to_string());
            let event_name = parts.last().map(|s| *s).unwrap_or("UnknownEvent");
            
            // Check if this is from a DEX contract (not standard library)
            if !contract_addr.starts_with("0x1") && contract_addr.len() > 10 {
                let account = tx.sender.clone().unwrap_or_else(|| "unknown".to_string());
                
                let dex_event = DexEvent {
                    version,
                    hash: hash.clone(),
                    account,
                    event_type: event_name.to_string(),
                    contract_address: contract_addr.clone(),
                    event_data: data.clone(),
                    timestamp: tx.timestamp.unwrap_or(0),
                };
                
                messages.push(WebSocketMessage {
                    type_: "dex_event".to_string(),
                    data: serde_json::to_value(dex_event).unwrap_or_default(),
                    cursor: version,
                });
            }
        }
        // Mint/Burn events
        else if event_type.contains("MintEvent") || event_type.contains("BurnEvent") {
            if let Some(mint_burn) = decode_mint_burn(tx, event) {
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
    }

    messages
}

fn decode_transfer(tx: &Transaction, event: &Event) -> Option<Transfer> {
    let data = event.data.as_object()?;
    
    // Movement uses different field names - try multiple patterns
    let from = data
        .get("from")
        .or_else(|| data.get("sender"))
        .and_then(|v| v.as_str())
        .map(|s| s.to_string())
        .or_else(|| {
            // Sometimes it's nested
            data.get("sender_address")
                .or_else(|| data.get("from_address"))
                .and_then(|v| v.as_str())
                .map(|s| s.to_string())
        })?;
    
    let to = data
        .get("to")
        .or_else(|| data.get("receiver"))
        .and_then(|v| v.as_str())
        .map(|s| s.to_string())
        .or_else(|| {
            data.get("receiver_address")
                .or_else(|| data.get("to_address"))
                .and_then(|v| v.as_str())
                .map(|s| s.to_string())
        })?;
    
    let amount = data
        .get("amount")
        .or_else(|| data.get("value"))
        .and_then(|v| v.as_u64())
        .or_else(|| {
            // Try string parsing
            data.get("amount")
                .or_else(|| data.get("value"))
                .and_then(|v| v.as_str())
                .and_then(|s| s.parse::<u64>().ok())
        })?;
    
    // Extract token type from event type or data
    let token_type = event.type_
        .split("::")
        .nth(2)
        .map(|s| s.split("<").next().unwrap_or(s).to_string())
        .or_else(|| {
            data.get("coin_type")
                .or_else(|| data.get("token_type"))
                .and_then(|v| v.as_str())
                .map(|s| s.to_string())
        })
        .unwrap_or_else(|| "unknown".to_string());

    Some(Transfer {
        version: tx.version,
        hash: tx.hash.clone(),
        from,
        to,
        amount,
        token_type,
        timestamp: tx.timestamp.unwrap_or(0),
        contract_address: None, // Will be set by caller
    })
}

fn decode_swap(tx: &Transaction, event: &Event) -> Option<Swap> {
    let data = event.data.as_object()?;
    let account = tx.sender.clone().unwrap_or_else(|| "unknown".to_string());
    
    // Try multiple field name patterns for DEX swaps
    let token_in = data
        .get("token_in")
        .or_else(|| data.get("token_x"))
        .or_else(|| data.get("coin_x"))
        .or_else(|| data.get("from_token"))
        .and_then(|v| v.as_str())
        .map(|s| s.to_string())
        .or_else(|| {
            // Sometimes it's in type arguments
            if let Some(payload) = &tx.payload {
                if let Some(func) = &payload.function {
                    if func.contains("swap") {
                        payload.type_arguments.get(0)
                            .map(|s| s.clone())
                    } else {
                        None
                    }
                } else {
                    None
                }
            } else {
                None
            }
        })
        .unwrap_or_else(|| "unknown".to_string());
    
    let token_out = data
        .get("token_out")
        .or_else(|| data.get("token_y"))
        .or_else(|| data.get("coin_y"))
        .or_else(|| data.get("to_token"))
        .and_then(|v| v.as_str())
        .map(|s| s.to_string())
        .or_else(|| {
            if let Some(payload) = &tx.payload {
                if let Some(func) = &payload.function {
                    if func.contains("swap") {
                        payload.type_arguments.get(1)
                            .map(|s| s.clone())
                    } else {
                        None
                    }
                } else {
                    None
                }
            } else {
                None
            }
        })
        .unwrap_or_else(|| "unknown".to_string());
    
    let amount_in = data
        .get("amount_in")
        .or_else(|| data.get("amount_x"))
        .or_else(|| data.get("from_amount"))
        .and_then(|v| v.as_u64())
        .or_else(|| {
            data.get("amount_in")
                .or_else(|| data.get("amount_x"))
                .and_then(|v| v.as_str())
                .and_then(|s| s.parse::<u64>().ok())
        })?;
    
    let amount_out = data
        .get("amount_out")
        .or_else(|| data.get("amount_y"))
        .or_else(|| data.get("to_amount"))
        .and_then(|v| v.as_u64())
        .or_else(|| {
            data.get("amount_out")
                .or_else(|| data.get("amount_y"))
                .and_then(|v| v.as_str())
                .and_then(|s| s.parse::<u64>().ok())
        })?;

    Some(Swap {
        version: tx.version,
        hash: tx.hash.clone(),
        account,
        token_in,
        token_out,
        amount_in,
        amount_out,
        timestamp: tx.timestamp.unwrap_or(0),
        contract_address: None, // Will be set by caller
    })
}

fn decode_mint_burn(tx: &Transaction, event: &Event) -> Option<MintBurn> {
    let data = event.data.as_object()?;
    let is_mint = event.type_.contains("Mint");
    let account = data
        .get("account")
        .and_then(|v| v.as_str())
        .map(|s| s.to_string())
        .or_else(|| tx.sender.clone())
        .unwrap_or_else(|| "unknown".to_string());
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
        timestamp: tx.timestamp.unwrap_or(0),
    })
}

pub async fn stream_transactions(state: Arc<AppState>) {
    // Start from a recent version (1000 transactions back) to catch up faster
    let mut current_version = match state.rest_client.get_ledger_info().await {
        Ok(info) => {
            // Start from 1000 transactions before the latest to catch up quickly
            let start_version = info.ledger_version.saturating_sub(1000);
            info!("Starting from ledger version: {} (latest: {})", start_version, info.ledger_version);
            start_version
        }
        Err(e) => {
            warn!("Failed to get ledger info, starting from 0: {}", e);
            0u64
        }
    };
    
    loop {
        // Get the current contract filter
        let contract_filter = state.contract_filter.read().await.clone();
        
        match state.grpc_client.get_transactions(current_version, 100).await {
            Ok(txs) => {
                if txs.is_empty() {
                    tokio::time::sleep(tokio::time::Duration::from_secs(1)).await;
                    continue;
                }

                for tx in txs {
                    let messages = decode_transaction(&tx, contract_filter.as_deref());
                    for msg in messages {
                        // Silently ignore if no subscribers - this is normal
                        let _ = state.tx_broadcast.send(msg);
                    }
                    current_version = current_version.max(tx.version + 1);
                }

                *state.cursor.write().await = current_version;
            }
            Err(e) => {
                warn!("Error fetching transactions: {}", e);
                // If we get an error, try to get the latest ledger version and continue from there
                if let Ok(info) = state.rest_client.get_ledger_info().await {
                    let latest = info.ledger_version;
                    if current_version < latest {
                        warn!("Resetting to latest version: {}", latest);
                        current_version = latest.saturating_sub(1000); // Start a bit back
                    }
                }
                tokio::time::sleep(tokio::time::Duration::from_secs(5)).await;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn test_decode_swap_event() {
        let tx_json = json!({
            "version": "54949409",
            "hash": "0xf2b4d899636f2302563e0824f0a3b23478b2e6d07b396b5752adb077e04c7a4e",
            "type": "user_transaction",
            "sender": "0xd196af9f71857c169a9dc358343af274a74cea30eb0cb70115ff7e604b8e3204",
            "events": [
                {
                    "guid": { "creation_number": "0", "account_address": "0x0" },
                    "sequence_number": "0",
                    "type": "0x46566b4a16a1261ab400ab5b9067de84ba152b5eb4016b217187f2a2ca980c5a::liquidity_pool::SwapEvent",
                    "data": {
                        "amount_in": "300",
                        "amount_out": "299",
                        "fee_amount": "1",
                        "is_exact_in": true,
                        "pool": "0x5aac8966e6f70d7027d8d98663057072ddef93645959ad6a15377bc314e1ae1"
                    }
                }
            ],
            "payload": {
                "function": "0x46566b4a16a1261ab400ab5b9067de84ba152b5eb4016b217187f2a2ca980c5a::scripts::swap_exact_fa_for_fa_multi_hops",
                "type_arguments": ["0x1::aptos_coin::AptosCoin", "0xother::token::Token"],
                "arguments": [],
                "type": "entry_function_payload"
            },
            "timestamp": "1736385396"
        });

        let tx: Transaction = serde_json::from_value(tx_json).expect("Failed to parse transaction");
        
        assert_eq!(tx.version, 54949409);
        assert_eq!(tx.sender.as_ref().unwrap(), "0xd196af9f71857c169a9dc358343af274a74cea30eb0cb70115ff7e604b8e3204");
        assert_eq!(tx.events.len(), 1);
        
        let messages = decode_transaction(&tx, None);
        assert!(!messages.is_empty());
        
        // Should have a swap message and an account_activity message
        let swap_msg = messages.iter().find(|m| m.type_ == "swap");
        assert!(swap_msg.is_some(), "Should decode swap event");
        
        let swap = swap_msg.unwrap();
        let swap_data: Swap = serde_json::from_value(swap.data.clone()).expect("Should parse swap");
        assert_eq!(swap_data.amount_in, 300);
        assert_eq!(swap_data.amount_out, 299);
        
        println!("Decoded swap: {:?}", swap_data);
    }

    #[test]
    fn test_decode_transfer_event() {
        let tx_json = json!({
            "version": "54948984",
            "hash": "0xabc123",
            "type": "user_transaction",
            "sender": "0xsender",
            "events": [
                {
                    "guid": { "creation_number": "0", "account_address": "0x0" },
                    "sequence_number": "0",
                    "type": "0x1::coin::WithdrawEvent",
                    "data": {
                        "amount": "23800000000"
                    }
                },
                {
                    "guid": { "creation_number": "0", "account_address": "0x0" },
                    "sequence_number": "0",
                    "type": "0x1::coin::DepositEvent",
                    "data": {
                        "amount": "23800000000"
                    }
                }
            ],
            "payload": {
                "function": "0x1::coin::transfer",
                "type_arguments": [],
                "arguments": [],
                "type": "entry_function_payload"
            }
        });

        let tx: Transaction = serde_json::from_value(tx_json).expect("Failed to parse transaction");
        let messages = decode_transaction(&tx, None);
        
        // Should have messages for the events
        assert!(!messages.is_empty());
        println!("Decoded {} messages from transfer tx", messages.len());
    }

    #[test]
    fn test_parse_real_transaction_format() {
        // Test parsing with real Movement API format
        let tx_json = json!({
            "version": "54949409",
            "hash": "0xf2b4d899636f2302563e0824f0a3b23478b2e6d07b396b5752adb077e04c7a4e",
            "state_change_hash": "0x6723b387bad5bfe956d352f190cd6e0d9ee7a8639bae49bbe4793aefe20d7174",
            "event_root_hash": "0xe2d78c2f67c40006754d6982e0a80146d80c11e4c867fda01e98de9b7f0826eb",
            "state_checkpoint_hash": null,
            "gas_used": "37",
            "success": true,
            "vm_status": "Executed successfully",
            "accumulator_root_hash": "0xd90541238402e7cf96f7affdd258477da996b93a4f43d4cf542391199691047a",
            "changes": [],
            "sender": "0xd196af9f71857c169a9dc358343af274a74cea30eb0cb70115ff7e604b8e3204",
            "sequence_number": "5949",
            "max_gas_amount": "5000",
            "gas_unit_price": "100",
            "expiration_timestamp_secs": "1736385396",
            "payload": {
                "function": "0x46566b4a16a1261ab400ab5b9067de84ba152b5eb4016b217187f2a2ca980c5a::scripts::swap_exact_fa_for_fa_multi_hops",
                "type_arguments": [],
                "arguments": [],
                "type": "entry_function_payload"
            },
            "signature": {
                "public_key": "0xd12cceb777f4f4ed370d10fe20a0a281b845cb18838651bfc305fd288a809cbf",
                "signature": "0xc379a4dc69b2092a8b76130faed382f5971ec3352026fa94297b3dfe48d857d2e1354051c4eb03d4faa876f41ceca675bbfaf76bcd66738c4370de4cc5463f04",
                "type": "ed25519_signature"
            },
            "events": [
                {
                    "guid": { "creation_number": "0", "account_address": "0x0" },
                    "sequence_number": "0",
                    "type": "0x1::fungible_asset::Withdraw",
                    "data": { "amount": "300", "store": "0xbd6f1fa97385f664cab27905fd1474a2bd68853030535e1ff2d418318185abe1" }
                }
            ],
            "timestamp": "1736385086123234",
            "type": "user_transaction"
        });

        let tx: Transaction = serde_json::from_value(tx_json).expect("Failed to parse real transaction format");
        
        assert_eq!(tx.version, 54949409);
        assert_eq!(tx.transaction_type.as_ref().unwrap(), "user_transaction");
        assert!(tx.success.unwrap());
        assert_eq!(tx.events.len(), 1);
        
        println!("Successfully parsed real Movement transaction format");
    }
}

