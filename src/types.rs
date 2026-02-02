use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Transaction {
    #[serde(deserialize_with = "deserialize_string_or_number")]
    pub version: u64,
    pub hash: String,
    #[serde(rename = "type", default, skip_serializing_if = "Option::is_none")]
    pub transaction_type: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sender: Option<String>,
    #[serde(deserialize_with = "deserialize_string_or_number_opt", default, skip_serializing_if = "Option::is_none")]
    pub sequence_number: Option<u64>,
    #[serde(deserialize_with = "deserialize_string_or_number_opt", default, skip_serializing_if = "Option::is_none")]
    pub max_gas_amount: Option<u64>,
    #[serde(deserialize_with = "deserialize_string_or_number_opt", default, skip_serializing_if = "Option::is_none")]
    pub gas_unit_price: Option<u64>,
    #[serde(deserialize_with = "deserialize_string_or_number_opt", default, skip_serializing_if = "Option::is_none")]
    pub expiration_timestamp_secs: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub payload: Option<TransactionPayload>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signature: Option<TransactionSignature>,
    #[serde(default)]
    pub events: Vec<Event>,
    #[serde(deserialize_with = "deserialize_string_or_number_opt", default)]
    pub timestamp: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub success: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vm_status: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gas_used: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub changes: Option<Vec<serde_json::Value>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state_change_hash: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub event_root_hash: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state_checkpoint_hash: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub accumulator_root_hash: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TransactionPayload {
    #[serde(rename = "type")]
    #[serde(deserialize_with = "deserialize_payload_type")]
    pub type_: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub function: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub type_arguments: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub arguments: Vec<serde_json::Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub code: Option<serde_json::Value>, // Can be string or object {"bytecode":"..."}
    // Allow extra fields for different payload types
    #[serde(flatten)]
    #[serde(default)]
    pub extra: serde_json::Value,
}

fn deserialize_payload_type<'de, D>(deserializer: D) -> Result<String, D::Error>
where
    D: serde::Deserializer<'de>,
{
    use serde::Deserialize;
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum StringOrObject {
        String(String),
        Object(serde_json::Value),
    }
    
    match StringOrObject::deserialize(deserializer)? {
        StringOrObject::String(s) => Ok(s),
        StringOrObject::Object(_) => Ok("unknown".to_string()), // If it's an object, just use "unknown"
    }
}

// TransactionSignature can be various formats, so we accept any JSON value
pub type TransactionSignature = serde_json::Value;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EventGuid {
    pub creation_number: String,
    pub account_address: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Event {
    #[serde(default)]
    pub guid: Option<EventGuid>,
    #[serde(default)]
    pub key: Option<String>,
    #[serde(deserialize_with = "deserialize_string_or_number")]
    pub sequence_number: u64,
    #[serde(rename = "type")]
    pub type_: String,
    pub data: serde_json::Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Transfer {
    pub version: u64,
    pub hash: String,
    pub from: String,
    pub to: String,
    pub amount: u64,
    pub token_type: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub contract_address: Option<String>, // The contract that emitted this event
    #[serde(skip_serializing)]
    pub timestamp: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Swap {
    pub version: u64,
    pub hash: String,
    pub account: String,
    pub token_in: String,
    pub token_out: String,
    pub amount_in: u64,
    pub amount_out: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub contract_address: Option<String>, // The contract that emitted this event
    #[serde(skip_serializing)]
    pub timestamp: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DexEvent {
    pub version: u64,
    pub hash: String,
    pub account: String,
    pub event_type: String, // e.g., "CollectFeeEvent", "AddLiquidityEvent", "RemoveLiquidityEvent"
    pub contract_address: String,
    pub event_data: serde_json::Value, // Raw event data
    #[serde(skip_serializing)]
    pub timestamp: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MintBurn {
    pub version: u64,
    pub hash: String,
    pub account: String,
    pub token_type: String,
    pub amount: i64,
    pub is_mint: bool,
    #[serde(skip_serializing)]
    pub timestamp: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AccountActivity {
    pub version: u64,
    pub hash: String,
    pub account: String,
    pub activity_type: String,
    pub details: serde_json::Value,
    #[serde(skip_serializing)]
    pub timestamp: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WebSocketMessage {
    #[serde(rename = "type")]
    pub type_: String,
    pub data: serde_json::Value,
    pub cursor: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LedgerInfo {
    pub chain_id: u8,
    #[serde(deserialize_with = "deserialize_string_or_number")]
    pub epoch: u64,
    #[serde(deserialize_with = "deserialize_string_or_number")]
    pub ledger_version: u64,
    #[serde(deserialize_with = "deserialize_string_or_number")]
    pub oldest_ledger_version: u64,
    #[serde(deserialize_with = "deserialize_string_or_number")]
    pub ledger_timestamp: u64,
    pub node_role: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub oldest_block_height: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub block_height: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub git_hash: Option<String>,
}

fn deserialize_string_or_number<'de, D>(deserializer: D) -> Result<u64, D::Error>
where
    D: serde::Deserializer<'de>,
{
    use serde::Deserialize;
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum StringOrNumber {
        String(String),
        Number(u64),
    }
    
    match StringOrNumber::deserialize(deserializer)? {
        StringOrNumber::String(s) => s.parse().map_err(serde::de::Error::custom),
        StringOrNumber::Number(n) => Ok(n),
    }
}

fn deserialize_string_or_number_opt<'de, D>(deserializer: D) -> Result<Option<u64>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    use serde::Deserialize;
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum StringOrNumber {
        String(String),
        Number(u64),
    }
    
    match Option::<StringOrNumber>::deserialize(deserializer)? {
        Some(StringOrNumber::String(s)) => s.parse().map(Some).map_err(serde::de::Error::custom),
        Some(StringOrNumber::Number(n)) => Ok(Some(n)),
        None => Ok(None),
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TransactionQuery {
    pub start: Option<u64>,
    pub limit: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HealthResponse {
    pub status: String,
    pub version: String,
    pub ledger_version: u64,
}

