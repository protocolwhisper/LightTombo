use serde_json::json;

const MOVEMENT_RPC: &str = "https://rpc.ankr.com/http/movement_mainnet/v1";

#[tokio::test]
async fn test_ledger_info() {
    let client = reqwest::Client::new();
    let response = client.get(MOVEMENT_RPC).send().await.unwrap();
    assert!(response.status().is_success());
    
    let ledger_info: serde_json::Value = response.json().await.unwrap();
    assert!(ledger_info.get("chain_id").is_some());
    assert!(ledger_info.get("ledger_version").is_some());
    assert!(ledger_info.get("epoch").is_some());
    
    println!("Ledger Info: {}", serde_json::to_string_pretty(&ledger_info).unwrap());
}

#[tokio::test]
async fn test_fetch_transactions() {
    let client = reqwest::Client::new();
    
    // First get latest ledger version
    let ledger_response = client.get(MOVEMENT_RPC).send().await.unwrap();
    let ledger_info: serde_json::Value = ledger_response.json().await.unwrap();
    let latest_version: u64 = ledger_info["ledger_version"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    
    // Fetch recent transactions
    let start = latest_version.saturating_sub(10);
    let url = format!("{}/transactions?start={}&limit=5", MOVEMENT_RPC, start);
    let response = client.get(&url).send().await.unwrap();
    assert!(response.status().is_success());
    
    let transactions: Vec<serde_json::Value> = response.json().await.unwrap();
    assert!(!transactions.is_empty());
    
    println!("Fetched {} transactions starting from version {}", transactions.len(), start);
    for tx in &transactions {
        println!(
            "  - Version {}: type={}, events={}",
            tx["version"],
            tx["type"].as_str().unwrap_or("unknown"),
            tx["events"].as_array().map(|e| e.len()).unwrap_or(0)
        );
    }
}

#[tokio::test]
async fn test_find_user_transactions_with_events() {
    let client = reqwest::Client::new();
    
    // Get latest version
    let ledger_response = client.get(MOVEMENT_RPC).send().await.unwrap();
    let ledger_info: serde_json::Value = ledger_response.json().await.unwrap();
    let latest_version: u64 = ledger_info["ledger_version"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    
    // Search backwards to find user transactions with events
    let mut found_with_events = Vec::new();
    let mut start = latest_version.saturating_sub(100);
    
    for _ in 0..5 {
        let url = format!("{}/transactions?start={}&limit=100", MOVEMENT_RPC, start);
        let response = client.get(&url).send().await.unwrap();
        let transactions: Vec<serde_json::Value> = response.json().await.unwrap();
        
        for tx in transactions {
            if tx["type"].as_str() == Some("user_transaction") {
                let events = tx["events"].as_array();
                if let Some(events) = events {
                    if !events.is_empty() {
                        found_with_events.push(tx.clone());
                        if found_with_events.len() >= 5 {
                            break;
                        }
                    }
                }
            }
        }
        
        if found_with_events.len() >= 5 {
            break;
        }
        start = start.saturating_sub(100);
    }
    
    println!("\nFound {} user transactions with events:", found_with_events.len());
    for tx in &found_with_events {
        let events = tx["events"].as_array().unwrap();
        println!(
            "\n  Version {}: sender={}",
            tx["version"],
            tx["sender"].as_str().unwrap_or("?")
        );
        println!("    Function: {:?}", tx["payload"]["function"]);
        println!("    Events ({}):", events.len());
        for event in events.iter().take(3) {
            println!("      - Type: {}", event["type"].as_str().unwrap_or("?"));
        }
    }
    
    assert!(!found_with_events.is_empty(), "Should find at least one user transaction with events");
}

#[tokio::test]
async fn test_decode_transfer_events() {
    let client = reqwest::Client::new();
    
    // Get latest version
    let ledger_response = client.get(MOVEMENT_RPC).send().await.unwrap();
    let ledger_info: serde_json::Value = ledger_response.json().await.unwrap();
    let latest_version: u64 = ledger_info["ledger_version"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    
    // Search for coin transfer events
    let mut found_transfers = Vec::new();
    let mut start = latest_version.saturating_sub(500);
    
    for _ in 0..10 {
        let url = format!("{}/transactions?start={}&limit=100", MOVEMENT_RPC, start);
        let response = client.get(&url).send().await.unwrap();
        
        if !response.status().is_success() {
            start = start.saturating_sub(100);
            continue;
        }
        
        let transactions: Vec<serde_json::Value> = response.json().await.unwrap();
        
        for tx in transactions {
            if let Some(events) = tx["events"].as_array() {
                for event in events {
                    let event_type = event["type"].as_str().unwrap_or("");
                    if event_type.contains("coin") || event_type.contains("Transfer") || event_type.contains("Deposit") {
                        found_transfers.push(json!({
                            "version": tx["version"],
                            "event_type": event_type,
                            "data": event["data"]
                        }));
                        if found_transfers.len() >= 10 {
                            break;
                        }
                    }
                }
            }
            if found_transfers.len() >= 10 {
                break;
            }
        }
        
        if found_transfers.len() >= 10 {
            break;
        }
        start = start.saturating_sub(100);
    }
    
    println!("\nFound {} potential transfer events:", found_transfers.len());
    for transfer in &found_transfers {
        println!("  - Version {}: {}", transfer["version"], transfer["event_type"]);
        println!("    Data: {}", serde_json::to_string(&transfer["data"]).unwrap_or_default());
    }
}

#[tokio::test]
async fn test_local_service_health() {
    let client = reqwest::Client::new();
    
    // Test if local service is running
    match client.get("http://localhost:3000/-/healthy").send().await {
        Ok(response) => {
            if response.status().is_success() {
                let health: serde_json::Value = response.json().await.unwrap();
                println!("Local service health: {}", serde_json::to_string_pretty(&health).unwrap());
                assert_eq!(health["status"], "healthy");
            } else {
                println!("Local service returned error: {:?}", response.status());
            }
        }
        Err(e) => {
            println!("Local service not running (expected if not started): {}", e);
        }
    }
}

#[tokio::test]
async fn test_local_service_transactions() {
    let client = reqwest::Client::new();
    
    // First check if service is running
    let health = client.get("http://localhost:3000/-/healthy").send().await;
    if health.is_err() || !health.unwrap().status().is_success() {
        println!("Skipping test - local service not running");
        return;
    }
    
    // Get ledger info
    let ledger_response = client.get("http://localhost:3000/").send().await.unwrap();
    let ledger_info: serde_json::Value = ledger_response.json().await.unwrap();
    println!("Ledger info from local service: {}", serde_json::to_string_pretty(&ledger_info).unwrap());
    
    // Get transactions
    let latest_version = ledger_info["ledger_version"].as_u64().unwrap_or(0);
    let start = latest_version.saturating_sub(5);
    let url = format!("http://localhost:3000/transactions?start={}&limit=3", start);
    let response = client.get(&url).send().await.unwrap();
    
    if response.status().is_success() {
        let transactions: Vec<serde_json::Value> = response.json().await.unwrap();
        println!("\nFetched {} transactions from local service:", transactions.len());
        for tx in &transactions {
            println!("  - Version {}: events={}", tx["version"], tx["events"].as_array().map(|e| e.len()).unwrap_or(0));
        }
    } else {
        let error: serde_json::Value = response.json().await.unwrap();
        println!("Error from local service: {:?}", error);
    }
}

