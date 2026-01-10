module test_decoder::test_decoder {
    use std::signer;
    use aptos_framework::coin;
    use aptos_framework::event;

    // Move 2: Using enum for event types (better type safety)
    enum TokenEvent has store, drop {
        Transfer { from: address, to: address, amount: u64, coin_type: String },
        Swap { token_in: String, token_out: String, amount_in: u64, amount_out: u64, account: address },
    }

    // Legacy structs for backward compatibility with decoder
    struct SwapEvent has drop, store {
        token_in: String,
        token_out: String,
        amount_in: u64,
        amount_out: u64,
        account: address,
    }

    struct TransferEvent has drop, store {
        from: address,
        to: address,
        amount: u64,
        coin_type: String,
    }

    #[view]
    public fun get_swap_event_type(): String {
        std::string::utf8(b"test_decoder::test_decoder::SwapEvent")
    }

    #[view]
    public fun get_transfer_event_type(): String {
        std::string::utf8(b"test_decoder::test_decoder::TransferEvent")
    }

    /// Test function: Simulate a coin transfer
    /// This will emit a TransferEvent that our decoder can pick up
    public entry fun test_transfer<CoinType>(
        account: &signer,
        to: address,
        amount: u64,
    ) {
        // Move 2: Receiver style - coin::transfer can use receiver style if available
        coin::transfer<CoinType>(account, to, amount);
        
        let coin_type = std::string::utf8(b"CoinType");
        // Move 2: Using signer::address_of with receiver style
        let from_addr = signer::address_of(account);
        
        event::emit(TransferEvent {
            from: from_addr,
            to,
            amount,
            coin_type,
        });
    }

    /// Test function: Simulate a DEX swap
    /// This will emit a SwapEvent that our decoder can pick up
    public entry fun test_swap<CoinTypeX, CoinTypeY>(
        account: &signer,
        amount_in: u64,
        amount_out: u64,
    ) {
        let token_in = std::string::utf8(b"CoinTypeX");
        let token_out = std::string::utf8(b"CoinTypeY");
        let account_addr = signer::address_of(account);
        
        event::emit(SwapEvent {
            token_in,
            token_out,
            amount_in,
            amount_out,
            account: account_addr,
        });
    }

    /// Combined function: Transfer and then swap
    public entry fun transfer_and_swap<CoinTypeX, CoinTypeY>(
        account: &signer,
        to: address,
        transfer_amount: u64,
        swap_amount_in: u64,
        swap_amount_out: u64,
    ) {
        // First transfer
        coin::transfer<CoinTypeX>(account, to, transfer_amount);
        
        let coin_type = std::string::utf8(b"CoinTypeX");
        let from_addr = signer::address_of(account);
        
        event::emit(TransferEvent {
            from: from_addr,
            to,
            amount: transfer_amount,
            coin_type,
        });

        // Then swap
        let token_in = std::string::utf8(b"CoinTypeX");
        let token_out = std::string::utf8(b"CoinTypeY");
        
        event::emit(SwapEvent {
            token_in,
            token_out,
            amount_in: swap_amount_in,
            amount_out: swap_amount_out,
            account: from_addr,
        });
    }

    // Move 2: Example using enum with pattern matching
    package fun process_token_event(event: &TokenEvent) {
        match (event) {
            TokenEvent::Transfer { from, to, amount, coin_type } => {
                // Process transfer
            },
            TokenEvent::Swap { token_in, token_out, amount_in, amount_out, account } => {
                // Process swap
            },
        }
    }
}

