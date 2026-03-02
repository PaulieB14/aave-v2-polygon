/// Convert a raw address byte slice to a lowercase 0x-prefixed hex string.
pub fn addr(bytes: &[u8]) -> String {
    format!("0x{}", hex::encode(bytes))
}

/// Convert a raw 32-byte hash to a lowercase 0x-prefixed hex string.
pub fn hash(bytes: &[u8]) -> String {
    format!("0x{}", hex::encode(bytes))
}

/// Convert an ethabi::Uint (U256) to a decimal string.
pub fn u256_to_str(v: &ethabi::Uint) -> String {
    v.to_string()
}

/// Concatenate tx_hash and log_index into a unique row ID.
pub fn row_id(tx_hash: &str, log_index: u64) -> String {
    format!("{}-{}", tx_hash, log_index)
}
