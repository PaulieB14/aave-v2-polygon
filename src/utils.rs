use substreams::scalar::BigInt;

/// Convert an address byte slice to a lowercase 0x-prefixed hex string.
pub fn addr(bytes: &[u8]) -> String {
    format!("0x{}", hex::encode(bytes))
}

/// Convert a raw hash byte slice to a lowercase 0x-prefixed hex string.
pub fn hash(bytes: &[u8]) -> String {
    format!("0x{}", hex::encode(bytes))
}

/// Convert a substreams BigInt (uint256 / any uint from abigen) to decimal string.
pub fn u256_to_str(v: &BigInt) -> String {
    v.to_string()
}

/// Safely convert a BigInt (small uint16/uint32 fields) to u32.
pub fn bigint_to_u32(v: &BigInt) -> u32 {
    v.to_string().parse::<u32>().unwrap_or(0)
}

/// Concatenate tx_hash and log_index into a unique row ID.
pub fn row_id(tx_hash: &str, log_index: u64) -> String {
    format!("{}-{}", tx_hash, log_index)
}
