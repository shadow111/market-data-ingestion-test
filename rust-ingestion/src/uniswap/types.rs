use bigdecimal::num_bigint::BigInt;
use bigdecimal::{BigDecimal, ToPrimitive};
use chrono::{DateTime, Utc};
use ethers::types::{Log, U256};
use rust_decimal::prelude::*;
use serde::{Deserialize, Serialize};
use std::str::FromStr;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UniswapSwapEvent {
    pub sender: String,
    pub recipient: String,
    pub amount0: String,
    pub amount1: String,
    pub sqrt_price_x96: String,
    pub liquidity: String,
    pub tick: i32,
    pub block_number: u64,
    pub block_timestamp: u64,
    pub transaction_hash: String,
    pub log_index: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RawUniswapTrade {
    pub event_id: String,
    pub timestamp: DateTime<Utc>,
    pub venue: String,
    pub symbol: String,
    pub pool_address: String,
    pub price: String,
    pub volume: String,
    pub side: String,
    pub sender: String,
    pub recipient: String,
    pub amount0: String,
    pub amount1: String,
    pub sqrt_price_x96: String,
    pub tick: i32,
    pub block_number: u64,
    pub transaction_hash: String,
    pub log_index: u64,
    pub confirmations: u64,
    pub confirmation_status: String,
    pub ingestion_timestamp: DateTime<Utc>,
}

impl UniswapSwapEvent {
    pub fn from_log(log: &Log, block_timestamp: u64) -> Result<Self, String> {
        if log.topics.len() < 3 {
            return Err("Invalid swap event: insufficient topics".to_string());
        }

        // Parse event data (amount0, amount1, sqrtPriceX96, liquidity, tick)
        let data = log.data.to_vec();
        if data.len() < 160 {
            return Err("Invalid swap event: insufficient data".to_string());
        }

        let sender = format!("0x{}", hex::encode(&log.topics[1].as_bytes()[12..]));
        let recipient = format!("0x{}", hex::encode(&log.topics[2].as_bytes()[12..]));

        // Parse amounts (can be negative, so we handle as i256)
        let amount0_bytes = &data[0..32];
        let amount1_bytes = &data[32..64];
        let sqrt_price_bytes = &data[64..96];
        let liquidity_bytes = &data[96..128];
        let tick_bytes = &data[128..160];

        let amount0 = Self::parse_signed_uint256(amount0_bytes);
        let amount1 = Self::parse_signed_uint256(amount1_bytes);
        let sqrt_price_x96 = U256::from_big_endian(sqrt_price_bytes).to_string();
        let liquidity = U256::from_big_endian(liquidity_bytes).to_string();
        let tick = Self::parse_int24(tick_bytes);

        Ok(Self {
            sender,
            recipient,
            amount0,
            amount1,
            sqrt_price_x96,
            liquidity,
            tick,
            block_number: log
                .block_number
                .ok_or_else(|| "Missing block number in log".to_string())?
                .as_u64(),
            block_timestamp,
            transaction_hash: format!(
                "0x{}",
                hex::encode(
                    log.transaction_hash
                        .ok_or_else(|| "Missing transaction hash in log".to_string())?
                )
            ),
            log_index: log
                .log_index
                .ok_or_else(|| "Missing log index".to_string())?
                .as_u64(),
        })
    }

    fn parse_signed_uint256(bytes: &[u8]) -> String {
        // Check if negative (first bit is 1)
        if bytes[0] & 0x80 != 0 {
            // Two's complement for negative number
            let mut inverted = vec![0u8; 32];
            for i in 0..32 {
                inverted[i] = !bytes[i];
            }
            let mut value = U256::from_big_endian(&inverted);
            value = value + U256::from(1);
            format!("-{}", value)
        } else {
            U256::from_big_endian(bytes).to_string()
        }
    }

    fn parse_int24(bytes: &[u8]) -> i32 {
        // Take last 3 bytes for int24
        let mut value = ((bytes[29] as i32) << 16) | ((bytes[30] as i32) << 8) | (bytes[31] as i32);

        if value & 0x800000 != 0 {
            value |= 0xFF000000u32 as i32;
        }

        value
    }

    pub fn to_raw_trade(self, pool_address: &str, confirmations: u64) -> RawUniswapTrade {
        let event_id = format!(
            "uniswap_v3_{}_{}_{}",
            self.block_number, self.transaction_hash, self.log_index
        );

        let timestamp =
            DateTime::from_timestamp(self.block_timestamp as i64, 0).unwrap_or_else(Utc::now);

        let price = self.calculate_price();

        let volume = self.calculate_volume();

        let side = if self.amount1.starts_with('-') {
            "buy"
        } else {
            "sell"
        };

        let confirmation_status = match confirmations {
            0 => "unconfirmed",
            1..=2 => "pending",
            3..=11 => "safe",
            _ => "finalized",
        }
        .to_string();

        RawUniswapTrade {
            event_id,
            timestamp,
            venue: "uniswap_v3".to_string(),
            symbol: "ETH/USDC".to_string(),
            pool_address: pool_address.to_string(),
            price,
            volume: volume.to_string(),
            side: side.to_string(),
            sender: self.sender,
            recipient: self.recipient,
            amount0: self.amount0,
            amount1: self.amount1,
            sqrt_price_x96: self.sqrt_price_x96,
            tick: self.tick,
            block_number: self.block_number,
            transaction_hash: self.transaction_hash,
            log_index: self.log_index,
            confirmations,
            confirmation_status,
            ingestion_timestamp: Utc::now(),
        }
    }

    fn scale_down(raw_str: &str, decimals: i32) -> Option<BigDecimal> {
        let raw = BigDecimal::from_str(raw_str).ok()?;
        let factor = BigDecimal::new(BigInt::from(1u8), decimals as i64); // == 10^-decimals
        Some(raw * factor) // multiply by 10^-decimals
    }

    fn calculate_price(&self) -> String {
        let usdc_abs = match Self::scale_down(self.amount0.trim_start_matches('-'), 6) {
            Some(v) => v.abs(),
            None => return "0.000000".to_string(),
        };
        let eth_abs = match Self::scale_down(self.amount1.trim_start_matches('-'), 18) {
            Some(v) => v.abs(),
            None => return "0.000000".to_string(),
        };

        if eth_abs.is_zero() {
            return "0.000000".to_string();
        }

        let px = (&usdc_abs / &eth_abs).to_f64().unwrap_or(0.0);
        format!("{:.6}", px)
    }

    fn calculate_volume(&self) -> String {
        // Volume in ETH from |amount1| with 18 decimals
        match Self::scale_down(self.amount1.trim_start_matches('-'), 18) {
            Some(v) => v.with_scale(18).to_string(), // keep 18 dp
            None => "0".to_string(),
        }
    }
}
