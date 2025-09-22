use anyhow::Result;
use serde::{Deserialize, Serialize};
use std::env;

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct Config {
    pub binance: BinanceConfig,
    pub uniswap: UniswapConfig,
    pub kafka: KafkaConfig,
    pub pipeline: PipelineConfig,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct BinanceConfig {
    pub ws_url: String,
    pub symbol: String,
    pub topic: String,
    pub ping_interval_seconds: u64,
    pub pong_timeout_seconds: u64,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct UniswapConfig {
    pub rpc_url: String,
    pub pool_address: String,
    pub block_confirmations: u64,
    pub topic: String,
    pub swap_event_signature: String,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct KafkaConfig {
    pub bootstrap_servers: String,
    pub producer_timeout_ms: u64,
    pub batch_size: usize,
    pub batch_size_bytes: usize,
    pub linger_ms: u64,
    pub compression_type: String,
    pub acks: String,
    pub retries: u32,
    pub enable_idempotence: bool,
    pub max_in_flight_requests: usize,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct PipelineConfig {
    pub log_level: String,
    pub max_reconnect_attempts: u32,
    pub reconnect_delay_ms: u64,
    pub fetch_interval_seconds: u64,
}

impl Config {
    pub fn from_env() -> Result<Self> {
        dotenv::dotenv().ok();

        Ok(Self {
            binance: BinanceConfig {
                ws_url: env::var("BINANCE_WS_URL")
                    .unwrap_or_else(|_| "wss://stream.binance.com:9443/ws".to_string()),
                symbol: env::var("BINANCE_SYMBOL").unwrap_or_else(|_| "ethusdc".to_string()),
                topic: env::var("KAFKA_TOPIC_BINANCE_RAW")
                    .unwrap_or_else(|_| "raw.trades.binance".to_string()),
                ping_interval_seconds: env::var("WEBSOCKET_PING_INTERVAL_SECONDS")
                    .unwrap_or_else(|_| "30".to_string())
                    .parse()?,
                pong_timeout_seconds: env::var("WEBSOCKET_PONG_TIMEOUT_SECONDS")
                    .unwrap_or_else(|_| "10".to_string())
                    .parse()?,
            },
            uniswap: UniswapConfig {
                rpc_url: env::var("ETHEREUM_RPC_URL")?,
                pool_address: env::var("UNISWAP_POOL_ADDRESS")
                    .unwrap_or_else(|_| "0x88e6a0c2ddd26feeb64f039a2c41296fcb3f5640".to_string()),
                block_confirmations: env::var("UNISWAP_BLOCK_CONFIRMATIONS")
                    .unwrap_or_else(|_| "12".to_string())
                    .parse()?,
                topic: env::var("KAFKA_TOPIC_UNISWAP_RAW")
                    .unwrap_or_else(|_| "raw.trades.uniswap".to_string()),
                swap_event_signature: env::var("UNISWAP_SWAP_EVENT_SIGNATURE").unwrap_or_else(
                    |_| {
                        "0xc42079f94a6350d7e6235f29174924f928cc2ac818eb64fed8004e115fbcca67"
                            .to_string()
                    },
                ),
            },
            kafka: KafkaConfig {
                bootstrap_servers: env::var("KAFKA_BOOTSTRAP_SERVERS")
                    .unwrap_or_else(|_| "localhost:9092".to_string()),
                producer_timeout_ms: env::var("KAFKA_PRODUCER_TIMEOUT_MS")
                    .unwrap_or_else(|_| "5000".to_string())
                    .parse()?,
                batch_size: env::var("KAFKA_PRODUCER_BATCH_SIZE")
                    .unwrap_or_else(|_| "100".to_string())
                    .parse()?,
                batch_size_bytes: env::var("KAFKA_PRODUCER_BATCH_SIZE_BYTES")
                    .unwrap_or_else(|_| "65536".to_string())
                    .parse()?,
                linger_ms: env::var("KAFKA_PRODUCER_LINGER_MS")
                    .unwrap_or_else(|_| "10".to_string())
                    .parse()?,
                compression_type: env::var("KAFKA_COMPRESSION_TYPE")
                    .unwrap_or_else(|_| "snappy".to_string()),
                acks: env::var("KAFKA_PRODUCER_ACKS").unwrap_or_else(|_| "all".to_string()),
                retries: env::var("KAFKA_PRODUCER_RETRIES")
                    .unwrap_or_else(|_| "3".to_string())
                    .parse()?,
                enable_idempotence: env::var("KAFKA_ENABLE_IDEMPOTENCE")
                    .unwrap_or_else(|_| "true".to_string())
                    .parse()?,
                max_in_flight_requests: env::var("KAFKA_MAX_IN_FLIGHT_REQUESTS")
                    .unwrap_or_else(|_| "5".to_string())
                    .parse()?,
            },
            pipeline: PipelineConfig {
                log_level: env::var("LOG_LEVEL").unwrap_or_else(|_| "info".to_string()),
                max_reconnect_attempts: env::var("MAX_RECONNECT_ATTEMPTS")
                    .unwrap_or_else(|_| "10".to_string())
                    .parse()?,
                reconnect_delay_ms: env::var("RECONNECT_DELAY_MS")
                    .unwrap_or_else(|_| "1000".to_string())
                    .parse()?,
                fetch_interval_seconds: env::var("FETCH_INTERVAL_SECONDS")
                    .unwrap_or_else(|_| "1".to_string())
                    .parse()?,
            },
        })
    }
}
