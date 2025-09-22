use super::types::UniswapSwapEvent;
use crate::config::UniswapConfig;
use crate::kafka::KafkaProducerWrapper;
use anyhow::{anyhow, Result};
use ethers::prelude::*;
use ethers::providers::{Provider, Ws};
use ethers::types::{Address, Filter, Log, H256};
use std::sync::Arc;
use std::time::Duration;
use tokio::time::sleep;
use tracing::{debug, error, info, warn};

pub struct UniswapEventListener {
    config: UniswapConfig,
    producer: Arc<KafkaProducerWrapper>,
    max_reconnect_attempts: u32,
    reconnect_delay_ms: u64,
}

impl UniswapEventListener {
    pub fn new(
        config: UniswapConfig,
        producer: Arc<KafkaProducerWrapper>,
        max_reconnect_attempts: u32,
        reconnect_delay_ms: u64,
    ) -> Self {
        Self {
            config,
            producer,
            max_reconnect_attempts,
            reconnect_delay_ms,
        }
    }

    pub async fn run(&self) -> Result<()> {
        let mut retry_delay = Duration::from_millis(self.reconnect_delay_ms);
        let mut attempt = 0;

        loop {
            attempt += 1;
            info!("Connecting to Ethereum WebSocket (attempt {})", attempt);

            match self.connect_and_listen().await {
                Ok(_) => {
                    info!("Ethereum WebSocket connection closed normally");
                    attempt = 0;
                    retry_delay = Duration::from_millis(self.reconnect_delay_ms);
                }
                Err(e) => {
                    error!("Ethereum WebSocket error: {}", e);

                    if attempt >= self.max_reconnect_attempts {
                        error!("Max reconnection attempts reached, giving up");
                        return Err(anyhow!("Max reconnection attempts exceeded"));
                    }

                    warn!("Reconnecting in {:?}...", retry_delay);
                    sleep(retry_delay).await;

                    retry_delay = std::cmp::min(retry_delay * 2, Duration::from_secs(60));
                }
            }
        }
    }

    async fn connect_and_listen(&self) -> Result<()> {
        info!("Connecting to Ethereum node: {}", self.config.rpc_url);

        let ws = Ws::connect(&self.config.rpc_url).await?;
        let provider = Provider::new(ws);
        info!("Connected to Ethereum node successfully");

        let current_block = provider.get_block_number().await?;
        info!("Current block: {}", current_block);

        let pool_address: Address = self.config.pool_address.parse()?;
        let swap_topic = self.config.swap_event_signature.parse::<H256>()?;

        let filter = Filter::new()
            .address(pool_address)
            .topic0(swap_topic)
            .from_block(current_block);

        // Subscribe to events
        let mut stream = provider.subscribe_logs(&filter).await?;
        info!(
            "Subscribed to Uniswap swap events for pool: {}",
            self.config.pool_address
        );

        while let Some(log) = stream.next().await {
            if let Err(e) = self.handle_log(log, &provider).await {
                error!("Error handling log: {}", e);
            }
        }

        Ok(())
    }

    async fn handle_log(&self, log: Log, provider: &Provider<Ws>) -> Result<()> {
        let block_number = log.block_number.ok_or_else(|| anyhow!("No block number"))?;
        let block_num = block_number.as_u64();

        debug!("Received swap event in block {}", block_num);

        let current_block = provider.get_block_number().await?;
        let confirmations = current_block.saturating_sub(block_number).as_u64();

        debug!("Event has {} confirmations", confirmations);

        let block = provider
            .get_block(block_number)
            .await?
            .ok_or_else(|| anyhow!("Block not found"))?;
        let block_timestamp = block.timestamp.as_u64();

        match UniswapSwapEvent::from_log(&log, block_timestamp) {
            Ok(swap_event) => {
                debug!("Parsed swap event: {:?}", swap_event);

                let raw_trade = swap_event.to_raw_trade(&self.config.pool_address, confirmations);

                self.producer
                    .send_message(&self.config.topic, Some(&raw_trade.event_id), &raw_trade)
                    .await?;

                info!("Swap event sent to Kafka: {} - Price: {}, Volume: {}, Confirmations: {}, Status: {}",
                    raw_trade.event_id, raw_trade.price, raw_trade.volume,
                    raw_trade.confirmations, raw_trade.confirmation_status);
            }
            Err(e) => {
                error!("Failed to parse swap event: {}", e);
            }
        }

        Ok(())
    }
}
