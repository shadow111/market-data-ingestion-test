use super::types::{BinanceSubscription, BinanceTrade, RawBinanceTrade};
use crate::config::BinanceConfig;
use crate::kafka::KafkaProducerWrapper;
use anyhow::{anyhow, Result};
use futures::stream::{SplitSink, SplitStream};
use futures::{SinkExt, StreamExt};
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpStream;
use tokio::time::sleep;
use tokio_tungstenite::tungstenite::{Message, Utf8Bytes};
use tokio_tungstenite::{connect_async, MaybeTlsStream, WebSocketStream};
use tracing::{debug, error, info, warn};

pub struct BinanceWebSocketHandler {
    config: BinanceConfig,
    producer: Arc<KafkaProducerWrapper>,
    max_reconnect_attempts: u32,
    reconnect_delay_ms: u64,
}

impl BinanceWebSocketHandler {
    pub fn new(
        config: BinanceConfig,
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
            info!("Connecting to Binance WebSocket (attempt {})", attempt);

            match self.connect_and_stream().await {
                Ok(_) => {
                    info!("Binance WebSocket connection closed normally");
                    attempt = 0;
                    retry_delay = Duration::from_millis(self.reconnect_delay_ms);
                }
                Err(e) => {
                    error!("Binance WebSocket error: {}", e);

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

    async fn connect_and_stream(&self) -> Result<()> {
        let url = format!(
            "{}/{}@trade",
            self.config.ws_url,
            self.config.symbol.to_lowercase()
        );
        info!("Connecting to Binance WebSocket: {}", url);

        let (ws_stream, _) = connect_async(&url).await?;
        info!("Connected to Binance WebSocket successfully");

        let (mut write, read) = ws_stream.split();

        let subscription = BinanceSubscription::new_trade_stream(&self.config.symbol);
        let sub_msg = serde_json::to_string(&subscription)?;
        write.send(Message::Text(Utf8Bytes::from(sub_msg))).await?;
        info!("Subscribed to {} trade stream", self.config.symbol);

        self.process_messages(read, write).await
    }

    async fn process_messages(
        &self,
        mut read: SplitStream<WebSocketStream<MaybeTlsStream<TcpStream>>>,
        mut write: SplitSink<WebSocketStream<MaybeTlsStream<TcpStream>>, Message>,
    ) -> Result<()> {
        let mut ping_interval =
            tokio::time::interval(Duration::from_secs(self.config.ping_interval_seconds));

        loop {
            tokio::select! {
                msg = read.next() => {
                    match msg {
                        Some(Ok(Message::Text(text))) => {
                            if let Err(e) = self.handle_message(&text).await {
                                error!("Error handling message: {}", e);
                            }
                        }
                        Some(Ok(Message::Ping(data))) => {
                            debug!("Received ping, sending pong");
                            write.send(Message::Pong(data)).await?;
                        }
                        Some(Ok(Message::Pong(_))) => {
                            debug!("Received pong");
                        }
                        Some(Ok(Message::Close(_))) => {
                            info!("Received close frame");
                            break;
                        }
                        Some(Err(e)) => {
                            error!("WebSocket error: {}", e);
                            break;
                        }
                        None => {
                            warn!("WebSocket stream ended");
                            break;
                        }
                        _ => {}
                    }
                }

                _ = ping_interval.tick() => {
                    debug!("Sending ping");
                    if let Err(e) = write.send(Message::Ping(vec![].into())).await {
                        error!("Failed to send ping: {}", e);
                        break;
                    }
                }
            }
        }

        Ok(())
    }

    async fn handle_message(&self, text: &str) -> Result<()> {
        if text.contains("result") || text.contains("SUBSCRIBE") {
            debug!("Received subscription confirmation");
            return Ok(());
        }

        match serde_json::from_str::<BinanceTrade>(text) {
            Ok(trade) => {
                debug!("Received trade: {:?}", trade);

                let raw_trade = RawBinanceTrade::from(trade);

                self.producer
                    .send_message(&self.config.topic, Some(&raw_trade.event_id), &raw_trade)
                    .await?;

                debug!("Trade sent to Kafka: {}", raw_trade.event_id);
            }
            Err(e) => {
                warn!("Failed to parse trade message: {} - Raw: {}", e, text);
            }
        }

        Ok(())
    }
}
