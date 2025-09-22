use crate::config::KafkaConfig;
use anyhow::Result;
use rdkafka::config::ClientConfig;
use rdkafka::producer::{FutureProducer, FutureRecord, Producer};
use rdkafka::util::Timeout;
use serde::Serialize;
use std::time::Duration;
use thiserror::Error;
use tracing::{debug, error, info, warn};

#[derive(Error, Debug)]
pub enum ProducerError {
    #[error("Failed to create producer: {0}")]
    Creation(String),
    #[error("Failed to send message: {0}")]
    Send(String),
    #[error("Serialization error: {0}")]
    Serialization(String),
}

pub struct KafkaProducerWrapper {
    producer: FutureProducer,
    timeout: Duration,
}

impl KafkaProducerWrapper {
    pub fn new(config: &KafkaConfig) -> Result<Self, ProducerError> {
        let producer: FutureProducer = ClientConfig::new()
            .set("bootstrap.servers", &config.bootstrap_servers)
            .set("message.timeout.ms", config.producer_timeout_ms.to_string())
            .set("compression.type", &config.compression_type)
            .set("batch.size", config.batch_size_bytes.to_string())
            .set("linger.ms", config.linger_ms.to_string())
            .set("acks", &config.acks)
            .set("enable.idempotence", config.enable_idempotence.to_string())
            .set(
                "max.in.flight.requests.per.connection",
                config.max_in_flight_requests.to_string(),
            )
            .set("retries", config.retries.to_string())
            .create()
            .map_err(|e| ProducerError::Creation(e.to_string()))?;

        info!(
            "Kafka producer created successfully for servers: {}",
            config.bootstrap_servers
        );

        Ok(Self {
            producer,
            timeout: Duration::from_millis(config.producer_timeout_ms),
        })
    }

    pub async fn send_message<T: Serialize>(
        &self,
        topic: &str,
        key: Option<&str>,
        payload: &T,
    ) -> Result<(), ProducerError> {
        let payload_json = serde_json::to_string(payload)
            .map_err(|e| ProducerError::Serialization(e.to_string()))?;

        debug!("Sending message to topic '{}': {}", topic, payload_json);

        let mut record = FutureRecord::to(topic).payload(&payload_json);

        if let Some(k) = key {
            record = record.key(k);
        }

        match self
            .producer
            .send(record, Timeout::After(self.timeout))
            .await
        {
            Ok(delivery) => {
                debug!(
                    "Message delivered to topic '{}' partition {} offset {}",
                    topic, delivery.partition, delivery.offset
                );
                Ok(())
            }
            Err((e, _)) => {
                error!("Failed to send message to topic '{}': {}", topic, e);
                Err(ProducerError::Send(e.to_string()))
            }
        }
    }

    pub async fn send_batch<T: Serialize>(
        &self,
        topic: &str,
        messages: Vec<(Option<String>, T)>,
    ) -> Result<usize, ProducerError> {
        let mut successful = 0;

        for (key, payload) in messages {
            match self.send_message(topic, key.as_deref(), &payload).await {
                Ok(_) => successful += 1,
                Err(e) => {
                    warn!("Failed to send message in batch: {}", e);
                }
            }
        }

        if successful > 0 {
            info!(
                "Sent {}/{} messages to topic '{}'",
                successful, successful, topic
            );
        }

        Ok(successful)
    }

    pub async fn flush(&self) -> Result<()> {
        let _ = self.producer.flush(self.timeout);
        Ok(())
    }
}
