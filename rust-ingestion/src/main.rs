mod binance;
mod config;
mod kafka;
mod uniswap;

use anyhow::Result;
use binance::BinanceWebSocketHandler;
use config::Config;
use kafka::KafkaProducerWrapper;
use std::sync::Arc;
use tokio::signal;
use tokio::task::JoinHandle;
use tracing::{error, info};
use tracing_subscriber::EnvFilter;
use uniswap::UniswapEventListener;

#[tokio::main]
async fn main() -> Result<()> {
    let config = Config::from_env()?;

    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env())
        //.json()
        .init();

    info!("Starting Market Data Ingestion Service");

    let producer = Arc::new(KafkaProducerWrapper::new(&config.kafka)?);
    info!("Kafka producer initialized");

    // Create handles for concurrent tasks
    let mut handles: Vec<JoinHandle<Result<()>>> = Vec::new();

    // Start Binance WebSocket handler
    let binance_handler = BinanceWebSocketHandler::new(
        config.binance.clone(),
        producer.clone(),
        config.pipeline.max_reconnect_attempts,
        config.pipeline.reconnect_delay_ms,
    );

    let binance_handle = tokio::spawn(async move {
        info!("Starting Binance WebSocket handler");
        if let Err(e) = binance_handler.run().await {
            error!("Binance handler error: {}", e);
            return Err(e);
        }
        Ok(())
    });
    handles.push(binance_handle);

    // Start Uniswap event listener
    let uniswap_listener = UniswapEventListener::new(
        config.uniswap.clone(),
        producer.clone(),
        config.pipeline.max_reconnect_attempts,
        config.pipeline.reconnect_delay_ms,
    );

    let uniswap_handle = tokio::spawn(async move {
        info!("Starting Uniswap event listener");
        if let Err(e) = uniswap_listener.run().await {
            error!("Uniswap listener error: {}", e);
            return Err(e);
        }
        Ok(())
    });
    handles.push(uniswap_handle);

    // Health check task
    let health_producer = producer.clone();
    let health_handle = tokio::spawn(async move {
        let mut interval = tokio::time::interval(std::time::Duration::from_secs(60));
        loop {
            interval.tick().await;
            info!("Health check: Service is running");
            // Could send health metrics to Kafka or monitoring system here
            if let Err(e) = health_producer.flush().await {
                error!("Failed to flush producer: {}", e);
            }
        }
    });
    handles.push(health_handle);

    tokio::select! {
        _ = signal::ctrl_c() => {
            info!("Received shutdown signal");
        }
        result = wait_for_tasks(&mut handles) => {
            match result {
                Ok(_) => info!("All tasks completed"),
                Err(e) => error!("Task error: {}", e),
            }
        }
    }

    info!("Shutting down gracefully...");

    for handle in handles {
        handle.abort();
    }

    producer.flush().await?;

    info!("Shutdown complete");
    Ok(())
}

async fn wait_for_tasks(handles: &mut Vec<JoinHandle<Result<()>>>) -> Result<()> {
    while !handles.is_empty() {
        let (result, index, remaining) = futures::future::select_all(handles.drain(..)).await;

        *handles = remaining;

        match result {
            Ok(Ok(())) => info!("Task {} completed successfully", index),
            Ok(Err(e)) => {
                error!("Task {} failed: {}", index, e);
                return Err(e);
            }
            Err(e) => {
                error!("Task {} panicked: {}", index, e);
                return Err(anyhow::anyhow!("Task panicked: {}", e));
            }
        }
    }

    Ok(())
}
