use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BinanceTrade {
    #[serde(rename = "e")]
    pub event_type: String,
    #[serde(rename = "E")]
    pub event_time: i64,
    #[serde(rename = "s")]
    pub symbol: String,
    #[serde(rename = "t")]
    pub trade_id: i64,
    #[serde(rename = "p")]
    pub price: String,
    #[serde(rename = "q")]
    pub quantity: String,
    #[serde(rename = "b")]
    pub buyer_order_id: Option<i64>,
    #[serde(rename = "a")]
    pub seller_order_id: Option<i64>,
    #[serde(rename = "T")]
    pub trade_time: i64,
    #[serde(rename = "m")]
    pub is_buyer_maker: bool,
    #[serde(rename = "M")]
    pub ignore: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RawBinanceTrade {
    pub event_id: String,
    pub timestamp: DateTime<Utc>,
    pub venue: String,
    pub symbol: String,
    pub trade_id: String,
    pub price: String,
    pub volume: String,
    pub side: String,
    pub buyer_order_id: Option<i64>,
    pub seller_order_id: Option<i64>,
    pub is_buyer_maker: bool,
    pub ingestion_timestamp: DateTime<Utc>,
}

impl From<BinanceTrade> for RawBinanceTrade {
    fn from(trade: BinanceTrade) -> Self {
        let event_id = format!("binance_{}_{}", trade.trade_id, trade.trade_time);
        let timestamp = DateTime::from_timestamp_millis(trade.trade_time).unwrap_or_else(Utc::now);

        let side = if trade.is_buyer_maker { "sell" } else { "buy" };

        Self {
            event_id,
            timestamp,
            venue: "binance".to_string(),
            symbol: trade.symbol,
            trade_id: trade.trade_id.to_string(),
            price: trade.price,
            volume: trade.quantity,
            side: side.to_string(),
            buyer_order_id: trade.buyer_order_id,
            seller_order_id: trade.seller_order_id,
            is_buyer_maker: trade.is_buyer_maker,
            ingestion_timestamp: Utc::now(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BinanceSubscription {
    pub method: String,
    pub params: Vec<String>,
    pub id: u64,
}

impl BinanceSubscription {
    pub fn new_trade_stream(symbol: &str) -> Self {
        Self {
            method: "SUBSCRIBE".to_string(),
            params: vec![format!("{}@trade", symbol.to_lowercase())],
            id: 1,
        }
    }
}
