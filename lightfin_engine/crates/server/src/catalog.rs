use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::mpsc::{SyncSender, sync_channel};

use engine::{Engine, Market, MarketStatus};
use serde_json::json;

use super::{Every, now_millis};

struct Sample {
    wal_sequence: u64,
    reported_at_ms: u64,
    markets: Vec<(Market, MarketStatus)>,
}

pub(super) struct Publisher {
    interval: Every,
    tx: Option<SyncSender<Sample>>,
}

impl Publisher {
    pub(super) fn new(path: Option<PathBuf>) -> std::io::Result<Self> {
        let Some(path) = path else {
            return Ok(Self {
                interval: Every::secs(0),
                tx: None,
            });
        };
        let (tx, rx) = sync_channel(1);
        std::thread::Builder::new()
            .name("market-catalog".into())
            .spawn(move || {
                while let Ok(sample) = rx.recv() {
                    if let Err(error) = write(&path, sample) {
                        tracing::warn!(path = %path.display(), %error, "writing market catalog");
                    }
                }
            })?;
        Ok(Self {
            interval: Every::secs(2),
            tx: Some(tx),
        })
    }

    pub(super) fn poll(&mut self, engine: &Engine) {
        if self.interval.due()
            && let Some(tx) = &self.tx
            && let Ok((wal_sequence, markets)) = engine.market_catalog()
        {
            let _ = tx.try_send(Sample {
                wal_sequence,
                reported_at_ms: now_millis(),
                markets,
            });
        }
    }
}

fn write(path: &Path, sample: Sample) -> anyhow::Result<()> {
    let parent = path
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let markets: Vec<_> = sample
        .markets
        .into_iter()
        .map(|(market, status)| {
            json!({
                "market_id": market.id,
                "symbol": market.symbol,
                "clearing": market.clearing,
                "base_asset_id": market.base_asset_id,
                "base_asset": market.base_asset,
                "quote_asset_id": market.quote_asset_id,
                "quote_asset": market.quote_asset,
                "tick_size": market.tick_size.to_string(),
                "lot_size": market.lot_size.to_string(),
                "min_order_size": market.min_order_size.to_string(),
                "max_order_quantity": market.max_order_quantity.to_string(),
                "min_price": market.min_price.to_string(),
                "max_price": market.max_price.to_string(),
                "max_orders": market.max_orders,
                "max_price_levels": market.max_price_levels,
                "status": match status {
                    MarketStatus::Active => "active",
                    MarketStatus::Paused => "paused",
                    MarketStatus::Retired => "retired",
                },
            })
        })
        .collect();
    let mut file = tempfile::NamedTempFile::new_in(parent)?;
    serde_json::to_writer(
        file.as_file_mut(),
        &json!({
            "wal_sequence": sample.wal_sequence.to_string(),
            "reported_at_ms": sample.reported_at_ms,
            "markets": markets,
        }),
    )?;
    file.as_file_mut().flush()?;
    file.persist(path)?;
    Ok(())
}
