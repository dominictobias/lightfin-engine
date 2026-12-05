//! Venue topology: which markets exist and the exact parameters that define
//! them.
//!
//! A single instance owns every market and every account. The file contains a
//! venue id and its market definitions.

use std::fmt;
use std::net::{IpAddr, Ipv4Addr};
use std::path::Path;

use crate::accounting::{AssetId, MarketId, SCALE, VenueId};
use serde::de::{self, Visitor};
use serde::{Deserialize, Deserializer, Serialize};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum ConfigError {
    #[error("failed to read config: {0}")]
    Io(#[from] std::io::Error),
    #[error("failed to parse config: {0}")]
    Parse(#[from] toml::de::Error),
    #[error("invalid venue: {0}")]
    InvalidVenue(String),
    #[error("duplicate market {0}")]
    DuplicateMarket(String),
    #[error("invalid market: {0}")]
    InvalidMarket(String),
    #[error("invalid gateway: {0}")]
    InvalidGateway(String),
}

/// Top-level shape of the venue TOML.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct VenueConfig {
    /// Stable venue identity. This follows durable state across deployments
    /// and prevents a WAL directory from being reused by another venue whose
    /// numeric market and asset identifiers happen to overlap.
    pub venue_id: String,
    #[serde(rename = "market", default)]
    pub markets: Vec<Market>,
    /// Command-plane grants. These can change without changing WAL identity.
    #[serde(rename = "gateway", default)]
    pub gateways: Vec<GatewayConfig>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GatewayConfig {
    /// Stable numeric identity of the gateway's command sequence stream.
    pub venue_id: VenueId,
    /// Source addresses on the trusted command network.
    pub source_ips: Vec<IpAddr>,
    pub permissions: Vec<GatewayPermission>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GatewayPermission {
    Trading,
    Funding,
    BalanceRead,
    MarketAdministration,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[repr(u8)]
pub enum ClearingMode {
    #[default]
    Spot = 1,
    VenueCleared = 2,
}

/// A tradable instrument and its matching parameters.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Market {
    pub id: MarketId,
    pub symbol: String,
    #[serde(default)]
    pub clearing: ClearingMode,
    #[serde(default)]
    pub base_asset_id: AssetId,
    #[serde(default)]
    pub base_asset: String,
    #[serde(default)]
    pub quote_asset_id: AssetId,
    #[serde(default)]
    pub quote_asset: String,
    #[serde(deserialize_with = "deserialize_scaled")]
    pub tick_size: u64,
    #[serde(deserialize_with = "deserialize_scaled")]
    pub lot_size: u64,
    #[serde(deserialize_with = "deserialize_scaled")]
    pub min_order_size: u64,
    /// Engine-enforced pre-trade risk limit: maximum quantity a single order
    /// may submit or rest at. Zero means unbounded.
    #[serde(default, deserialize_with = "deserialize_scaled")]
    pub max_order_quantity: u64,
    /// Engine-enforced price collar floor. Zero means unbounded.
    #[serde(default, deserialize_with = "deserialize_scaled")]
    pub min_price: u64,
    /// Engine-enforced price collar ceiling. Zero means unbounded.
    #[serde(default, deserialize_with = "deserialize_scaled")]
    pub max_price: u64,
    /// Fixed resting-order slab capacity allocated when the book opens.
    pub max_orders: u32,
    /// Fixed distinct-price slab capacity allocated when the book opens.
    pub max_price_levels: u32,
}

impl VenueConfig {
    pub fn load(path: &Path) -> Result<Self, ConfigError> {
        let text = std::fs::read_to_string(path)?;
        let config: Self = toml::from_str(&text)?;
        config.validate()?;
        Ok(config)
    }

    pub fn parse(text: &str) -> Result<Self, ConfigError> {
        let config: Self = toml::from_str(text)?;
        config.validate()?;
        Ok(config)
    }

    pub fn market(&self, id: MarketId) -> Option<&Market> {
        self.markets.iter().find(|market| market.id == id)
    }

    /// Checks every structural invariant the engine relies on.
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.venue_id.trim().is_empty() {
            return Err(ConfigError::InvalidVenue(
                "venue_id must be non-empty".to_string(),
            ));
        }
        if self.markets.is_empty() {
            return Err(ConfigError::InvalidVenue(
                "at least one market must be defined".to_string(),
            ));
        }

        let mut seen_gateways = Vec::new();
        for gateway in &self.gateways {
            let id = gateway.venue_id;
            if id.0 == 0 || seen_gateways.contains(&id) {
                return Err(ConfigError::InvalidGateway(format!(
                    "gateway venue_id {id} must be non-zero and unique"
                )));
            }
            seen_gateways.push(id);
            if gateway.source_ips.is_empty() || gateway.permissions.is_empty() {
                return Err(ConfigError::InvalidGateway(format!(
                    "gateway {id} requires source_ips and permissions"
                )));
            }
            for source in &gateway.source_ips {
                let ip = source.to_canonical();
                if ip.is_unspecified() || ip.is_multicast() || ip == IpAddr::V4(Ipv4Addr::BROADCAST)
                {
                    return Err(ConfigError::InvalidGateway(format!(
                        "gateway {id} requires a unicast source IP, got {source}"
                    )));
                }
            }
        }

        let mut seen_symbols = Vec::new();
        let mut seen_ids = Vec::new();
        for market in &self.markets {
            if seen_symbols.contains(&market.symbol.as_str()) {
                return Err(ConfigError::DuplicateMarket(market.symbol.clone()));
            }
            seen_symbols.push(market.symbol.as_str());
            if seen_ids.contains(&market.id) {
                return Err(ConfigError::InvalidMarket(format!(
                    "duplicate market id {}",
                    market.id
                )));
            }
            seen_ids.push(market.id);

            market.validate()?;
        }
        Ok(())
    }
}

impl Market {
    pub(crate) fn validate(&self) -> Result<(), ConfigError> {
        if self.clearing == ClearingMode::Spot
            && (self.base_asset.trim().is_empty() || self.quote_asset.trim().is_empty())
        {
            return Err(ConfigError::InvalidMarket(format!(
                "{} requires base and quote asset names",
                self.symbol
            )));
        }
        if self.clearing == ClearingMode::Spot && self.base_asset_id == self.quote_asset_id {
            return Err(ConfigError::InvalidMarket(format!(
                "{} has the same base and quote asset id ({})",
                self.symbol, self.base_asset_id
            )));
        }
        if self.clearing == ClearingMode::VenueCleared
            && (self.base_asset_id != AssetId(0)
                || self.quote_asset_id != AssetId(0)
                || !self.base_asset.is_empty()
                || !self.quote_asset.is_empty())
        {
            return Err(ConfigError::InvalidMarket(format!(
                "{} has spot settlement assets in a venue-cleared market",
                self.symbol
            )));
        }
        if self.tick_size == 0 || self.lot_size == 0 || self.min_order_size == 0 {
            return Err(ConfigError::InvalidMarket(format!(
                "{} has a zero tick, lot, or minimum",
                self.symbol
            )));
        }
        // Every fill is a lot multiple executed at a tick multiple, so this
        // makes every quote amount (price * quantity / SCALE) exact and
        // non-zero. Without it, settlement truncation strands dust in
        // maker reservations and a sub-unit maker remainder can wedge its
        // price level (every crossing taker computes a zero-value fill).
        let quote_unit = u128::from(self.tick_size) * u128::from(self.lot_size);
        if self.clearing == ClearingMode::Spot && quote_unit % u128::from(SCALE) != 0 {
            return Err(ConfigError::InvalidMarket(format!(
                "{}: tick_size * lot_size ({quote_unit}) must be a multiple of the fixed-point \
                 scale {}, so every fill settles to an exact, non-zero quote amount",
                self.symbol, SCALE
            )));
        }
        if !self.min_order_size.is_multiple_of(self.lot_size) {
            return Err(ConfigError::InvalidMarket(format!(
                "{}: min_order_size ({}) must be a lot_size multiple",
                self.symbol, self.min_order_size
            )));
        }
        if self.max_orders == 0
            || self.max_orders == u32::MAX
            || self.max_price_levels == 0
            || self.max_price_levels == u32::MAX
            || self.max_price_levels > self.max_orders
        {
            return Err(ConfigError::InvalidMarket(format!(
                "{} has invalid matching capacities: max_orders={}, max_price_levels={}",
                self.symbol, self.max_orders, self.max_price_levels
            )));
        }
        if self.max_order_quantity != 0
            && (self.max_order_quantity < self.min_order_size
                || !self.max_order_quantity.is_multiple_of(self.lot_size))
        {
            return Err(ConfigError::InvalidMarket(format!(
                "{}: max_order_quantity ({}) must be a lot_size multiple no smaller than \
                 min_order_size ({})",
                self.symbol, self.max_order_quantity, self.min_order_size
            )));
        }
        if self.min_price != 0 && !self.min_price.is_multiple_of(self.tick_size) {
            return Err(ConfigError::InvalidMarket(format!(
                "{}: min_price ({}) must be a tick_size multiple",
                self.symbol, self.min_price
            )));
        }
        if self.max_price != 0 && !self.max_price.is_multiple_of(self.tick_size) {
            return Err(ConfigError::InvalidMarket(format!(
                "{}: max_price ({}) must be a tick_size multiple",
                self.symbol, self.max_price
            )));
        }
        if self.min_price != 0 && self.max_price != 0 && self.min_price > self.max_price {
            return Err(ConfigError::InvalidMarket(format!(
                "{}: min_price ({}) exceeds max_price ({})",
                self.symbol, self.min_price, self.max_price
            )));
        }
        Ok(())
    }
}

pub fn parse_scaled(value: &str) -> Result<u64, String> {
    let (whole, fraction) = value.split_once('.').unwrap_or((value, ""));
    if whole.is_empty() || !whole.bytes().all(|b| b.is_ascii_digit()) {
        return Err(format!("invalid unsigned decimal {value:?}"));
    }
    if fraction.len() > 8 || !fraction.bytes().all(|b| b.is_ascii_digit()) {
        return Err(format!("decimal {value:?} exceeds the 1e8 scale"));
    }
    let whole: u64 = whole
        .parse()
        .map_err(|_| format!("decimal {value:?} overflows u64"))?;
    let fraction_len = fraction.len();
    let fraction: u64 = if fraction.is_empty() {
        0
    } else {
        fraction
            .parse()
            .map_err(|_| format!("invalid decimal {value:?}"))?
    };
    let factor = 10_u64.pow(8 - fraction_len as u32);
    whole
        .checked_mul(SCALE)
        .and_then(|v| v.checked_add(fraction * factor))
        .ok_or_else(|| format!("scaled decimal {value:?} overflows u64"))
}

fn deserialize_scaled<'de, D>(deserializer: D) -> Result<u64, D::Error>
where
    D: Deserializer<'de>,
{
    struct ScaledVisitor;
    impl Visitor<'_> for ScaledVisitor {
        type Value = u64;

        fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str("an unsigned decimal string with at most 8 fractional digits")
        }

        fn visit_str<E: de::Error>(self, value: &str) -> Result<u64, E> {
            parse_scaled(value).map_err(E::custom)
        }

        fn visit_u64<E: de::Error>(self, value: u64) -> Result<u64, E> {
            Ok(value)
        }
    }
    if deserializer.is_human_readable() {
        deserializer.deserialize_any(ScaledVisitor)
    } else {
        u64::deserialize(deserializer)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MINIMAL: &str = r#"
venue_id = "demo"

[[market]]
id = 1
symbol = "BTC-USD"
base_asset_id = 1
base_asset = "BTC"
quote_asset_id = 2
quote_asset = "USD"
tick_size = "0.01"
lot_size = "0.0001"
min_order_size = "0.0001"
max_orders = 1024
max_price_levels = 256
"#;

    #[test]
    fn a_minimal_venue_parses_and_scales_decimals() {
        let config = VenueConfig::parse(MINIMAL).unwrap();
        assert_eq!(config.venue_id, "demo");
        let market = config.market(MarketId(1)).unwrap();
        assert_eq!(market.tick_size, 1_000_000);
        assert_eq!(market.lot_size, 10_000);
        assert_eq!(market.symbol, "BTC-USD");
    }

    #[test]
    fn an_empty_venue_id_is_rejected() {
        let text = MINIMAL.replace("venue_id = \"demo\"", "venue_id = \"\"");
        assert!(matches!(
            VenueConfig::parse(&text),
            Err(ConfigError::InvalidVenue(_))
        ));
    }

    #[test]
    fn a_venue_with_no_markets_is_rejected() {
        assert!(matches!(
            VenueConfig::parse("venue_id = \"demo\""),
            Err(ConfigError::InvalidVenue(_))
        ));
    }

    #[test]
    fn invalid_gateway_grants_are_rejected_at_startup() {
        const GATEWAY: &str = r#"
[[gateway]]
venue_id = 7
source_ips = ["127.0.0.1"]
permissions = ["trading"]
"#;
        assert!(VenueConfig::parse(&format!("{MINIMAL}{GATEWAY}")).is_ok());
        for grant in [
            GATEWAY.replace("venue_id = 7", "venue_id = 0"),
            GATEWAY.replace("[\"127.0.0.1\"]", "[]"),
            GATEWAY.replace("127.0.0.1", "::ffff:0.0.0.0"),
            GATEWAY.replace("[\"trading\"]", "[]"),
            format!("{GATEWAY}{GATEWAY}"),
        ] {
            assert!(matches!(
                VenueConfig::parse(&format!("{MINIMAL}{grant}")),
                Err(ConfigError::InvalidGateway(_))
            ));
        }
    }

    #[test]
    fn duplicate_market_ids_are_rejected() {
        let text = format!("{MINIMAL}{}", MINIMAL.replace("venue_id = \"demo\"\n", ""));
        assert!(VenueConfig::parse(&text).is_err());
    }

    #[test]
    fn a_tick_lot_product_below_the_scale_is_rejected() {
        // Scaled, tick 0.001 is 1e5 and lot 0.000001 is 1e2, so their product
        // is 1e7 - not a whole multiple of the 1e8 scale. A fill at one tick
        // for one lot would therefore truncate to zero quote.
        let text = MINIMAL
            .replace("tick_size = \"0.01\"", "tick_size = \"0.001\"")
            .replace("lot_size = \"0.0001\"", "lot_size = \"0.000001\"")
            .replace(
                "min_order_size = \"0.0001\"",
                "min_order_size = \"0.000001\"",
            );
        assert!(matches!(
            VenueConfig::parse(&text),
            Err(ConfigError::InvalidMarket(_))
        ));
    }

    #[test]
    fn more_price_levels_than_orders_is_rejected() {
        let text = MINIMAL.replace("max_price_levels = 256", "max_price_levels = 2048");
        assert!(matches!(
            VenueConfig::parse(&text),
            Err(ConfigError::InvalidMarket(_))
        ));
    }

    #[test]
    fn venue_cleared_market_accepts_contract_quantities_without_spot_assets() {
        let config = VenueConfig::parse(
            r#"
venue_id = "venue-cleared"
[[market]]
id = 1
symbol = "BTC-PERP"
clearing = "venue_cleared"
tick_size = "0.01"
lot_size = "0.000001"
min_order_size = "0.000001"
max_orders = 64
max_price_levels = 16
"#,
        )
        .unwrap();
        let market = config.market(MarketId(1)).unwrap();
        assert_eq!(market.clearing, ClearingMode::VenueCleared);
        assert_eq!((market.tick_size, market.lot_size), (1_000_000, 100));
    }

    #[test]
    fn a_market_cannot_trade_an_asset_against_itself() {
        let text = MINIMAL.replace("quote_asset_id = 2", "quote_asset_id = 1");
        assert!(matches!(
            VenueConfig::parse(&text),
            Err(ConfigError::InvalidMarket(_))
        ));
    }

    #[test]
    fn a_price_collar_must_sit_on_tick_boundaries_and_be_ordered() {
        let unaligned = MINIMAL.replace(
            "max_orders = 1024",
            "min_price = \"0.005\"\nmax_orders = 1024",
        );
        assert!(VenueConfig::parse(&unaligned).is_err());

        let inverted = MINIMAL.replace(
            "max_orders = 1024",
            "min_price = \"10.00\"\nmax_price = \"5.00\"\nmax_orders = 1024",
        );
        assert!(VenueConfig::parse(&inverted).is_err());
    }
}

#[cfg(test)]
mod example_tests {
    use super::*;

    /// The checked-in example must always be valid: it is the first thing a
    /// new operator copies.
    #[test]
    fn the_example_venue_file_is_valid() {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../config/venue.example.toml");
        let config = VenueConfig::load(&path).expect("example config is valid");
        assert_eq!(config.markets.len(), 3);
        assert!(config.market(MarketId(1)).is_some());
    }
}
