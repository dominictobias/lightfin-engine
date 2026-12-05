mod audit;

use std::collections::HashSet;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::{Json, Router, routing::get};
use lightfin_protocol as wire;
use serde::{Deserialize, Serialize};
use tokio::net::UdpSocket;

use crate::{Cache, Counter, Voter, unix_ms};
use audit::{Audit, Receipt, Submission};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Config {
    gateway_id: u32,
    audit_file: PathBuf,
    operators: HashSet<String>,
}

#[derive(Deserialize, Serialize)]
pub(super) struct Catalog {
    wal_sequence: Counter,
    pub reported_at_ms: u64,
    markets: Vec<CatalogMarket>,
}

impl Catalog {
    pub(super) fn position(&self) -> (u64, u64) {
        (self.wal_sequence.0, self.reported_at_ms)
    }
}

#[derive(Deserialize, Serialize)]
struct CatalogMarket {
    #[serde(flatten)]
    definition: Definition,
    status: MarketStatus,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
struct Definition {
    market_id: u16,
    symbol: String,
    #[serde(default)]
    clearing: ClearingMode,
    #[serde(default)]
    base_asset_id: u32,
    #[serde(default)]
    base_asset: String,
    #[serde(default)]
    quote_asset_id: u32,
    #[serde(default)]
    quote_asset: String,
    tick_size: Counter,
    lot_size: Counter,
    min_order_size: Counter,
    max_order_quantity: Counter,
    min_price: Counter,
    max_price: Counter,
    max_orders: u32,
    max_price_levels: u32,
}

impl Definition {
    fn wire(&self) -> Result<wire::MarketDefinition> {
        fn name<const N: usize>(value: &str, field: &str) -> Result<[u8; N]> {
            ensure!(
                value.len() <= N && !value.contains('\0'),
                "{field} must fit in {N} UTF-8 bytes and contain no NULs"
            );
            let mut bytes = [0; N];
            bytes[..value.len()].copy_from_slice(value.as_bytes());
            Ok(bytes)
        }
        Ok(wire::MarketDefinition {
            market_id: self.market_id,
            clearing: match self.clearing {
                ClearingMode::Spot => wire::ClearingMode::Spot,
                ClearingMode::VenueCleared => wire::ClearingMode::VenueCleared,
            },
            symbol: name(&self.symbol, "symbol")?,
            base_asset_id: self.base_asset_id,
            base_asset: name(&self.base_asset, "base asset")?,
            quote_asset_id: self.quote_asset_id,
            quote_asset: name(&self.quote_asset, "quote asset")?,
            tick_size: self.tick_size.0,
            lot_size: self.lot_size.0,
            min_order_size: self.min_order_size.0,
            max_order_quantity: self.max_order_quantity.0,
            min_price: self.min_price.0,
            max_price: self.max_price.0,
            max_orders: self.max_orders,
            max_price_levels: self.max_price_levels,
        })
    }
}

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum ClearingMode {
    #[default]
    Spot,
    VenueCleared,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum MarketStatus {
    Active,
    Paused,
    Retired,
}

impl From<MarketStatus> for wire::MarketStatus {
    fn from(status: MarketStatus) -> Self {
        match status {
            MarketStatus::Active => Self::Active,
            MarketStatus::Paused => Self::Paused,
            MarketStatus::Retired => Self::Retired,
        }
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
enum Action {
    List { definition: Definition },
    Pause { market_id: u16 },
    Resume { market_id: u16 },
    Retire { market_id: u16 },
}

impl Action {
    fn market_id(&self) -> u16 {
        match self {
            Self::List { definition } => definition.market_id,
            Self::Pause { market_id } | Self::Resume { market_id } | Self::Retire { market_id } => {
                *market_id
            }
        }
    }

    fn status(&self) -> MarketStatus {
        match self {
            Self::List { .. } | Self::Resume { .. } => MarketStatus::Active,
            Self::Pause { .. } => MarketStatus::Paused,
            Self::Retire { .. } => MarketStatus::Retired,
        }
    }

    fn request(&self) -> Result<wire::Request> {
        Ok(match self {
            Self::List { definition } => wire::Request::ListMarket(definition.wire()?),
            _ => wire::Request::SetMarketStatus {
                market_id: self.market_id(),
                status: self.status().into(),
            },
        })
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct Committed {
    wal_sequence: Counter,
    #[serde(flatten)]
    outcome: Outcome,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
enum Outcome {
    Applied { status: MarketStatus },
    Rejected { reason: String },
}

pub(super) struct Operations {
    gateway_id: u32,
    operators: HashSet<String>,
    addresses: Vec<SocketAddr>,
    audit: Mutex<Audit>,
}

impl Operations {
    pub(super) fn open(config: Config, voters: &[Voter]) -> Result<Arc<Self>> {
        ensure!(
            config.gateway_id != 0,
            "market administration gateway ID must be nonzero"
        );
        ensure!(
            !config.operators.is_empty()
                && config.operators.iter().all(|name| !name.trim().is_empty()
                    && name.trim() == name
                    && name.len() <= 256
                    && name.bytes().all(|byte| (b' '..=b'~').contains(&byte))),
            "configure at least one valid operator identity"
        );
        let audit = Audit::open(&config.audit_file, config.gateway_id)
            .with_context(|| format!("opening market audit {}", config.audit_file.display()))?;
        Ok(Arc::new(Self {
            gateway_id: config.gateway_id,
            operators: config.operators,
            addresses: voters.iter().map(|voter| voter.command_address).collect(),
            audit: Mutex::new(audit),
        }))
    }

    fn operator<'a>(&self, headers: &'a HeaderMap) -> Option<&'a str> {
        let mut identities = headers.get_all("x-lightfin-operator").iter();
        let identity = identities.next()?.to_str().ok()?;
        (identities.next().is_none() && self.operators.contains(identity)).then_some(identity)
    }

    pub(super) async fn run(self: Arc<Self>) {
        let mut preferred = 0;
        loop {
            let operations = Arc::clone(&self);
            let pending = tokio::task::spawn_blocking(move || {
                operations
                    .audit
                    .lock()
                    .expect("market audit lock")
                    .pending()
            })
            .await
            .expect("reading market audit");
            if let Some(submission) = pending {
                let result = self.send(&submission, &mut preferred).await;
                let operations = Arc::clone(&self);
                tokio::task::spawn_blocking(move || {
                    let mut audit = operations.audit.lock().expect("market audit lock");
                    match result {
                        Ok(committed) => {
                            if let Err(error) = audit.finish(committed) {
                                eprintln!("market audit write failed: {error:#}");
                            }
                        }
                        Err(problem) => audit.report_problem(problem),
                    }
                })
                .await
                .expect("updating market audit");
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }

    async fn send(
        &self,
        submission: &Submission,
        preferred: &mut usize,
    ) -> Result<Committed, String> {
        let request = wire::Frame {
            venue_id: self.gateway_id,
            sequence: submission.gateway_sequence.0,
            message: submission
                .action
                .request()
                .map_err(|error| error.to_string())?,
        };
        let mut datagram = [0; wire::MAX_COMMAND_DATAGRAM_LEN];
        let len =
            wire::encode_request(&request, &mut datagram).map_err(|error| error.to_string())?;
        let mut problem = "Waiting for a response from the engine".to_owned();
        for offset in 0..self.addresses.len() {
            let index = (*preferred + offset) % self.addresses.len();
            let response = tokio::time::timeout(
                Duration::from_millis(400),
                exchange(
                    self.addresses[index],
                    &datagram[..len],
                    request.venue_id,
                    request.sequence,
                ),
            )
            .await;
            let Ok(Ok(response)) = response else {
                continue;
            };
            match response {
                wire::Response::Committed {
                    wal_sequence,
                    outcome,
                } if wal_sequence > 0 => {
                    let action = &submission.action;
                    let outcome = match outcome {
                        wire::Outcome::MarketChanged { market_id, status }
                            if market_id == action.market_id()
                                && status == action.status().into() =>
                        {
                            Outcome::Applied {
                                status: action.status(),
                            }
                        }
                        wire::Outcome::Rejected { reason, detail }
                            if detail == action.market_id() =>
                        {
                            Outcome::Rejected {
                                reason: format!("{reason:?}"),
                            }
                        }
                        _ => {
                            return Err(
                                "Engine receipt does not match the pending market action".into()
                            );
                        }
                    };
                    *preferred = index;
                    return Ok(Committed {
                        wal_sequence: Counter(wal_sequence),
                        outcome,
                    });
                }
                wire::Response::NotApplied { expected_sequence } => {
                    problem = format!("Engine expects gateway sequence {expected_sequence}");
                }
                wire::Response::ProtocolError(code) => {
                    problem = format!("Engine returned {code:?}");
                }
                _ => {}
            }
        }
        Err(problem)
    }
}

async fn exchange(
    address: SocketAddr,
    datagram: &[u8],
    venue_id: u32,
    sequence: u64,
) -> Result<wire::Response> {
    let bind = if address.is_ipv4() {
        "0.0.0.0:0"
    } else {
        "[::]:0"
    };
    let socket = UdpSocket::bind(bind).await?;
    socket.connect(address).await?;
    socket.send(datagram).await?;
    let mut reply = [0; wire::MAX_DATAGRAM_LEN + 1];
    loop {
        let len = socket.recv(&mut reply).await?;
        if let Ok(frame) = wire::decode_response(&reply[..len])
            && frame.venue_id == venue_id
            && frame.sequence == sequence
        {
            return Ok(frame.message);
        }
    }
}

#[derive(Clone)]
struct MarketState {
    cache: Cache,
    operations: Option<Arc<Operations>>,
    catalog_configured: bool,
}

#[derive(Serialize)]
struct MarketView {
    catalog: Option<Arc<Catalog>>,
    catalog_configured: bool,
    catalog_stale: bool,
    can_manage: bool,
    recent_actions: Vec<Arc<Receipt>>,
    pending_problem: Option<String>,
}

pub(super) fn routes(
    cache: Cache,
    operations: Option<Arc<Operations>>,
    catalog_configured: bool,
) -> Router {
    Router::new()
        .route("/api/markets", get(view))
        .route("/api/markets/actions", axum::routing::post(submit))
        .with_state(MarketState {
            cache,
            operations,
            catalog_configured,
        })
        .layer(axum::extract::DefaultBodyLimit::max(4096))
}

async fn view(State(state): State<MarketState>, headers: HeaderMap) -> impl IntoResponse {
    let catalog = state
        .cache
        .current
        .read()
        .expect("sample cache")
        .as_ref()
        .and_then(|sample| sample.catalog.clone());
    let catalog_stale = catalog.as_ref().is_some_and(|catalog| {
        unix_ms().saturating_sub(catalog.reported_at_ms) >= state.cache.stale_after_ms.max(6_000)
    });
    let mut view = MarketView {
        catalog,
        catalog_configured: state.catalog_configured,
        catalog_stale,
        can_manage: false,
        recent_actions: Vec::new(),
        pending_problem: None,
    };
    if let Some(operations) = state
        .operations
        .filter(|operations| operations.operator(&headers).is_some())
    {
        let (recent, problem) = tokio::task::spawn_blocking(move || {
            operations.audit.lock().expect("market audit lock").recent()
        })
        .await
        .expect("reading market audit");
        view.can_manage = true;
        view.recent_actions = recent;
        view.pending_problem = problem;
    }
    ([(header::CACHE_CONTROL, "no-store")], Json(view))
}

async fn submit(
    State(state): State<MarketState>,
    headers: HeaderMap,
    Json(action): Json<Action>,
) -> Response {
    let Some(operations) = state.operations else {
        return error(StatusCode::FORBIDDEN, "Market administration is disabled");
    };
    let Some(operator) = operations.operator(&headers).map(str::to_owned) else {
        return error(
            StatusCode::FORBIDDEN,
            "Market administration permission required",
        );
    };
    let Some(request_id) = headers
        .get("idempotency-key")
        .and_then(|key| key.to_str().ok())
        .filter(|key| {
            !key.is_empty()
                && key.len() <= 64
                && key
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
        })
        .map(str::to_owned)
    else {
        return error(StatusCode::BAD_REQUEST, "Provide a valid Idempotency-Key");
    };
    if let Err(reason) = action.request() {
        return error(StatusCode::UNPROCESSABLE_ENTITY, &reason.to_string());
    }
    let result = tokio::task::spawn_blocking(move || {
        operations
            .audit
            .lock()
            .expect("market audit lock")
            .submit(request_id, operator, action)
    })
    .await
    .expect("recording market action");
    match result {
        Ok(receipt) => {
            let status = if receipt.committed.is_some() {
                StatusCode::OK
            } else {
                StatusCode::ACCEPTED
            };
            (status, Json(receipt)).into_response()
        }
        Err(audit::SubmitError::Conflict(reason)) => error(StatusCode::CONFLICT, reason),
        Err(audit::SubmitError::Write(reason)) => {
            eprintln!("market audit write failed: {reason:#}");
            error(
                StatusCode::SERVICE_UNAVAILABLE,
                "Market audit is unavailable",
            )
        }
    }
}

fn error(status: StatusCode, message: &str) -> Response {
    (status, Json(serde_json::json!({ "error": message }))).into_response()
}
