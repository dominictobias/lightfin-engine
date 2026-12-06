use std::collections::HashMap;
use std::net::IpAddr;

use engine::{GatewayConfig, GatewayPermission, VenueId};
use lightfin_protocol::{Frame, Request};

pub(crate) struct GatewayAccess {
    streams: HashMap<VenueId, GatewayConfig>,
}

impl GatewayAccess {
    pub(crate) fn new(gateways: &[GatewayConfig]) -> Self {
        let mut streams = HashMap::with_capacity(gateways.len());
        for mut gateway in gateways.iter().cloned() {
            for ip in &mut gateway.source_ips {
                *ip = ip.to_canonical();
            }
            streams.insert(gateway.venue_id, gateway);
        }
        Self { streams }
    }

    pub(crate) fn allows(&self, frame: &Frame<Request>, source: IpAddr) -> bool {
        let source = source.to_canonical();
        let permission = match frame.message {
            Request::Place(_) | Request::Cancel(_) | Request::Amend(_) => {
                GatewayPermission::Trading
            }
            Request::ListMarket(_) | Request::SetMarketStatus { .. } => {
                GatewayPermission::MarketAdministration
            }
            Request::Health => return true,
        };
        self.streams
            .get(&VenueId(frame.venue_id))
            .is_some_and(|gateway| {
                gateway.source_ips.contains(&source) && gateway.permissions.contains(&permission)
            })
    }
}
