use std::collections::{HashMap, HashSet};
use std::net::IpAddr;

use engine::{GatewayConfig, GatewayPermission, VenueId};
use lightfin_protocol::{Frame, Request};

pub(crate) struct GatewayAccess {
    streams: HashMap<VenueId, GatewayConfig>,
    balance_readers: HashSet<IpAddr>,
}

impl GatewayAccess {
    pub(crate) fn new(gateways: &[GatewayConfig]) -> Self {
        let mut streams = HashMap::with_capacity(gateways.len());
        let mut balance_readers = HashSet::new();
        for mut gateway in gateways.iter().cloned() {
            for ip in &mut gateway.source_ips {
                *ip = ip.to_canonical();
            }
            if gateway
                .permissions
                .contains(&GatewayPermission::BalanceRead)
            {
                balance_readers.extend(gateway.source_ips.iter().copied());
            }
            streams.insert(gateway.venue_id, gateway);
        }
        Self {
            streams,
            balance_readers,
        }
    }

    pub(crate) fn allows(&self, frame: &Frame<Request>, source: IpAddr) -> bool {
        let source = source.to_canonical();
        let permission = match frame.message {
            Request::Place(_) | Request::Cancel(_) => GatewayPermission::Trading,
            Request::Deposit(_) | Request::Withdraw(_) => GatewayPermission::Funding,
            Request::ListMarket(_) | Request::SetMarketStatus { .. } => {
                GatewayPermission::MarketAdministration
            }
            Request::Balance(_) => return self.balance_readers.contains(&source),
            Request::Health => return true,
        };
        self.streams
            .get(&VenueId(frame.venue_id))
            .is_some_and(|gateway| {
                gateway.source_ips.contains(&source) && gateway.permissions.contains(&permission)
            })
    }
}
