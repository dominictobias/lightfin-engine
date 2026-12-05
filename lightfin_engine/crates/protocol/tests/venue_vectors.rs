use lightfin_protocol::*;

#[test]
fn published_venue_vectors_round_trip() {
    let vectors = include_str!("../../../schema/vectors.txt");
    for line in vectors.lines() {
        let (name, hex) = line.split_once(' ').unwrap();
        let bytes: Vec<u8> = (0..hex.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
            .collect();
        let mut out = [0; MAX_DATAGRAM_LEN];
        let size = match name {
            "Place" | "Cancel" | "Deposit" | "Withdraw" | "HealthRequest" | "BalanceRequest"
            | "ListMarket" | "SetMarketStatus" => {
                let command = decode_request(&bytes).unwrap();
                assert_eq!((command.venue_id, command.sequence), (7, 42));
                if let Request::Deposit(funding) = command.message {
                    assert_eq!(funding.amount, (3_u128 << 64) | 9);
                }
                encode_request(&command, &mut out)
            }
            "Trade" | "OrderRested" | "OrderCancelled" | "MarketListed" | "MarketStatusChanged" => {
                encode_event(&decode_event(&bytes).unwrap(), &mut out)
            }
            "Reserved"
            | "Released"
            | "Fill"
            | "FundingEvent"
            | "VenueExecution"
            | "VenueOrderPlaced"
            | "VenueOrderCancelled"
            | "CommandRejected" => {
                encode_private_event(&decode_private_event(&bytes).unwrap(), &mut out)
            }
            _ => encode_response(&decode_response(&bytes).unwrap(), &mut out),
        }
        .unwrap();
        assert_eq!(&out[..size], bytes, "{name}");
    }
}
