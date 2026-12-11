use std::io;
use std::net::{IpAddr, Ipv4Addr, SocketAddr, UdpSocket};
use std::time::Duration;

use socket2::{Domain, Protocol, Socket, Type};

use crate::Error;
use crate::wire::{
    CodecError, EventFrame, MAX_PACKED_DATAGRAM_LEN, PrivateEventFrame, decode_event,
    decode_private_event, frame_len,
};

/// Receiver for public book changes and trades.
pub type MarketFeed = Feed<EventFrame>;
/// Receiver for private account effects. Apply every event in a WAL record
/// together with its replay cursor.
pub type PrivateFeed = Feed<PrivateEventFrame>;

/// Live packet continuity. Recover using the last applied durable WAL
/// coordinate before applying events after a discontinuity.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Discontinuity {
    Gap { expected: u64, received: u64 },
    EpochChanged { previous: u64, current: u64 },
}

#[derive(Debug, Clone, Copy)]
pub enum MulticastInterface {
    /// Local IPv4 interface address, or `Ipv4Addr::UNSPECIFIED` for the default.
    V4(Ipv4Addr),
    /// IPv6 interface index, or zero for the default.
    V6(u32),
}

/// Blocking receiver for one live UDP feed. Each read yields an owned event
/// and its continuity status. The receiver keeps one datagram in memory.
pub struct Feed<F> {
    socket: UdpSocket,
    decode: fn(&[u8]) -> Result<F, CodecError>,
    coordinates: fn(&F) -> (u64, u64),
    last: Option<(u64, u64)>,
    packet: [u8; MAX_PACKED_DATAGRAM_LEN + 1],
    start: usize,
    end: usize,
}

impl MarketFeed {
    /// Listens for unicast public market data at the given local address.
    pub fn bind(addr: SocketAddr) -> io::Result<Self> {
        Ok(Self::from_socket(UdpSocket::bind(addr)?))
    }

    /// Joins the public multicast group on the given interface.
    pub fn subscribe(group: SocketAddr, interface: MulticastInterface) -> io::Result<Self> {
        Ok(Self::from_socket(multicast_socket(group, interface)?))
    }

    /// Wraps an existing socket, for example one with a tuned receive buffer.
    pub fn from_socket(socket: UdpSocket) -> Self {
        Self::new(socket, decode_event, |f| {
            (f.stream_epoch, f.packet_sequence)
        })
    }
}

impl PrivateFeed {
    /// Listens for unicast private events at the given local address.
    pub fn bind(addr: SocketAddr) -> io::Result<Self> {
        Ok(Self::from_socket(UdpSocket::bind(addr)?))
    }

    /// Joins the private multicast group on the given interface.
    pub fn subscribe(group: SocketAddr, interface: MulticastInterface) -> io::Result<Self> {
        Ok(Self::from_socket(multicast_socket(group, interface)?))
    }

    /// Wraps an existing socket, for example one with a tuned receive buffer.
    pub fn from_socket(socket: UdpSocket) -> Self {
        Self::new(socket, decode_private_event, |f| {
            (f.stream_epoch, f.packet_sequence)
        })
    }
}

impl<F> Feed<F> {
    fn new(
        socket: UdpSocket,
        decode: fn(&[u8]) -> Result<F, CodecError>,
        coordinates: fn(&F) -> (u64, u64),
    ) -> Self {
        Self {
            socket,
            decode,
            coordinates,
            last: None,
            packet: [0; MAX_PACKED_DATAGRAM_LEN + 1],
            start: 0,
            end: 0,
        }
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.socket.local_addr()
    }

    /// Sets the timeout for socket reads. Buffered events remain readable.
    pub fn set_read_timeout(&self, timeout: Option<Duration>) -> io::Result<()> {
        self.socket.set_read_timeout(timeout)
    }

    /// Reads the next event, skipping duplicates and late packets within the
    /// current epoch. The first event establishes the continuity baseline.
    /// A malformed datagram or frame returns a codec error.
    pub fn read(&mut self) -> Result<(F, Option<Discontinuity>), Error> {
        loop {
            if self.start == self.end {
                let n = self.socket.recv(&mut self.packet)?;
                if n == 0 || n > MAX_PACKED_DATAGRAM_LEN {
                    return Err(CodecError::InvalidLength.into());
                }
                self.start = 0;
                self.end = n;
            }

            let bytes = &self.packet[self.start..self.end];
            let len = match frame_len(bytes) {
                Ok(len) => len,
                Err(error) => {
                    self.start = self.end;
                    return Err(error.into());
                }
            };
            self.start += len;
            let event = (self.decode)(&bytes[..len])?;
            let (epoch, sequence) = (self.coordinates)(&event);
            if epoch == 0 || sequence == 0 {
                return Err(CodecError::InvalidField.into());
            }
            let discontinuity = match self.last {
                Some((previous, _)) if previous != epoch => Some(Discontinuity::EpochChanged {
                    previous,
                    current: epoch,
                }),
                Some((_, previous)) if sequence <= previous => continue,
                Some((_, previous)) if sequence != previous + 1 => Some(Discontinuity::Gap {
                    expected: previous + 1,
                    received: sequence,
                }),
                _ => None,
            };
            self.last = Some((epoch, sequence));
            return Ok((event, discontinuity));
        }
    }
}

fn multicast_socket(group: SocketAddr, interface: MulticastInterface) -> io::Result<UdpSocket> {
    if !group.ip().is_multicast() || group.port() == 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "expected a multicast group and port",
        ));
    }
    let socket = Socket::new(Domain::for_address(group), Type::DGRAM, Some(Protocol::UDP))?;
    socket.set_reuse_address(true)?;
    let wildcard = match group.ip() {
        IpAddr::V4(_) => IpAddr::V4(Ipv4Addr::UNSPECIFIED),
        IpAddr::V6(_) => IpAddr::V6(std::net::Ipv6Addr::UNSPECIFIED),
    };
    socket.bind(&SocketAddr::new(wildcard, group.port()).into())?;
    match (group.ip(), interface) {
        (IpAddr::V4(group), MulticastInterface::V4(interface)) => {
            socket.join_multicast_v4(&group, &interface)?;
        }
        (IpAddr::V6(group), MulticastInterface::V6(interface)) => {
            socket.join_multicast_v6(&group, interface)?;
        }
        _ => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "interface and group address families differ",
            ));
        }
    }
    Ok(socket.into())
}
