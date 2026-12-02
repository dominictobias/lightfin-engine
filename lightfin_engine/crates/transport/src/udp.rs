//! Batched UDP I/O for the hot polling loops. On Linux one `recvmmsg` /
//! `sendmmsg` call moves a whole batch of datagrams; elsewhere each datagram
//! is its own call with the same semantics.
//!
//! Per-datagram syscalls were most of the leader's matching-thread time: one
//! `recvfrom` per command and one `sendto` per acknowledgement.

use std::io;
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4, UdpSocket};

/// Most datagrams moved per syscall.
pub const BATCH: usize = 64;

/// Filler for unused [`SendBatch::send`] slots.
pub const UNSPECIFIED: SocketAddr = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, 0));

/// Reusable receive slots for up to [`BATCH`] datagrams of at most
/// `slot_len` bytes each. A datagram longer than a slot arrives truncated to
/// `slot_len`, so a slot one byte longer than the largest valid datagram
/// detects oversize input.
pub struct RecvBatch {
    slot_len: usize,
    buffers: Box<[u8]>,
    lens: [usize; BATCH],
    sources: [SocketAddr; BATCH],
    count: usize,
    #[cfg(target_os = "linux")]
    sys: Box<linux::Headers>,
}

impl RecvBatch {
    pub fn new(slot_len: usize) -> Self {
        Self {
            slot_len,
            buffers: vec![0; slot_len * BATCH].into_boxed_slice(),
            lens: [0; BATCH],
            sources: [UNSPECIFIED; BATCH],
            count: 0,
            #[cfg(target_os = "linux")]
            sys: Box::default(),
        }
    }

    /// Receives up to `max` (at most [`BATCH`]) already-queued datagrams
    /// without blocking. Returns how many arrived; zero means none were
    /// waiting.
    pub fn recv(&mut self, socket: &UdpSocket, max: usize) -> io::Result<usize> {
        let max = max.min(BATCH);
        self.count = 0;
        #[cfg(target_os = "linux")]
        {
            let received = self.sys.recv(
                socket,
                &mut self.buffers,
                self.slot_len,
                max,
                |slot, len, source| {
                    self.lens[slot] = len;
                    self.sources[slot] = source;
                },
            )?;
            self.count = received;
        }
        #[cfg(not(target_os = "linux"))]
        while self.count < max {
            let start = self.count * self.slot_len;
            let slot = &mut self.buffers[start..start + self.slot_len];
            match socket.recv_from(slot) {
                Ok((len, source)) => {
                    self.lens[self.count] = len.min(self.slot_len);
                    self.sources[self.count] = source;
                    self.count += 1;
                }
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => break,
                Err(error) if self.count == 0 => return Err(error),
                Err(_) => break,
            }
        }
        Ok(self.count)
    }

    /// The `index`th datagram of the last [`Self::recv`] and its source.
    pub fn get(&self, index: usize) -> (&[u8], SocketAddr) {
        debug_assert!(index < self.count);
        let start = index * self.slot_len;
        (
            &self.buffers[start..start + self.lens[index]],
            self.sources[index],
        )
    }
}

/// Sends batches of datagrams with as few syscalls as possible.
#[derive(Default)]
pub struct SendBatch {
    #[cfg(target_os = "linux")]
    sys: Box<linux::Headers>,
}

// SAFETY: send rewires every pointer it passes to the kernel while it holds
// an exclusive borrow. The syscall returns before that borrow ends, and
// the stale pointers in the scratch headers are never dereferenced.
#[cfg(target_os = "linux")]
unsafe impl Send for SendBatch {}

// SAFETY: accessing the scratch headers requires an exclusive borrow.
#[cfg(target_os = "linux")]
unsafe impl Sync for SendBatch {}

impl SendBatch {
    pub fn new() -> Self {
        Self::default()
    }

    /// Sends `datagrams` (at most [`BATCH`]) in order. Returns how many
    /// leading datagrams the kernel accepted - at least one - or the error
    /// that stopped the first. The caller resubmits or drops the rest.
    pub fn send(
        &mut self,
        socket: &UdpSocket,
        datagrams: &[(&[u8], SocketAddr)],
    ) -> io::Result<usize> {
        let datagrams = &datagrams[..datagrams.len().min(BATCH)];
        if datagrams.is_empty() {
            return Ok(0);
        }
        #[cfg(target_os = "linux")]
        {
            self.sys.send(socket, datagrams)
        }
        #[cfg(not(target_os = "linux"))]
        {
            for (sent, (bytes, destination)) in datagrams.iter().enumerate() {
                if let Err(error) = socket.send_to(bytes, destination) {
                    return if sent == 0 { Err(error) } else { Ok(sent) };
                }
            }
            Ok(datagrams.len())
        }
    }
}

#[cfg(target_os = "linux")]
mod linux {
    use std::io;
    use std::mem::{size_of, zeroed};
    use std::net::{Ipv6Addr, SocketAddr, SocketAddrV6, UdpSocket};
    use std::os::fd::AsRawFd;
    use std::ptr;

    use super::BATCH;

    /// `mmsghdr`s and their iovecs and address buffers. Boxed by the owner so
    /// the raw pointers a call wires between them stay valid for that call.
    pub(super) struct Headers {
        headers: [libc::mmsghdr; BATCH],
        iovecs: [libc::iovec; BATCH],
        addresses: [libc::sockaddr_storage; BATCH],
    }

    impl Default for Headers {
        fn default() -> Self {
            // SAFETY: all three are plain C structs for which all-zero bytes
            // are a valid (empty) value.
            unsafe { zeroed() }
        }
    }

    impl Headers {
        /// Points header `slot` at its iovec and address buffer.
        fn wire(&mut self, slot: usize, base: *mut u8, len: usize, address_len: libc::socklen_t) {
            self.iovecs[slot] = libc::iovec {
                iov_base: base.cast(),
                iov_len: len,
            };
            let header = &mut self.headers[slot];
            header.msg_hdr.msg_name = ptr::from_mut(&mut self.addresses[slot]).cast();
            header.msg_hdr.msg_namelen = address_len;
            header.msg_hdr.msg_iov = &mut self.iovecs[slot];
            header.msg_hdr.msg_iovlen = 1;
            header.msg_hdr.msg_control = ptr::null_mut();
            header.msg_hdr.msg_controllen = 0;
            header.msg_hdr.msg_flags = 0;
            header.msg_len = 0;
        }

        pub(super) fn recv(
            &mut self,
            socket: &UdpSocket,
            buffers: &mut [u8],
            slot_len: usize,
            max: usize,
            mut deliver: impl FnMut(usize, usize, SocketAddr),
        ) -> io::Result<usize> {
            for slot in 0..max {
                let base = buffers[slot * slot_len..].as_mut_ptr();
                self.wire(
                    slot,
                    base,
                    slot_len,
                    size_of::<libc::sockaddr_storage>() as _,
                );
            }
            // SAFETY: every header in `..max` points at a live, exclusively
            // borrowed slot of `buffers` and at this struct's own address
            // buffer; the socket is non-blocking.
            let received = unsafe {
                libc::recvmmsg(
                    socket.as_raw_fd(),
                    self.headers.as_mut_ptr(),
                    max as _,
                    libc::MSG_DONTWAIT,
                    ptr::null_mut(),
                )
            };
            if received < 0 {
                let error = io::Error::last_os_error();
                return if error.kind() == io::ErrorKind::WouldBlock {
                    Ok(0)
                } else {
                    Err(error)
                };
            }
            let mut delivered = 0;
            for slot in 0..received as usize {
                // An AF_INET/AF_INET6 UDP socket always reports one of the
                // two; anything else cannot be answered, so it is skipped.
                if let Some(source) = from_sockaddr(&self.addresses[slot]) {
                    let len = (self.headers[slot].msg_len as usize).min(slot_len);
                    if delivered != slot {
                        buffers.copy_within(
                            slot * slot_len..slot * slot_len + len,
                            delivered * slot_len,
                        );
                    }
                    deliver(delivered, len, source);
                    delivered += 1;
                }
            }
            Ok(delivered)
        }

        pub(super) fn send(
            &mut self,
            socket: &UdpSocket,
            datagrams: &[(&[u8], SocketAddr)],
        ) -> io::Result<usize> {
            for (slot, (bytes, destination)) in datagrams.iter().enumerate() {
                let address_len = to_sockaddr(*destination, &mut self.addresses[slot]);
                // `sendmmsg` only reads through the iovec.
                self.wire(slot, bytes.as_ptr().cast_mut(), bytes.len(), address_len);
            }
            // SAFETY: every header in `..datagrams.len()` points at a live
            // datagram and an initialized address of the stated length.
            let sent = unsafe {
                libc::sendmmsg(
                    socket.as_raw_fd(),
                    self.headers.as_mut_ptr(),
                    datagrams.len() as _,
                    libc::MSG_DONTWAIT,
                )
            };
            if sent < 0 {
                Err(io::Error::last_os_error())
            } else {
                Ok(sent as usize)
            }
        }
    }

    fn to_sockaddr(address: SocketAddr, storage: &mut libc::sockaddr_storage) -> libc::socklen_t {
        match address {
            SocketAddr::V4(address) => {
                // SAFETY: `sockaddr_storage` is large and aligned enough for
                // any socket address type.
                let sin = unsafe { &mut *ptr::from_mut(storage).cast::<libc::sockaddr_in>() };
                sin.sin_family = libc::AF_INET as libc::sa_family_t;
                sin.sin_port = address.port().to_be();
                sin.sin_addr = libc::in_addr {
                    s_addr: u32::from_ne_bytes(address.ip().octets()),
                };
                sin.sin_zero = [0; 8];
                size_of::<libc::sockaddr_in>() as libc::socklen_t
            }
            SocketAddr::V6(address) => {
                // SAFETY: as above.
                let sin6 = unsafe { &mut *ptr::from_mut(storage).cast::<libc::sockaddr_in6>() };
                sin6.sin6_family = libc::AF_INET6 as libc::sa_family_t;
                sin6.sin6_port = address.port().to_be();
                sin6.sin6_flowinfo = address.flowinfo();
                sin6.sin6_addr = libc::in6_addr {
                    s6_addr: address.ip().octets(),
                };
                sin6.sin6_scope_id = address.scope_id();
                size_of::<libc::sockaddr_in6>() as libc::socklen_t
            }
        }
    }

    fn from_sockaddr(storage: &libc::sockaddr_storage) -> Option<SocketAddr> {
        match libc::c_int::from(storage.ss_family) {
            libc::AF_INET => {
                // SAFETY: the kernel wrote a `sockaddr_in` for AF_INET.
                let sin = unsafe { &*ptr::from_ref(storage).cast::<libc::sockaddr_in>() };
                Some(SocketAddr::from((
                    sin.sin_addr.s_addr.to_ne_bytes(),
                    u16::from_be(sin.sin_port),
                )))
            }
            libc::AF_INET6 => {
                // SAFETY: the kernel wrote a `sockaddr_in6` for AF_INET6.
                let sin6 = unsafe { &*ptr::from_ref(storage).cast::<libc::sockaddr_in6>() };
                Some(SocketAddr::V6(SocketAddrV6::new(
                    Ipv6Addr::from(sin6.sin6_addr.s6_addr),
                    u16::from_be(sin6.sin6_port),
                    sin6.sin6_flowinfo,
                    sin6.sin6_scope_id,
                )))
            }
            _ => None,
        }
    }
}
