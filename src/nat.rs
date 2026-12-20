use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, ToSocketAddrs, UdpSocket};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crate::packet::{encode_packet, Reliability, TYPE_KEEPALIVE};

pub const DEFAULT_STUN_SERVER: &str = "stun.l.google.com:19302";

const STUN_MAGIC_COOKIE: u32 = 0x2112_A442;
const STUN_BINDING_REQUEST: u16 = 0x0001;
const STUN_BINDING_RESPONSE: u16 = 0x0101;
const STUN_ATTR_MAPPED_ADDRESS: u16 = 0x0001;
const STUN_ATTR_XOR_MAPPED_ADDRESS: u16 = 0x0020;

fn generate_tx_id() -> [u8; 12] {
    let mut seed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0x9E37_79B9_7F4A_7C15);

    let mut next = || {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        if seed == 0 {
            seed = 0x243F_6A88_85A3_08D3;
        }
        seed
    };

    let mut tx_id = [0u8; 12];
    tx_id[0..8].copy_from_slice(&next().to_be_bytes());
    tx_id[8..12].copy_from_slice(&(next() as u32).to_be_bytes());
    tx_id
}

pub fn build_stun_binding_request(tx_id: &[u8; 12]) -> [u8; 20] {
    let mut req = [0u8; 20];
    req[0..2].copy_from_slice(&STUN_BINDING_REQUEST.to_be_bytes());
    req[2..4].copy_from_slice(&0u16.to_be_bytes());
    req[4..8].copy_from_slice(&STUN_MAGIC_COOKIE.to_be_bytes());
    req[8..20].copy_from_slice(tx_id);
    req
}

pub fn parse_stun_binding_response(data: &[u8], expected_tx_id: &[u8; 12]) -> Option<SocketAddr> {
    if data.len() < 20 {
        return None;
    }

    let msg_type = u16::from_be_bytes([data[0], data[1]]);
    let msg_len = u16::from_be_bytes([data[2], data[3]]) as usize;
    let cookie = u32::from_be_bytes([data[4], data[5], data[6], data[7]]);

    if msg_type != STUN_BINDING_RESPONSE || cookie != STUN_MAGIC_COOKIE {
        return None;
    }

    if &data[8..20] != expected_tx_id {
        return None;
    }

    let end = 20usize.saturating_add(msg_len).min(data.len());
    let cookie_bytes = STUN_MAGIC_COOKIE.to_be_bytes();
    let mut offset = 20;
    let mut fallback_mapped: Option<SocketAddr> = None;

    while offset + 4 <= end {
        let attr_type = u16::from_be_bytes([data[offset], data[offset + 1]]);
        let attr_len = u16::from_be_bytes([data[offset + 2], data[offset + 3]]) as usize;
        offset += 4;

        if offset + attr_len > end {
            break;
        }

        let val = &data[offset..offset + attr_len];

        if attr_type == STUN_ATTR_XOR_MAPPED_ADDRESS && val.len() >= 8 {
            let family = val[1];
            let xport = u16::from_be_bytes([val[2], val[3]]) ^ ((STUN_MAGIC_COOKIE >> 16) as u16);

            if family == 0x01 && val.len() >= 8 {
                let ip = Ipv4Addr::new(
                    val[4] ^ cookie_bytes[0],
                    val[5] ^ cookie_bytes[1],
                    val[6] ^ cookie_bytes[2],
                    val[7] ^ cookie_bytes[3],
                );
                return Some(SocketAddr::new(IpAddr::V4(ip), xport));
            } else if family == 0x02 && val.len() >= 20 {
                let mut mask = [0u8; 16];
                mask[0..4].copy_from_slice(&cookie_bytes);
                mask[4..16].copy_from_slice(expected_tx_id);

                let mut ip_bytes = [0u8; 16];
                for i in 0..16 {
                    ip_bytes[i] = val[4 + i] ^ mask[i];
                }
                return Some(SocketAddr::new(IpAddr::V6(Ipv6Addr::from(ip_bytes)), xport));
            }
        } else if attr_type == STUN_ATTR_MAPPED_ADDRESS && val.len() >= 8 {
            let family = val[1];
            let port = u16::from_be_bytes([val[2], val[3]]);

            if family == 0x01 && val.len() >= 8 {
                let ip = Ipv4Addr::new(val[4], val[5], val[6], val[7]);
                fallback_mapped = Some(SocketAddr::new(IpAddr::V4(ip), port));
            } else if family == 0x02 && val.len() >= 20 {
                let mut ip_bytes = [0u8; 16];
                ip_bytes.copy_from_slice(&val[4..20]);
                fallback_mapped = Some(SocketAddr::new(IpAddr::V6(Ipv6Addr::from(ip_bytes)), port));
            }
        }

        let padded = (attr_len + 3) & !3;
        offset += padded;
    }

    fallback_mapped
}

pub fn stun_discover(socket: &UdpSocket, stun_server: &str, timeout: Duration) -> io::Result<SocketAddr> {
    let local_is_v6 = socket.local_addr()?.is_ipv6();
    let addrs: Vec<SocketAddr> = stun_server
        .to_socket_addrs()?
        .filter(|a| a.is_ipv6() == local_is_v6)
        .collect();

    let target = addrs
        .first()
        .copied()
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("could not resolve compatible STUN address for {}", stun_server),
            )
        })?;

    let tx_id = generate_tx_id();
    let req = build_stun_binding_request(&tx_id);

    let prev_timeout = socket.read_timeout()?;
    let mut buf = [0u8; 2048];
    let result = (|| {
        let mut last_err: Option<io::Error> = None;
        for attempt in 0..3u32 {
            socket.send_to(&req, target)?;
            let wait = timeout / 3 + Duration::from_millis(attempt as u64 * 250);
            let deadline = Instant::now() + wait;

            loop {
                let now = Instant::now();
                if now >= deadline {
                    break;
                }
                socket.set_read_timeout(Some(deadline.saturating_duration_since(now)))?;
                match socket.recv_from(&mut buf) {
                    Ok((n, _from)) => {
                        if let Some(mapped) = parse_stun_binding_response(&buf[..n], &tx_id) {
                            return Ok(mapped);
                        }
                    }
                    Err(e)
                        if e.kind() == io::ErrorKind::WouldBlock
                            || e.kind() == io::ErrorKind::TimedOut =>
                    {
                        break;
                    }
                    Err(e) if e.kind() == io::ErrorKind::ConnectionReset => continue,
                    Err(e) => {
                        last_err = Some(e);
                        break;
                    }
                }
            }
        }

        Err(last_err.unwrap_or_else(|| {
            io::Error::new(
                io::ErrorKind::TimedOut,
                format!("STUN request to {} timed out", stun_server),
            )
        }))
    })();

    let _ = socket.set_read_timeout(prev_timeout);
    result
}

pub fn send_keepalive(socket: &UdpSocket, destination: SocketAddr, connection_id: u32) -> io::Result<()> {
    let pkt = encode_packet(
        TYPE_KEEPALIVE,
        Reliability::BestEffort,
        0,
        connection_id,
        0,
        0,
        0,
        b"ka",
    );
    socket.send_to(&pkt, destination)?;
    Ok(())
}

pub fn send_hole_punch(
    socket: &UdpSocket,
    peer: SocketAddr,
    connection_id: u32,
    probes: u32,
) -> io::Result<()> {
    let count = probes.clamp(1, 10);
    for i in 0..count {
        send_keepalive(socket, peer, connection_id)?;
        if i + 1 < count {
            std::thread::sleep(Duration::from_millis(80));
        }
    }
    Ok(())
}

pub fn detect_outbound_local_ip(target: SocketAddr) -> Option<IpAddr> {
    let bind_addr = if target.is_ipv6() { "[::]:0" } else { "0.0.0.0:0" };
    let probe = UdpSocket::bind(bind_addr).ok()?;
    probe.connect(target).ok()?;
    probe.local_addr().ok().map(|a| a.ip())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stun_xor_mapped_ipv4_parses() {
        let tx_id = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12];
        let mut resp = Vec::new();
        resp.extend_from_slice(&STUN_BINDING_RESPONSE.to_be_bytes());
        resp.extend_from_slice(&12u16.to_be_bytes());
        resp.extend_from_slice(&STUN_MAGIC_COOKIE.to_be_bytes());
        resp.extend_from_slice(&tx_id);

        // XOR-MAPPED-ADDRESS attribute
        resp.extend_from_slice(&STUN_ATTR_XOR_MAPPED_ADDRESS.to_be_bytes());
        resp.extend_from_slice(&8u16.to_be_bytes());
        resp.push(0); // reserved
        resp.push(0x01); // IPv4

        let port: u16 = 54321;
        let xport = port ^ ((STUN_MAGIC_COOKIE >> 16) as u16);
        resp.extend_from_slice(&xport.to_be_bytes());

        let ip = [203u8, 0, 113, 42];
        let cookie_bytes = STUN_MAGIC_COOKIE.to_be_bytes();
        for i in 0..4 {
            resp.push(ip[i] ^ cookie_bytes[i]);
        }

        let parsed = parse_stun_binding_response(&resp, &tx_id).expect("should parse");
        assert_eq!(
            parsed,
            SocketAddr::new(IpAddr::V4(Ipv4Addr::new(203, 0, 113, 42)), 54321)
        );
    }

    #[test]
    fn stun_rejects_mismatched_tx_id() {
        let tx_id = [1u8; 12];
        let wrong_tx_id = [2u8; 12];
        let mut resp = vec![0u8; 20];
        resp[0..2].copy_from_slice(&STUN_BINDING_RESPONSE.to_be_bytes());
        resp[4..8].copy_from_slice(&STUN_MAGIC_COOKIE.to_be_bytes());
        resp[8..20].copy_from_slice(&tx_id);

        assert!(parse_stun_binding_response(&resp, &wrong_tx_id).is_none());
    }
}
