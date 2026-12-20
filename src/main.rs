
#![forbid(unsafe_code)]

mod ai;
mod congestion;
mod connection;
mod emulator;
mod experiment;
mod features;
mod jatde;
mod metrics;
mod mp_report;
mod multipath;
mod nat;
mod packet;
mod report;
mod scheduler;
mod telemetry;

use std::collections::{HashSet, VecDeque};
use std::env;
use std::io::{self, BufRead, Write};
use std::net::{IpAddr, SocketAddr, ToSocketAddrs, UdpSocket};
use std::time::{Duration, Instant};

use ai::AiCongestionController;
use congestion::{CongestionController, PredictiveController, SimpleAimd};
use connection::{ConnectionManager, ConnectionState};
use emulator::{NetworkEmulator, SendOutcome};
use experiment::{ExperimentLogger, ExperimentResult};
use metrics::Metrics;
use mp_report::MultipathExperimentLogger;
use multipath::MultipathManager;
use nat::{
    detect_outbound_local_ip, send_hole_punch, send_keepalive, stun_discover, DEFAULT_STUN_SERVER,
};
use packet::{
    decode_packet, encode_packet, now_us, Packet, Reliability, TYPE_ACK, TYPE_CLOSE,
    TYPE_CLOSE_ACK, TYPE_DATA, TYPE_KEEPALIVE, TYPE_SYN, TYPE_SYN_ACK,
};
use scheduler::{PriorityScheduler, ScheduledPacket};
use telemetry::TelemetryLogger;

fn parse_percent(value: &str) -> f64 {
    let parsed = value.parse::<f64>().unwrap_or(0.0);
    if parsed.is_finite() { parsed.clamp(0.0, 100.0) } else { 0.0 }
}

fn parse_ms(value: &str) -> u64 {
    value.parse::<u64>().unwrap_or(0).min(10_000)
}

fn generate_connection_id() -> u32 {
    (now_us() & 0xFFFF_FFFF) as u32
}

fn send_ack(socket: &UdpSocket, destination: SocketAddr, packet: &Packet) -> io::Result<usize> {
    let ack_packet = encode_packet(TYPE_ACK, Reliability::BestEffort, 0, packet.connection_id, packet.stream_id, 0, packet.seq, &[]);
    socket.send_to(&ack_packet, destination)
}

fn send_control(socket: &UdpSocket, destination: SocketAddr, ptype: u8, connection_id: u32, ack: u32) -> io::Result<usize> {
    let control_packet = encode_packet(ptype, Reliability::BestEffort, 0, connection_id, 0, 0, ack, &[]);
    socket.send_to(&control_packet, destination)
}

struct RtoEstimator {
    srtt_us: Option<f64>,
    rttvar_us: f64,
    rto_ms: u64,
}

impl RtoEstimator {
    fn new() -> Self {
        Self {
            srtt_us: None,
            rttvar_us: 0.0,
            rto_ms: 1000,
        }
    }

    fn update(&mut self, rtt: Duration) {
        let sample = rtt.as_micros() as f64;
        match self.srtt_us {
            None => {
                self.srtt_us = Some(sample);
                self.rttvar_us = sample / 2.0;
            }
            Some(srtt) => {
                let diff = (srtt - sample).abs();
                self.rttvar_us = 0.75 * self.rttvar_us + 0.25 * diff;
                self.srtt_us = Some(0.875 * srtt + 0.125 * sample);
            }
        }
        let srtt = self.srtt_us.unwrap_or(sample);
        let computed_ms = ((srtt + 4.0 * self.rttvar_us) / 1000.0).ceil() as u64;
        self.rto_ms = computed_ms.clamp(200, 10_000);
    }

    fn timeout_for(&self, extra_delay_ms: u64, attempt: u32) -> Duration {
        let base_ms = self.rto_ms.saturating_add(extra_delay_ms.saturating_mul(2));
        let shift = attempt.saturating_sub(1).min(4);
        let backed_off = base_ms.saturating_mul(1u64 << shift).min(15_000);
        Duration::from_millis(backed_off)
    }

    fn current_ms(&self) -> u64 {
        self.rto_ms
    }
}

fn resolve_udp_target(target: &str) -> io::Result<(SocketAddr, UdpSocket)> {
    let mut addrs: Vec<SocketAddr> = target.to_socket_addrs()?.collect();
    if addrs.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("could not resolve address: {}", target),
        ));
    }

    // Prefer IPv4 first when a hostname resolves to both families (better compatibility
    // on networks without IPv6 routing), while preserving explicit IPv6 literals.
    addrs.sort_by_key(|a| if a.is_ipv4() { 0 } else { 1 });

    let mut last_err = None;
    for addr in addrs {
        let bind_addr = if addr.is_ipv6() { "[::]:0" } else { "0.0.0.0:0" };
        match UdpSocket::bind(bind_addr) {
            Ok(socket) => return Ok((addr, socket)),
            Err(e) => last_err = Some(e),
        }
    }

    Err(last_err.unwrap_or_else(|| {
        io::Error::new(io::ErrorKind::Other, "failed to bind UDP socket")
    }))
}

fn send_control_to_server(
    socket: &UdpSocket,
    destination: SocketAddr,
    ptype: u8,
    connection_id: u32,
    seq: u32,
) -> io::Result<()> {
    let control_packet = encode_packet(ptype, Reliability::BestEffort, 0, connection_id, 0, seq, 0, &[]);
    socket.send_to(&control_packet, destination)?;
    Ok(())
}

fn wait_for_control(
    socket: &UdpSocket,
    expected_peer: SocketAddr,
    expected_type: u8,
    expected_connection_id: u32,
    timeout: Duration,
) -> io::Result<bool> {
    let mut buffer = [0u8; 65535];
    let deadline = Instant::now() + timeout;
    loop {
        let now = Instant::now();
        if now >= deadline { return Ok(false); }
        let remaining = deadline.saturating_duration_since(now);
        socket.set_read_timeout(Some(remaining))?;
        match socket.recv_from(&mut buffer) {
            Ok((n, addr)) => {
                if addr != expected_peer { continue; }
                if let Ok(packet) = decode_packet(&buffer[..n]) {
                    if packet.ptype == expected_type && packet.connection_id == expected_connection_id { return Ok(true); }
                }
            }
            Err(e) if e.kind() == io::ErrorKind::WouldBlock || e.kind() == io::ErrorKind::TimedOut => return Ok(false),
            Err(e) if e.kind() == io::ErrorKind::ConnectionReset => continue,
            Err(e) => return Err(e),
        }
    }
}

fn enqueue_demo_batch(scheduler: &mut PriorityScheduler, seq: &mut u32, connection_id: u32, stream_id: u32) {
    println!("Enqueuing demo packets...");
    let demo_packets = vec![
        (Reliability::BestEffort, 0, "demo best effort"),
        (Reliability::Important, 2, "demo sensor"),
        (Reliability::Important, 6, "demo alert"),
        (Reliability::Guaranteed, 4, "demo file chunk"),
        (Reliability::Guaranteed, 7, "demo critical control"),
    ];
    for (reliability, priority, message) in demo_packets {
        let packet = encode_packet(TYPE_DATA, reliability, priority, connection_id, stream_id, *seq, 0, message.as_bytes());
        println!("Enqueued seq={} stream={} prio={} rel={:?} payload={:?}", *seq, stream_id, priority, reliability, message);
        scheduler.enqueue(
            ScheduledPacket::new(priority, *seq, reliability, packet, message.to_string())
                .with_stream(stream_id),
        );
        *seq = (*seq).wrapping_add(1);
    }
}

struct UnackedPacket {
    item: ScheduledPacket, packet_len: usize, attempts: u32, max_attempts: u32,
    first_send_time: Instant, last_send_time: Instant, path_id: u8, timeout: Duration, stream_id: u32,
}

fn send_scheduled_packets(
    socket: &UdpSocket, server_addr: SocketAddr, rto: &mut RtoEstimator,
    scheduler: &mut PriorityScheduler, controller: &mut dyn CongestionController,
    telemetry: &mut TelemetryLogger, metrics: &mut Metrics, emulator: &mut NetworkEmulator,
    multipath: &mut MultipathManager, connection: &mut ConnectionManager,
) -> io::Result<()> {
    let mut pending: VecDeque<ScheduledPacket> = VecDeque::new();
    while let Some(item) = scheduler.pop_next() { pending.push_back(item); }
    let mut unacked: Vec<UnackedPacket> = Vec::new();
    let mut rx_buffer = [0u8; 65535];

    while !pending.is_empty() || !unacked.is_empty() {
        loop {
            if pending.is_empty() { break; }
            let (packet_len, reliability, stream_id) = {
                let front = pending.front().unwrap();
                let stream_id = decode_packet(&front.encoded).map(|p| p.stream_id).unwrap_or(0);
                (front.encoded.len(), front.reliability, stream_id)
            };
            if reliability != Reliability::BestEffort {
                if !connection.can_send_stream(stream_id, reliability) { break; }
                if !controller.can_send(packet_len) { break; }
            }
            let item = pending.pop_front().unwrap();
            let packet_len = item.encoded.len();
            let path_id = if multipath.enabled { multipath.choose_path(item.reliability, item.priority) } else { 0 };
            let path_delay = if multipath.enabled { multipath.path_max_delay_ms(path_id) } else { emulator.max_delay_ms() };
            let timeout = rto.timeout_for(path_delay, 1);

            metrics.record_send(item.reliability, item.priority);
            connection.record_send(stream_id, item.reliability);
            let _ = telemetry.log("scheduled_send", &format!("seq={} stream={} rel={:?} prio={} len={} path={} payload={}", item.seq, stream_id, item.reliability, item.priority, packet_len, path_id, item.payload_preview));
            println!("[SEND] seq={} stream={} prio={} rel={:?} path={} payload={:?}", item.seq, stream_id, item.priority, item.reliability, path_id, item.payload_preview);

            if item.reliability == Reliability::BestEffort {
                let outcome = if multipath.enabled {
                    multipath.send_packet_to(path_id, socket, &item.encoded, server_addr)?
                } else {
                    emulator.send_packet_to(socket, &item.encoded, server_addr)?
                };
                match outcome {
                    SendOutcome::Sent => println!("Sent best-effort seq={} stream={} path={}; no ACK expected", item.seq, stream_id, path_id),
                    SendOutcome::Dropped => {
                        println!("[EMULATOR] dropped best-effort seq={} stream={} path={}", item.seq, stream_id, path_id);
                        let _ = telemetry.log("emulator_drop", &format!("seq={} stream={} rel=BestEffort path={}", item.seq, stream_id, path_id));
                    }
                }
                continue;
            }

            controller.on_packet_sent(packet_len);
            let now = Instant::now();
            let outcome = if multipath.enabled {
                multipath.send_packet_to(path_id, socket, &item.encoded, server_addr)?
            } else {
                emulator.send_packet_to(socket, &item.encoded, server_addr)?
            };
            if outcome == SendOutcome::Dropped {
                println!("[EMULATOR] dropped seq={} stream={} path={} on attempt 1", item.seq, stream_id, path_id);
                let _ = telemetry.log("emulator_drop", &format!("seq={} stream={} attempt=1 path={}", item.seq, stream_id, path_id));
            }

            let max_attempts: u32 = match item.reliability {
                Reliability::Important => 3,
                Reliability::Guaranteed => 8,
                Reliability::Adaptive => 5,
                Reliability::BestEffort => 1,
            };
            unacked.push(UnackedPacket { item, packet_len, attempts: 1, max_attempts, first_send_time: now, last_send_time: now, path_id, timeout, stream_id });
        }

        if unacked.is_empty() {
            if !pending.is_empty() { std::thread::sleep(Duration::from_millis(10)); }
            continue;
        }

        socket.set_read_timeout(Some(Duration::from_millis(50)))?;
        match socket.recv_from(&mut rx_buffer) {
            Ok((n, addr)) => {
                if addr != server_addr { continue; }
                if let Ok(packet) = decode_packet(&rx_buffer[..n]) {
                    if packet.ptype == TYPE_ACK {
                        let pos = unacked.iter().position(|u| u.item.seq == packet.ack);
                        if let Some(pos) = pos {
                            let acked = unacked.remove(pos);
                            let elapsed = acked.first_send_time.elapsed();
                            if acked.attempts == 1 { rto.update(elapsed); }
                            if multipath.enabled { multipath.on_ack(acked.path_id, elapsed); }
                            connection.record_ack(acked.stream_id, elapsed);
                            controller.on_ack(acked.packet_len, elapsed);
                            metrics.record_ack(elapsed);
                            let _ = telemetry.log("ack", &format!("seq={} stream={} path={} rtt_us={} attempts={} {}", acked.item.seq, acked.stream_id, acked.path_id, elapsed.as_micros(), acked.attempts, controller.status()));
                            println!("ACK received seq={}, stream={}, path={}, rtt={:?}, rto={}ms, attempts={}, {}", acked.item.seq, acked.stream_id, acked.path_id, elapsed, rto.current_ms(), acked.attempts, controller.status());
                        }
                    }
                }
            }
            Err(e) if e.kind() == io::ErrorKind::WouldBlock || e.kind() == io::ErrorKind::TimedOut => {}
            Err(e) if e.kind() == io::ErrorKind::ConnectionReset => {}
            Err(e) => return Err(e),
        }

        let now = Instant::now();
        let mut i = 0;
        while i < unacked.len() {
            let timed_out = now.duration_since(unacked[i].last_send_time) >= unacked[i].timeout;
            if !timed_out { i += 1; continue; }

            if unacked[i].attempts >= unacked[i].max_attempts {
                let failed = unacked.remove(i);
                if multipath.enabled { multipath.on_loss(failed.path_id); }
                connection.record_loss(failed.stream_id);
                controller.on_loss(failed.packet_len);
                metrics.record_loss();
                let _ = telemetry.log("loss", &format!("seq={} stream={} path={} attempts={} {}", failed.item.seq, failed.stream_id, failed.path_id, failed.attempts, controller.status()));
                println!("Delivery failed seq={} stream={} path={} after {} attempts, {}", failed.item.seq, failed.stream_id, failed.path_id, failed.attempts, controller.status());
                continue;
            }

            unacked[i].attempts += 1;
            let new_path_id = if multipath.enabled { multipath.choose_path(unacked[i].item.reliability, unacked[i].item.priority) } else { unacked[i].path_id };
            let path_delay = if multipath.enabled { multipath.path_max_delay_ms(new_path_id) } else { emulator.max_delay_ms() };
            unacked[i].timeout = rto.timeout_for(path_delay, unacked[i].attempts);
            unacked[i].path_id = new_path_id;

            metrics.record_retransmit();
            controller.on_retransmit();
            connection.record_retransmit(unacked[i].stream_id);
            if multipath.enabled { multipath.on_retransmit(new_path_id); }

            println!("Timeout for seq={}; stream={} retransmit attempt {}/{} path={} next_rto={}ms", unacked[i].item.seq, unacked[i].stream_id, unacked[i].attempts, unacked[i].max_attempts, new_path_id, unacked[i].timeout.as_millis());
            let _ = telemetry.log("retransmit", &format!("seq={} stream={} path={} attempt={}/{}", unacked[i].item.seq, unacked[i].stream_id, new_path_id, unacked[i].attempts, unacked[i].max_attempts));

            let outcome = if multipath.enabled {
                multipath.send_packet_to(new_path_id, socket, &unacked[i].item.encoded, server_addr)?
            } else {
                emulator.send_packet_to(socket, &unacked[i].item.encoded, server_addr)?
            };
            if outcome == SendOutcome::Dropped {
                println!("[EMULATOR] dropped seq={} stream={} path={} on attempt {}", unacked[i].item.seq, unacked[i].stream_id, new_path_id, unacked[i].attempts);
                let _ = telemetry.log("emulator_drop", &format!("seq={} stream={} path={} attempt={}", unacked[i].item.seq, unacked[i].stream_id, new_path_id, unacked[i].attempts));
            }
            unacked[i].last_send_time = Instant::now();
            i += 1;
        }
    }
    Ok(())
}

fn run_server(bind_address: &str, stun_server: Option<&str>, punch_peer: Option<&str>) -> io::Result<()> {
    let socket = UdpSocket::bind(bind_address)?;
    let local_addr = socket.local_addr()?;
    println!("Server listening on {} (bound to {})", bind_address, local_addr);

    if !local_addr.ip().is_unspecified() && !local_addr.ip().is_loopback() {
        let wildcard = if local_addr.is_ipv6() { "[::]" } else { "0.0.0.0" };
        println!(
            "[TIP] Bound to specific IP {}. To accept traffic from all interfaces (LAN, VPN, port forwarding), use {}:{}",
            local_addr.ip(),
            wildcard,
            local_addr.port()
        );
    }

    if let Some(stun_host) = stun_server {
        println!("Discovering public address via STUN ({})...", stun_host);
        match stun_discover(&socket, stun_host, Duration::from_secs(3)) {
            Ok(public_addr) => println!("[STUN] Public endpoint: {}", public_addr),
            Err(e) => {
                eprintln!("[STUN] Lookup failed: {}", e);
                eprintln!(
                    "[TIP] Some networks/ISPs drop specific UDP ports (e.g. {}). Try another port like 9001 or 5000.",
                    local_addr.port()
                );
            }
        }
    }

    if let Some(peer_str) = punch_peer {
        let target_is_v6 = local_addr.is_ipv6();
        let peer_addr = peer_str
            .to_socket_addrs()?
            .find(|a| a.is_ipv6() == target_is_v6)
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("could not resolve compatible peer address: {}", peer_str),
                )
            })?;
        println!("[NAT] Sending UDP hole-punch probes to {}...", peer_addr);
        send_hole_punch(&socket, peer_addr, 0, 5)?;
        println!("[NAT] Hole-punch probes sent (keeping pinhole open every 5s).");
        if let Ok(keep_sock) = socket.try_clone() {
            std::thread::spawn(move || loop {
                std::thread::sleep(Duration::from_secs(5));
                if send_keepalive(&keep_sock, peer_addr, 0).is_err() {
                    break;
                }
            });
        }
    }

    println!("[TIP] For different networks: forward UDP port {} on your router and allow inbound UDP {} in your firewall, or use --stun / --punch / VPN (Tailscale, ZeroTier).", local_addr.port(), local_addr.port());

    let mut buffer = [0u8; 65535];
    let mut known_connections: HashSet<(SocketAddr, u32)> = HashSet::new();
    let mut known_streams: HashSet<(SocketAddr, u32, u32)> = HashSet::new();

    loop {
        let (n, source) = match socket.recv_from(&mut buffer) {
            Ok(res) => res,
            Err(e) if e.kind() == io::ErrorKind::ConnectionReset => continue,
            Err(e) if e.kind() == io::ErrorKind::WouldBlock || e.kind() == io::ErrorKind::TimedOut => continue,
            Err(e) => return Err(e),
        };
        match decode_packet(&buffer[..n]) {
            Ok(packet) => {
                match packet.ptype {
                    TYPE_SYN => {
                        known_connections.insert((source, packet.connection_id));
                        println!("[SYN] conn={} from={}", packet.connection_id, source);
                        send_control(&socket, source, TYPE_SYN_ACK, packet.connection_id, packet.seq)?;
                    }
                    TYPE_CLOSE => {
                        known_connections.remove(&(source, packet.connection_id));
                        known_streams.retain(|key| !(key.0 == source && key.1 == packet.connection_id));
                        println!("[CLOSE] conn={} from={}", packet.connection_id, source);
                        send_control(&socket, source, TYPE_CLOSE_ACK, packet.connection_id, packet.seq)?;
                    }
                    TYPE_DATA => {
                        if known_connections.insert((source, packet.connection_id)) {
                            println!("[CONN] accepted conn={} from={}", packet.connection_id, source);
                        }
                        if known_streams.insert((source, packet.connection_id, packet.stream_id)) {
                            println!("[STREAM] opened conn={} stream={} from={}", packet.connection_id, packet.stream_id, source);
                        }
                        let text = String::from_utf8_lossy(&packet.payload);
                        println!("[DATA] v={} conn={} stream={} seq={} rel={:?} prio={} ts={} payload={:?}", packet.version, packet.connection_id, packet.stream_id, packet.seq, packet.reliability, packet.priority, packet.timestamp_us, text);
                        if packet.reliability != Reliability::BestEffort { send_ack(&socket, source, &packet)?; }
                    }
                    TYPE_KEEPALIVE => {
                        let _ = send_keepalive(&socket, source, packet.connection_id);
                    }
                    TYPE_ACK | TYPE_SYN_ACK | TYPE_CLOSE_ACK => {
                        println!("[CTRL] conn={} stream={} type={} ack={}", packet.connection_id, packet.stream_id, packet.ptype, packet.ack);
                    }
                    _ => println!("[UNKNOWN] type={}", packet.ptype),
                }
            }
            Err(e) => eprintln!("Invalid packet from {}: {}", source, e),
        }
    }
}

fn run_client(server_address: &str) -> io::Result<()> {
    let (server_addr, socket) = resolve_udp_target(server_address)?;
    socket.set_read_timeout(Some(Duration::from_millis(1000)))?;

    let mut controller: Box<dyn CongestionController> = Box::new(PredictiveController::new(1200));
    let mut telemetry = TelemetryLogger::new("telemetry.jsonl")?;
    let mut scheduler = PriorityScheduler::new();
    let mut metrics = Metrics::new();
    let mut emulator = NetworkEmulator::new();
    let mut multipath = MultipathManager::new();
    let mut connection = ConnectionManager::new(generate_connection_id());
    let mut rto = RtoEstimator::new();
    let mut control_seq: u32 = 1;

    println!("Client ready. Target {} (resolved: {}, local: {})", server_address, server_addr, socket.local_addr()?);
    println!("Congestion controller: {}", controller.name());
    println!("Connection: {}", connection.status());
    println!("Emulator: {}", emulator.status());
    println!("Multipath: {}", multipath.status());
    println!();
    println!("Extra commands: connect, close, mkstream, use, streams, streamstats, send, netinfo, stun, punch, keepalive, batch, experiment, summary, mpsummary, aimd, predictive, ai, scenario, multipath");

    let _ = telemetry.log("client_start", &format!("server={} resolved={} controller={} connection={}", server_address, server_addr, controller.name(), connection.status()));
    let stdin = io::stdin();
    let mut seq: u32 = 1;

    loop {
        print!("> ");
        io::stdout().flush()?;
        let mut line = String::new();
        if stdin.lock().read_line(&mut line)? == 0 { break; }
        let line = line.trim();
        if line.is_empty() { continue; }
        let command = line.split_whitespace().next().unwrap_or_default().to_lowercase();

        match command.as_str() {
            "quit" | "exit" => break,
            "netinfo" => {
                let local_ip = detect_outbound_local_ip(server_addr)
                    .map(|ip: IpAddr| ip.to_string())
                    .unwrap_or_else(|| "unknown".to_string());
                println!("Active Local IP: {}", local_ip);
                println!("Bound Socket:    {}", socket.local_addr()?);
                println!("Target Server:   {} (resolved: {})", server_address, server_addr);
                println!("Adaptive RTO:    {} ms", rto.current_ms());
                continue;
            }
            "stun" => {
                let stun_host = line.split_whitespace().nth(1).unwrap_or(DEFAULT_STUN_SERVER);
                println!("Discovering public endpoint via STUN ({})...", stun_host);
                match stun_discover(&socket, stun_host, Duration::from_secs(3)) {
                    Ok(public_addr) => println!("[STUN] Public endpoint: {}", public_addr),
                    Err(e) => {
                        eprintln!("[STUN] Lookup failed: {}", e);
                        eprintln!("[TIP] Check outbound UDP access or try a different STUN server (e.g. stun stun.cloudflare.com:3478).");
                    }
                }
                continue;
            }
            "punch" => {
                let peer_addr = match line.split_whitespace().nth(1) {
                    Some(raw) => {
                        let target_is_v6 = socket.local_addr()?.is_ipv6();
                        match raw.to_socket_addrs().ok().and_then(|mut it| it.find(|a| a.is_ipv6() == target_is_v6)) {
                            Some(addr) => addr,
                            None => {
                                eprintln!("Could not resolve compatible address for {}", raw);
                                continue;
                            }
                        }
                    }
                    None => server_addr,
                };
                println!("[NAT] Sending UDP hole-punch probes to {}...", peer_addr);
                match send_hole_punch(&socket, peer_addr, connection.connection_id, 5) {
                    Ok(()) => println!("[NAT] Hole-punch probes sent."),
                    Err(e) => eprintln!("[NAT] Probe error: {}", e),
                }
                continue;
            }
            "keepalive" => {
                let start = Instant::now();
                if let Err(e) = send_keepalive(&socket, server_addr, connection.connection_id) {
                    eprintln!("Keepalive send error: {}", e);
                    continue;
                }
                match wait_for_control(&socket, server_addr, TYPE_KEEPALIVE, connection.connection_id, Duration::from_millis(1500)) {
                    Ok(true) => println!("Keepalive echoed by {} in {:?}", server_addr, start.elapsed()),
                    Ok(false) => println!("Keepalive sent (no echo within 1500ms)."),
                    Err(e) => eprintln!("Keepalive error: {}", e),
                }
                continue;
            }
            "connect" => {
                if connection.state == ConnectionState::Connected { println!("Already connected."); continue; }
                connection.connection_id = generate_connection_id();
                connection.state = ConnectionState::Connecting;
                let syn_seq = control_seq; control_seq = control_seq.wrapping_add(1);
                let retry_timeouts = [800u64, 1200, 1800, 2500];
                let mut connected = false;
                for (idx, timeout_ms) in retry_timeouts.iter().enumerate() {
                    println!("Sending SYN conn={} (attempt {}/{})", connection.connection_id, idx + 1, retry_timeouts.len());
                    if let Err(e) = send_control_to_server(&socket, server_addr, TYPE_SYN, connection.connection_id, syn_seq) {
                        eprintln!("Connection send error: {}", e);
                        break;
                    }
                    let start = Instant::now();
                    match wait_for_control(&socket, server_addr, TYPE_SYN_ACK, connection.connection_id, Duration::from_millis(*timeout_ms)) {
                        Ok(true) => {
                            let rtt = start.elapsed();
                            rto.update(rtt);
                            connection.state = ConnectionState::Connected;
                            println!("Connected: {} (handshake RTT={:?}, RTO={}ms)", connection.status(), rtt, rto.current_ms());
                            connected = true;
                            break;
                        }
                        Ok(false) => continue,
                        Err(e) => {
                            eprintln!("Connection error: {}", e);
                            break;
                        }
                    }
                }
                if !connected {
                    connection.state = ConnectionState::Disconnected;
                    println!("Connection failed: timeout (if on different networks, check firewall/port-forwarding or use stun/punch)");
                }
                continue;
            }
            "close" => {
                if connection.state != ConnectionState::Connected { println!("Not connected."); continue; }
                connection.state = ConnectionState::Closing;
                let close_seq = control_seq; control_seq = control_seq.wrapping_add(1);
                let retry_timeouts = [600u64, 1000, 1500];
                let mut closed = false;
                for (idx, timeout_ms) in retry_timeouts.iter().enumerate() {
                    println!("Sending CLOSE conn={} (attempt {}/{})", connection.connection_id, idx + 1, retry_timeouts.len());
                    if let Err(e) = send_control_to_server(&socket, server_addr, TYPE_CLOSE, connection.connection_id, close_seq) {
                        eprintln!("Close send error: {}", e);
                        break;
                    }
                    match wait_for_control(&socket, server_addr, TYPE_CLOSE_ACK, connection.connection_id, Duration::from_millis(*timeout_ms)) {
                        Ok(true) => {
                            connection.state = ConnectionState::Disconnected;
                            println!("Connection closed.");
                            closed = true;
                            break;
                        }
                        Ok(false) => continue,
                        Err(e) => {
                            eprintln!("Close error: {}", e);
                            break;
                        }
                    }
                }
                if !closed {
                    connection.state = ConnectionState::Disconnected;
                    println!("Close timeout.");
                }
                continue;
            }
            "mkstream" => {
                if connection.state != ConnectionState::Connected { println!("Connect first."); continue; }
                let rel_str = line.split_whitespace().nth(1).unwrap_or("guaranteed");
                let prio_str = line.split_whitespace().nth(2).unwrap_or("0");
                let rel = Reliability::parse(rel_str).unwrap_or(Reliability::Guaranteed);
                let prio = prio_str.parse::<u8>().unwrap_or(0);
                let id = connection.create_stream(rel, prio);
                println!("Created stream {} rel={:?} prio={}", id, rel, prio);
                continue;
            }
            "use" => {
                let id = line.split_whitespace().nth(1).unwrap_or_default().parse::<u32>().unwrap_or(0);
                if connection.use_stream(id) { println!("Current stream is now {}", id); } else { println!("Stream {} not found.", id); }
                continue;
            }
            "streams" => {
                println!("Connection: {}", connection.status());
                for id in connection.stream_ids() {
                    if let Some(s) = connection.streams.get(&id) { println!("stream={} rel={:?} prio={}", s.id, s.reliability, s.priority); }
                }
                continue;
            }
            "streamstats" => {
                println!("Connection: {}", connection.status());
                let text = connection.stream_stats_text();
                if text.is_empty() { println!("No stream stats found."); } else { println!("{}", text); }
                continue;
            }
            "send" => {
                if connection.state != ConnectionState::Connected { println!("Connect first."); continue; }
                let msg = line.splitn(2, ' ').nth(1).unwrap_or_default().trim();
                if msg.is_empty() { println!("Usage: send <message>"); continue; }
                let stream = match connection.streams.get(&connection.current_stream) { Some(s) => s.clone(), None => { println!("Stream not found."); continue; } };
                let packet = encode_packet(TYPE_DATA, stream.reliability, stream.priority, connection.connection_id, stream.id, seq, 0, msg.as_bytes());
                scheduler.enqueue(
                    ScheduledPacket::new(
                        stream.priority,
                        seq,
                        stream.reliability,
                        packet,
                        msg.to_string(),
                    )
                    .with_stream(stream.id),
                );
                seq = seq.wrapping_add(1);
                send_scheduled_packets(&socket, server_addr, &mut rto, &mut scheduler, &mut *controller, &mut telemetry, &mut metrics, &mut emulator, &mut multipath, &mut connection)?;
                continue;
            }
            "stats" => {
                println!("Connection: {}", connection.status());
                println!("Controller: {}", controller.status());
                println!("Features: {}", controller.features_text());
                println!("Emulator: {}", emulator.status());
                println!("Multipath: {}", multipath.status());
                println!("Metrics: {}", metrics.summary());
                continue;
            }
            "summary" => {
                match report::summarize_experiment_csv("experiment_results.csv", "summary_results.csv") {
                    Ok(rows) => { println!("Summary written to summary_results.csv"); for r in &rows { println!("{}", r.short()); } }
                    Err(e) => eprintln!("Summary failed: {}", e),
                }
                continue;
            }
            "mpsummary" => {
                match mp_report::summarize_multipath_csv("multipath_results.csv", "multipath_summary.csv") {
                    Ok(rows) => { println!("Summary written to multipath_summary.csv"); for r in &rows { println!("{}", r.short()); } }
                    Err(e) => eprintln!("Multipath summary failed: {}", e),
                }
                continue;
            }
            "controller" => { println!("Current controller: {}", controller.name()); continue; }
            "aimd" => { controller = Box::new(SimpleAimd::new(1200)); println!("Switched to {}", controller.name()); continue; }
            "predictive" => { controller = Box::new(PredictiveController::new(1200)); println!("Switched to {}", controller.name()); continue; }
            "ai" => { controller = Box::new(AiCongestionController::new(1200)); println!("Switched to {}", controller.name()); continue; }
            "reset" => { metrics = Metrics::new(); println!("Metrics reset"); continue; }
            "loss" => { let v = line.split_whitespace().nth(1).unwrap_or("0"); emulator.set_loss(parse_percent(v)); println!("Loss set: {}", emulator.status()); continue; }
            "delay" => { let v = line.split_whitespace().nth(1).unwrap_or("0"); emulator.set_delay(parse_ms(v)); println!("Delay set: {}", emulator.status()); continue; }
            "jitter" => { let v = line.split_whitespace().nth(1).unwrap_or("0"); emulator.set_jitter(parse_ms(v)); println!("Jitter set: {}", emulator.status()); continue; }
            "scenario" => {
                let n = line.split_whitespace().nth(1).unwrap_or_default().to_lowercase();
                match n.as_str() {
                    "good" => emulator.clear(),
                    "lossy" => { emulator.set_loss(20.0); emulator.set_delay(20); emulator.set_jitter(10); }
                    "bad" => { emulator.set_loss(35.0); emulator.set_delay(150); emulator.set_jitter(100); }
                    _ => { println!("Unknown scenario."); continue; }
                }
                println!("Scenario '{}': {}", n, emulator.status());
                continue;
            }
            "multipath" | "mp" => {
                let arg = line.split_whitespace().nth(1).unwrap_or_default().to_lowercase();
                match arg.as_str() {
                    "" => println!("Multipath: {}", multipath.status()),
                    "on" => { multipath.enabled = true; println!("Multipath enabled"); }
                    "off" => { multipath.enabled = false; println!("Multipath disabled"); }
                    "good" | "lossy" | "mixed" | "bad" => { multipath.set_scenario(&arg); println!("Multipath scenario: {}", multipath.status()); }
                    _ => println!("Unknown multipath command."),
                }
                continue;
            }
            "experiment" | "exp" => {
                if connection.state != ConnectionState::Connected { println!("Connect first."); continue; }
                let runs = line.split_whitespace().nth(1).unwrap_or("5").parse::<u32>().unwrap_or(5).clamp(1, 100);
                let emu_desc = if multipath.enabled { format!("{} multipath=on", emulator.status()) } else { emulator.status() };
                println!("Starting experiment: runs={} controller={} emulator={}", runs, controller.name(), emu_desc);
                let mut logger = match ExperimentLogger::new("experiment_results.csv") { Ok(l) => l, Err(e) => { eprintln!("CSV error: {}", e); continue; } };
                let mut mp_logger = if multipath.enabled { MultipathExperimentLogger::new("multipath_results.csv").ok() } else { None };

                for run_id in 1..=runs {
                    metrics = Metrics::new();
                    scheduler = PriorityScheduler::new();
                    if multipath.enabled { multipath.reset_stats(); }
                    let start = Instant::now();
                    enqueue_demo_batch(&mut scheduler, &mut seq, connection.connection_id, connection.current_stream);
                    if let Err(e) = send_scheduled_packets(&socket, server_addr, &mut rto, &mut scheduler, &mut *controller, &mut telemetry, &mut metrics, &mut emulator, &mut multipath, &mut connection) {
                        eprintln!("Run failed: {}", e); break;
                    }
                    let duration = start.elapsed();
                    let rtt_avg = if metrics.rtt_samples == 0 { 0 } else { metrics.rtt_sum_us / metrics.rtt_samples as u128 };
                    let result = ExperimentResult {
                        timestamp_us: experiment::timestamp_us(), run_id, controller: controller.name().to_string(), emulator: emu_desc.clone(),
                        sent_total: metrics.sent_total, sent_best_effort: metrics.sent_best_effort, sent_important: metrics.sent_important, sent_guaranteed: metrics.sent_guaranteed,
                        acks: metrics.acks, losses: metrics.losses, retransmits: metrics.retransmits, rtt_samples: metrics.rtt_samples,
                        rtt_avg_us: rtt_avg, rtt_min_us: metrics.rtt_min_us.unwrap_or(0), rtt_max_us: metrics.rtt_max_us.unwrap_or(0),
                        final_cwnd_bytes: controller.cwnd_bytes(), final_risk: controller.risk(), duration_ms: duration.as_millis(),
                    };
                    if let Err(e) = logger.write_result(&result) { eprintln!("Write error: {}", e); break; }
                    if let Some(mp_log) = mp_logger.as_mut() { let _ = mp_log.write_run(run_id, controller.name(), &multipath); }
                    println!("[EXPERIMENT] run {}/{} done: {}", run_id, runs, result.summary_short());
                    std::thread::sleep(Duration::from_millis(100));
                }
                println!("Experiment complete.");
                continue;
            }
            "batch" | "demo" => {
                if connection.state != ConnectionState::Connected { println!("Connect first."); continue; }
                enqueue_demo_batch(&mut scheduler, &mut seq, connection.connection_id, connection.current_stream);
                send_scheduled_packets(&socket, server_addr, &mut rto, &mut scheduler, &mut *controller, &mut telemetry, &mut metrics, &mut emulator, &mut multipath, &mut connection)?;
                continue;
            }
            _ => {}
        }

        if connection.state != ConnectionState::Connected { println!("Connect first."); continue; }
        let mut parts = line.split_whitespace();
        let rel_str = parts.next().unwrap_or_default();
        let prio_str = parts.next().unwrap_or_default();
        let msg: String = parts.collect::<Vec<_>>().join(" ");
        if rel_str.is_empty() || msg.is_empty() { println!("Usage: <reliability> <priority> <message>"); continue; }
        let rel = match Reliability::parse(rel_str) { Some(r) => r, None => { println!("Unknown reliability."); continue; } };
        let prio = prio_str.parse::<u8>().unwrap_or(0);
        let packet = encode_packet(TYPE_DATA, rel, prio, connection.connection_id, connection.current_stream, seq, 0, msg.as_bytes());
        scheduler.enqueue(
            ScheduledPacket::new(prio, seq, rel, packet, msg)
                .with_stream(connection.current_stream),
        );
        seq = seq.wrapping_add(1);
        send_scheduled_packets(&socket, server_addr, &mut rto, &mut scheduler, &mut *controller, &mut telemetry, &mut metrics, &mut emulator, &mut multipath, &mut connection)?;
    }
    Ok(())
}

fn print_usage() {
    println!("Usage: cargo run --bin adaptive_transport -- server <bind-address> [--stun [stun-host:port]] [--punch <peer-ip:port>]");
    println!("       cargo run --bin adaptive_transport -- client <server-address>");
    println!();
    println!("Examples:");
    println!("  Same network (LAN):       server 0.0.0.0:9000   |  client <server-lan-ip>:9000");
    println!("  Different networks (WAN): server 0.0.0.0:9000 --stun  |  client <public-ip-or-host>:9000");
    println!("  IPv6:                     server [::]:9000      |  client [<ipv6>]:9000");
}

fn main() {
    let args: Vec<String> = env::args().collect();
    if args.len() < 3 { print_usage(); return; }
    let mode = args[1].to_lowercase();
    let target = args[2].as_str();
    let result = match mode.as_str() {
        "server" => {
            let mut stun_server: Option<String> = None;
            let mut punch_peer: Option<String> = None;
            let mut idx = 3;
            while idx < args.len() {
                match args[idx].as_str() {
                    "--stun" => {
                        if idx + 1 < args.len() && !args[idx + 1].starts_with("--") {
                            stun_server = Some(args[idx + 1].clone());
                            idx += 2;
                        } else {
                            stun_server = Some(DEFAULT_STUN_SERVER.to_string());
                            idx += 1;
                        }
                    }
                    "--punch" => {
                        if idx + 1 < args.len() {
                            punch_peer = Some(args[idx + 1].clone());
                            idx += 2;
                        } else {
                            eprintln!("Missing <peer-ip:port> after --punch");
                            print_usage();
                            return;
                        }
                    }
                    other => {
                        eprintln!("Unknown option: {}", other);
                        print_usage();
                        return;
                    }
                }
            }
            run_server(target, stun_server.as_deref(), punch_peer.as_deref())
        }
        "client" => {
            if args.len() != 3 { print_usage(); return; }
            run_client(target)
        }
        _ => { print_usage(); return; }
    };
    if let Err(e) = result { eprintln!("Error: {}", e); std::process::exit(1); }
}