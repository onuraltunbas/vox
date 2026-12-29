use std::sync::Arc;
use std::time::Duration;

use tokio::net::UdpSocket;
use tracing::{debug, info, warn};
use vox_shared::{VoiceHeader, VoicePacketType, MAX_UDP_PACKET_BYTES, VOICE_HEADER_LEN};

use crate::limits::SessionPacketLimiter;
use crate::rooms::RoomManager;

/// Upper bound for encrypted Opus voice packets (prevents jumbo/amplification abuse).
const MAX_VOICE_PACKET_BYTES: usize = 1_200;

pub async fn run_udp_router(socket: Arc<UdpSocket>, rooms: RoomManager) {
    let mut buf = vec![0u8; MAX_UDP_PACKET_BYTES];
    // Normal 20 ms voice = 50 packets/sec. Allow burst headroom up to 85/sec per session.
    let pkt_limiter = SessionPacketLimiter::new(Duration::from_secs(1), 85);

    info!(
        "UDP voice router listening on {}",
        socket.local_addr().unwrap()
    );

    loop {
        let (len, src) = match socket.recv_from(&mut buf).await {
            Ok(v) => v,
            Err(e) => {
                warn!("UDP recv error: {e}");
                continue;
            }
        };

        if !(VOICE_HEADER_LEN..=MAX_VOICE_PACKET_BYTES).contains(&len) {
            continue;
        }

        let packet = &buf[..len];
        let Ok(header) = VoiceHeader::parse(packet) else {
            debug!("Dropped malformed UDP packet");
            continue;
        };

        if !pkt_limiter.allow(header.session_id) {
            continue;
        }

        let forward = header.packet_type == VoicePacketType::Audio;
        let Some(targets) = rooms
            .register_and_route(header.session_id, header.user_id, src, forward)
            .await
        else {
            continue;
        };

        if header.packet_type == VoicePacketType::KeepAlive {
            // Reply with a 24-byte KeepAliveAck so desktop clients immediately know
            // UDP 40000 is reachable (and fall back to WSS/443 when UDP is blocked).
            let ack = VoiceHeader {
                packet_type: VoicePacketType::KeepAliveAck,
                flags: 0,
                session_id: header.session_id,
                user_id: targets.sender_user_id,
                sequence: header.sequence,
                timestamp: header.timestamp,
            };
            let _ = socket.send_to(&ack.to_bytes(), src).await;
            continue;
        }

        if forward {
            for target in targets.udp_targets {
                let _ = socket.send_to(packet, target).await;
            }
            if !targets.ws_opus_targets.is_empty() {
                let pkt_vec = packet.to_vec();
                for ws_tx in targets.ws_opus_targets {
                    let _ = ws_tx.try_send(pkt_vec.clone());
                }
            }
            if let Some((room_key, browser_sinks)) = targets.open_room_browser_targets {
                if let Some(pcm_frame) = rooms.bridge.opus_to_browser_pcm(&room_key, packet) {
                    for ws_tx in browser_sinks {
                        let _ = ws_tx.try_send(pcm_frame.clone());
                    }
                }
            }
        }
    }
}
