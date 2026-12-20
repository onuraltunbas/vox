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
    // Normal 20 ms voice = 50 packets/sec. Allow burst headroom up to 80/sec per session.
    let pkt_limiter = SessionPacketLimiter::new(Duration::from_secs(1), 80);

    info!("UDP voice router listening on {}", socket.local_addr().unwrap());

    loop {
        let (len, src) = match socket.recv_from(&mut buf).await {
            Ok(v) => v,
            Err(e) => {
                warn!("UDP recv error: {e}");
                continue;
            }
        };

        if len < VOICE_HEADER_LEN || len > MAX_VOICE_PACKET_BYTES {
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
            .register_and_targets(header.session_id, header.user_id, src, forward)
            .await
        else {
            continue;
        };

        if forward {
            for target in targets {
                let _ = socket.send_to(packet, target).await;
            }
        }
    }
}
