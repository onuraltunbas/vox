use std::sync::Arc;

use tokio::net::UdpSocket;
use tracing::{debug, info, warn};
use vox_shared::{VoiceHeader, VoicePacketType, MAX_UDP_PACKET_BYTES};

use crate::rooms::RoomManager;

pub async fn run_udp_router(socket: Arc<UdpSocket>, rooms: RoomManager) {
    let mut buf = vec![0u8; MAX_UDP_PACKET_BYTES];
    info!("UDP voice router listening on {}", socket.local_addr().unwrap());

    loop {
        let (len, src) = match socket.recv_from(&mut buf).await {
            Ok(v) => v,
            Err(e) => {
                warn!("UDP recv error: {e}");
                continue;
            }
        };

        let packet = &buf[..len];
        let Ok(header) = VoiceHeader::parse(packet) else {
            debug!("Dropped malformed UDP packet from {src}");
            continue;
        };

        let forward = header.packet_type == VoicePacketType::Audio;
        let Some(targets) = rooms
            .register_and_targets(header.session_id, header.user_id, src, forward)
            .await
        else {
            continue;
        };

        if forward {
            for target in targets {
                if let Err(e) = socket.send_to(packet, target).await {
                    debug!("Failed forwarding UDP packet to {target}: {e}");
                }
            }
        }
    }
}
