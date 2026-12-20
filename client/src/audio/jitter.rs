use std::collections::BTreeMap;

/// Adaptive jitter buffer for a single remote speaker.
/// Stores encoded Opus packets ordered by sequence number and triggers
/// PLC (Packet Loss Concealment) when a frame is missing on playout.
pub struct JitterBuffer {
    packets: BTreeMap<u32, Vec<u8>>,
    next_seq: Option<u32>,
    primed: bool,
    target_frames: usize,
    max_frames: usize,
    consecutive_losses: u32,
}

pub enum PopResult {
    /// Play this Opus payload.
    Frame(Vec<u8>),
    /// Packet missing at playout time — invoke Opus PLC.
    Missing,
    /// Buffer is still priming or peer is silent.
    Idle,
}

impl JitterBuffer {
    pub fn new(target_frames: usize, max_frames: usize) -> Self {
        Self {
            packets: BTreeMap::new(),
            next_seq: None,
            primed: false,
            target_frames: target_frames.max(1),
            max_frames: max_frames.max(target_frames + 2),
            consecutive_losses: 0,
        }
    }

    pub fn push(&mut self, seq: u32, payload: Vec<u8>) {
        if let Some(expected) = self.next_seq {
            // Drop duplicate or replayed/stale packets.
            let diff = seq.wrapping_sub(expected) as i32;
            if diff < 0 && diff > -1000 {
                return;
            }
        }
        if self.packets.contains_key(&seq) {
            return;
        }
        self.packets.insert(seq, payload);

        // Trim oldest packets if buffer exceeds maximum latency cap.
        while self.packets.len() > self.max_frames {
            if let Some((&oldest, _)) = self.packets.iter().next() {
                self.packets.remove(&oldest);
                self.next_seq = Some(oldest.wrapping_add(1));
            }
        }

        if !self.primed && self.packets.len() >= self.target_frames {
            self.primed = true;
            if self.next_seq.is_none() {
                self.next_seq = self.packets.keys().next().copied();
            }
        }
    }

    pub fn pop(&mut self) -> PopResult {
        if !self.primed {
            return PopResult::Idle;
        }
        let Some(expected) = self.next_seq else {
            self.primed = false;
            return PopResult::Idle;
        };

        if let Some(frame) = self.packets.remove(&expected) {
            self.next_seq = Some(expected.wrapping_add(1));
            self.consecutive_losses = 0;
            // Gently shrink target back toward 2 frames (40 ms) when stable.
            if self.target_frames > 2 && self.packets.len() > self.target_frames + 1 {
                self.target_frames = self.target_frames.saturating_sub(1);
            }
            return PopResult::Frame(frame);
        }

        // If buffer is empty, wait for next burst after brief PLC window.
        if self.packets.is_empty() {
            self.consecutive_losses += 1;
            if self.consecutive_losses <= 2 {
                self.next_seq = Some(expected.wrapping_add(1));
                return PopResult::Missing;
            }
            self.primed = false;
            self.next_seq = None;
            self.consecutive_losses = 0;
            return PopResult::Idle;
        }

        // Missing single frame while newer frames are already buffered -> PLC + adapt.
        self.consecutive_losses += 1;
        self.next_seq = Some(expected.wrapping_add(1));
        if self.consecutive_losses >= 3 && self.target_frames < self.max_frames - 1 {
            self.target_frames += 1;
        }
        PopResult::Missing
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reorders_out_of_order_packets() {
        let mut jb = JitterBuffer::new(2, 8);
        jb.push(2, vec![2]);
        assert!(matches!(jb.pop(), PopResult::Idle));
        jb.push(1, vec![1]);
        jb.push(3, vec![3]);
        match jb.pop() {
            PopResult::Frame(p) => assert_eq!(p, vec![1]),
            _ => panic!("expected frame 1"),
        }
        match jb.pop() {
            PopResult::Frame(p) => assert_eq!(p, vec![2]),
            _ => panic!("expected frame 2"),
        }
        match jb.pop() {
            PopResult::Frame(p) => assert_eq!(p, vec![3]),
            _ => panic!("expected frame 3"),
        }
    }

    #[test]
    fn signals_missing_for_plc() {
        let mut jb = JitterBuffer::new(2, 8);
        jb.push(1, vec![1]);
        jb.push(3, vec![3]);
        assert!(matches!(jb.pop(), PopResult::Frame(p) if p == vec![1]));
        assert!(matches!(jb.pop(), PopResult::Missing));
        assert!(matches!(jb.pop(), PopResult::Frame(p) if p == vec![3]));
    }
}
