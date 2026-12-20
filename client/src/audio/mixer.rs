use std::collections::HashMap;

/// Computes RMS amplitude of a PCM f32 frame.
pub fn rms_level(samples: &[f32]) -> f32 {
    if samples.is_empty() {
        return 0.0;
    }
    let sum_sq: f32 = samples.iter().map(|s| s * s).sum();
    (sum_sq / samples.len() as f32).sqrt()
}

/// Soft-knee limiter that preserves natural quiet/normal speech while preventing
/// clipping when up to 5 participants speak loudly at the same time.
#[inline]
pub fn soft_limit(x: f32) -> f32 {
    const KNEE: f32 = 0.85;
    let abs = x.abs();
    if abs <= KNEE {
        x
    } else {
        let excess = abs - KNEE;
        let compressed = KNEE + (1.0 - KNEE) * (excess / (1.0 - KNEE)).tanh();
        compressed.copysign(x)
    }
}

/// Mixes multiple independent decoded peer streams into a single mono output frame.
pub fn mix_frames(
    peer_frames: &[(u32, &[f32])],
    peer_gains: &HashMap<u32, f32>,
    peer_mutes: &HashMap<u32, bool>,
    master_gain: f32,
    out: &mut [f32],
) {
    out.fill(0.0);
    for (uid, frame) in peer_frames {
        if *peer_mutes.get(uid).unwrap_or(&false) {
            continue;
        }
        let gain = peer_gains.get(uid).copied().unwrap_or(1.0).clamp(0.0, 1.5);
        if gain == 0.0 {
            continue;
        }
        let len = out.len().min(frame.len());
        for i in 0..len {
            out[i] += frame[i] * gain;
        }
    }

    let master = master_gain.clamp(0.0, 1.5);
    for sample in out.iter_mut() {
        *sample = soft_limit(*sample * master);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn simultaneous_loud_speakers_never_clip() {
        let loud = vec![0.9f32; 960];
        let frames: Vec<(u32, &[f32])> = (1..=5).map(|id| (id, loud.as_slice())).collect();
        let mut out = vec![0.0f32; 960];
        mix_frames(&frames, &HashMap::new(), &HashMap::new(), 1.0, &mut out);
        assert!(out.iter().all(|s| s.abs() <= 1.0));
        assert!(out[0] > 0.9);
    }
}
