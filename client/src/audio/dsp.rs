use nnnoiseless::DenoiseState;

use super::mixer::rms_level;

/// Ultra-lightweight voice pre-processor running in the encode thread:
/// - 1-pole ~80 Hz high-pass filter (removes laptop fan/desk rumble)
/// - Pure-Rust RNNoise AI denoiser (`nnnoiseless`, 480-sample chunks = 10 ms)
/// - Hangover-smoothed noise gate (prevents clipping word endings)
pub struct VoiceProcessor {
    denoiser: Box<DenoiseState<'static>>,
    hp_prev_x: f32,
    hp_prev_y: f32,
    hangover_frames: u32,
    scratch_in: [f32; DenoiseState::FRAME_SIZE],
    scratch_out: [f32; DenoiseState::FRAME_SIZE],
}

impl VoiceProcessor {
    pub fn new() -> Self {
        Self {
            denoiser: DenoiseState::new(),
            hp_prev_x: 0.0,
            hp_prev_y: 0.0,
            hangover_frames: 0,
            scratch_in: [0.0; DenoiseState::FRAME_SIZE],
            scratch_out: [0.0; DenoiseState::FRAME_SIZE],
        }
    }

    /// Processes a 960-sample (20 ms @ 48 kHz) mono frame in-place.
    /// When `high_fidelity` is enabled (`AudioQuality::High`), uses a sub-bass ~45 Hz
    /// DC-block filter and gentler gate floor to preserve full studio vocal warmth.
    /// Returns `(should_send, is_speaking, rms, vad_prob)`.
    pub fn process(
        &mut self,
        frame: &mut [f32],
        ai_denoise_enabled: bool,
        high_fidelity: bool,
    ) -> (bool, bool, f32, f32) {
        // 1. 1-pole high-pass filter: ~45 Hz in High studio mode, ~80 Hz in standard modes.
        let a: f32 = if high_fidelity { 0.9941 } else { 0.9896 };
        let mut px = self.hp_prev_x;
        let mut py = self.hp_prev_y;
        for s in frame.iter_mut() {
            let x = *s;
            let y = a * (py + x - px);
            px = x;
            py = y;
            *s = y;
        }
        self.hp_prev_x = px;
        self.hp_prev_y = py;

        // 2. Optional pure-Rust RNNoise AI denoising (expects samples in i16 range [-32768, 32768]).
        let mut vad_prob = 0.0f32;
        if ai_denoise_enabled && frame.len() == DenoiseState::FRAME_SIZE * 2 {
            for chunk in frame.chunks_mut(DenoiseState::FRAME_SIZE) {
                for i in 0..DenoiseState::FRAME_SIZE {
                    self.scratch_in[i] = chunk[i] * 32767.0;
                }
                let p = self
                    .denoiser
                    .process_frame(&mut self.scratch_out, &self.scratch_in);
                vad_prob = vad_prob.max(p);
                for i in 0..DenoiseState::FRAME_SIZE {
                    chunk[i] = (self.scratch_out[i] / 32767.0).clamp(-1.0, 1.0);
                }
            }
        }

        // 3. RMS + hangover-smoothed gate so word endings are never clipped.
        let rms = rms_level(frame);
        let rms_thresh = if high_fidelity { 0.0085 } else { 0.012 };
        let speech_detected = if ai_denoise_enabled {
            vad_prob > 0.35 || rms > rms_thresh
        } else {
            rms > rms_thresh
        };

        if speech_detected {
            // Keep gate open for ~440 ms in High studio mode, ~300 ms otherwise.
            self.hangover_frames = if high_fidelity { 22 } else { 15 };
        } else if self.hangover_frames > 0 {
            self.hangover_frames -= 1;
        }

        let is_speaking = rms > 0.015 || (ai_denoise_enabled && vad_prob > 0.55);
        let send_floor = if high_fidelity { 0.0018 } else { 0.0035 };
        let should_send = self.hangover_frames > 0 || rms > send_floor;
        (should_send, is_speaking, rms, vad_prob)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn voice_processor_handles_20ms_frame() {
        let mut vp = VoiceProcessor::new();
        let mut silence = vec![0.0f32; 960];
        let (send, speaking, rms, _vad) = vp.process(&mut silence, true, false);
        assert!(!send);
        assert!(!speaking);
        assert!(rms < 0.001);
    }

    #[test]
    fn high_pass_attenuates_dc_offset() {
        let mut vp = VoiceProcessor::new();
        let mut dc = vec![0.5f32; 960];
        let _ = vp.process(&mut dc, false, true);
        assert!(dc.last().copied().unwrap().abs() < 0.05);
    }
}
