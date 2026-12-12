use crate::tts::AudioClip;
use anyhow::{Context, Result, anyhow, bail};
use cpal::traits::{DeviceTrait, HostTrait, StreamTrait};
use cpal::{SampleFormat, StreamConfig};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;
use tracing::{debug, warn};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AudioDeviceInfo {
    pub name: String,
    pub is_default: bool,
    pub is_virtual_cable: bool,
}

pub fn is_virtual_cable_name(name: &str) -> bool {
    let lower = name.to_lowercase();
    lower.contains("cable input")
        || lower.contains("vb-audio")
        || lower.contains("chatsynth")
}

pub fn list_output_devices() -> Vec<AudioDeviceInfo> {
    let host = cpal::default_host();
    let default_name = host
        .default_output_device()
        .and_then(|d| d.description().ok().map(|desc| desc.name().to_string()));

    let Ok(devices) = host.output_devices() else {
        return Vec::new();
    };

    let mut result = Vec::new();
    for dev in devices {
        let Ok(desc) = dev.description() else {
            continue;
        };
        let name = desc.name().to_string();
        let is_default = default_name.as_deref() == Some(name.as_str());
        let is_virtual_cable = is_virtual_cable_name(&name);
        if !result.iter().any(|d: &AudioDeviceInfo| d.name == name) {
            result.push(AudioDeviceInfo {
                name,
                is_default,
                is_virtual_cable,
            });
        }
    }
    result
}

pub fn find_virtual_cable_device() -> Option<String> {
    list_output_devices()
        .into_iter()
        .find(|d| d.is_virtual_cable)
        .map(|d| d.name)
}

#[cfg(target_os = "linux")]
pub fn ensure_linux_virtual_sink() -> Result<String> {
    use std::process::Command;

    let check = Command::new("pactl")
        .args(["list", "short", "sinks"])
        .output()
        .context("Не удалось запустить pactl")?;
    let stdout = String::from_utf8_lossy(&check.stdout);
    if stdout.contains("chatsynth_sink") {
        return Ok("ChatSynth_Virtual_Cable".to_string());
    }

    let out = Command::new("pactl")
        .args([
            "load-module",
            "module-null-sink",
            "sink_name=chatsynth_sink",
            "sink_properties=device.description=ChatSynth_Virtual_Cable",
        ])
        .output()
        .context("Не удалось создать null-sink через pactl")?;
    if !out.status.success() {
        let stderr = String::from_utf8_lossy(&out.stderr);
        bail!("pactl завершился с ошибкой: {stderr}");
    }
    Ok("ChatSynth_Virtual_Cable".to_string())
}

#[cfg(not(target_os = "linux"))]
pub fn ensure_linux_virtual_sink() -> Result<String> {
    bail!("Виртуальный null-sink через pactl доступен только на Linux. На Windows используйте VB-Cable.");
}

/// Resamples mono f32 audio using sherpa-onnx's bandlimited sinc resampler,
/// with linear interpolation fallback if creation fails.
pub fn resample_mono(samples: &[f32], in_sr: u32, out_sr: u32) -> Vec<f32> {
    if samples.is_empty() || in_sr == 0 || out_sr == 0 || in_sr == out_sr {
        return samples.to_vec();
    }
    if let Some(resampler) = sherpa_onnx::LinearResampler::create(in_sr as i32, out_sr as i32) {
        let out = resampler.resample(samples, true);
        if !out.is_empty() {
            return out;
        }
    }

    // Fallback linear interpolation
    let ratio = in_sr as f64 / out_sr as f64;
    let out_len = ((samples.len() as f64) / ratio).round().max(1.0) as usize;
    let mut out = Vec::with_capacity(out_len);
    for i in 0..out_len {
        let pos = i as f64 * ratio;
        let idx = pos.floor() as usize;
        let frac = (pos - idx as f64) as f32;
        let a = samples.get(idx).copied().unwrap_or(0.0);
        let b = samples.get(idx + 1).copied().unwrap_or(a);
        out.push(a + (b - a) * frac);
    }
    out
}

/// Generates a pleasant short chime for audio device testing.
pub fn test_tone_clip() -> AudioClip {
    let sr = 48_000u32;
    let len = (sr as f32 * 0.45) as usize;
    let mut samples = Vec::with_capacity(len);
    for i in 0..len {
        let t = i as f32 / sr as f32;
        let env = if t < 0.02 {
            t / 0.02
        } else {
            (1.0 - (t - 0.02) / 0.43).max(0.0).powf(1.5)
        };
        let freq = if t < 0.18 { 523.25 } else { 659.25 };
        let s = (2.0 * std::f32::consts::PI * freq * t).sin() * 0.28 * env;
        samples.push(s);
    }
    AudioClip {
        samples,
        sample_rate: sr,
    }
}

struct ActiveStream {
    _stream: cpal::Stream,
    finished: Arc<AtomicBool>,
}

/// Plays `clip` synchronously until completion or until `cancel` is set to `true`.
pub fn play_clip_blocking(
    clip: &AudioClip,
    primary_device: Option<&str>,
    monitor_device: Option<&str>,
    primary_vol: f32,
    monitor_vol: Option<f32>,
    cancel: &Arc<AtomicBool>,
) -> Result<()> {
    if clip.samples.is_empty() || cancel.load(Ordering::Relaxed) {
        return Ok(());
    }

    let host = cpal::default_host();
    let primary_dev = resolve_device(&host, primary_device)?;
    let primary_name = primary_dev
        .description()
        .map(|d| d.name().to_string())
        .unwrap_or_default();

    let mut active_streams = Vec::new();
    active_streams.push(start_device_stream(
        &primary_dev,
        clip,
        primary_vol,
        cancel.clone(),
    )?);

    if let Some(mvol) = monitor_vol
        && mvol > 0.001
    {
        match resolve_device(&host, monitor_device) {
            Ok(mon_dev) => {
                let mon_name = mon_dev
                    .description()
                    .map(|d| d.name().to_string())
                    .unwrap_or_default();
                if mon_name != primary_name {
                    match start_device_stream(&mon_dev, clip, mvol, cancel.clone()) {
                        Ok(s) => active_streams.push(s),
                        Err(e) => warn!("Monitor playback error: {e}"),
                    }
                }
            }
            Err(e) => warn!("Monitor device unavailable: {e}"),
        }
    }

    loop {
        if cancel.load(Ordering::Relaxed) {
            debug!("Audio playback cancelled");
            break;
        }
        if active_streams
            .iter()
            .all(|s| s.finished.load(Ordering::Relaxed))
        {
            break;
        }
        std::thread::sleep(Duration::from_millis(12));
    }

    Ok(())
}

fn resolve_device(host: &cpal::Host, requested: Option<&str>) -> Result<cpal::Device> {
    if let Some(name) = requested.map(str::trim).filter(|s| !s.is_empty()) {
        let mut devices = host
            .output_devices()
            .context("Failed to enumerate output devices")?;
        if let Some(found) = devices.find(|d| {
            d.description()
                .map(|desc| desc.name() == name)
                .unwrap_or(false)
        }) {
            return Ok(found);
        }
        bail!("Выходное аудиоустройство не найдено: {name}");
    }
    host.default_output_device()
        .ok_or_else(|| anyhow!("Нет доступного аудиоустройства вывода по умолчанию"))
}

fn start_device_stream(
    device: &cpal::Device,
    clip: &AudioClip,
    volume: f32,
    cancel: Arc<AtomicBool>,
) -> Result<ActiveStream> {
    let supported = device
        .default_output_config()
        .context("Failed to query default output config")?;
    let sample_format = supported.sample_format();
    let cfg: StreamConfig = supported.into();
    let out_sr = cfg.sample_rate;
    let channels = cfg.channels as usize;

    let resampled = resample_mono(&clip.samples, clip.sample_rate, out_sr);
    // Add short 40ms tail of silence so WASAPI/ALSA buffer drains cleanly without clipping the last word.
    let tail_samples = (out_sr as usize / 25).min(4096);
    let mut mono = Vec::with_capacity(resampled.len() + tail_samples);
    for s in resampled {
        mono.push((s * volume).tanh());
    }
    mono.resize(mono.len() + tail_samples, 0.0);

    let data_arc = Arc::new(mono);
    let pos = Arc::new(AtomicUsize::new(0));
    let finished = Arc::new(AtomicBool::new(false));
    let fin_cb = finished.clone();

    let err_fn = |err| {
        warn!("CPAL output stream error: {err}");
    };

    let stream = match sample_format {
        SampleFormat::F32 => {
            let data_c = data_arc.clone();
            let pos_c = pos.clone();
            let cancel_c = cancel.clone();
            device.build_output_stream(
                cfg,
                move |out: &mut [f32], _| {
                    fill_output_buffer(out, channels, &data_c, &pos_c, &cancel_c, &fin_cb, |s| s);
                },
                err_fn,
                None,
            )?
        }
        SampleFormat::I16 => {
            let data_c = data_arc.clone();
            let pos_c = pos.clone();
            let cancel_c = cancel.clone();
            device.build_output_stream(
                cfg,
                move |out: &mut [i16], _| {
                    fill_output_buffer(out, channels, &data_c, &pos_c, &cancel_c, &fin_cb, |s| {
                        (s.clamp(-1.0, 1.0) * i16::MAX as f32) as i16
                    });
                },
                err_fn,
                None,
            )?
        }
        SampleFormat::U16 => {
            let data_c = data_arc.clone();
            let pos_c = pos.clone();
            let cancel_c = cancel.clone();
            device.build_output_stream(
                cfg,
                move |out: &mut [u16], _| {
                    fill_output_buffer(out, channels, &data_c, &pos_c, &cancel_c, &fin_cb, |s| {
                        ((s.clamp(-1.0, 1.0) * 0.5 + 0.5) * u16::MAX as f32) as u16
                    });
                },
                err_fn,
                None,
            )?
        }
        other => bail!("Неподдерживаемый формат аудиовывода: {other:?}"),
    };

    stream.play().context("Failed to start CPAL stream")?;
    Ok(ActiveStream {
        _stream: stream,
        finished,
    })
}

fn fill_output_buffer<T: Copy>(
    out: &mut [T],
    channels: usize,
    mono: &[f32],
    pos: &AtomicUsize,
    cancel: &AtomicBool,
    finished: &AtomicBool,
    convert: impl Fn(f32) -> T,
) {
    let silence = convert(0.0);
    if cancel.load(Ordering::Relaxed) {
        out.fill(silence);
        finished.store(true, Ordering::Relaxed);
        return;
    }

    let mut idx = pos.load(Ordering::Relaxed);
    let ch = channels.max(1);
    for frame in out.chunks_mut(ch) {
        if idx < mono.len() {
            let sample = convert(mono[idx]);
            frame.fill(sample);
            idx += 1;
        } else {
            frame.fill(silence);
        }
    }
    pos.store(idx, Ordering::Relaxed);
    if idx >= mono.len() {
        finished.store(true, Ordering::Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resample_preserves_length_ratio() {
        let sr_in = 22_050u32;
        let sr_out = 48_000u32;
        let input: Vec<f32> = (0..2205)
            .map(|i| (2.0 * std::f32::consts::PI * 440.0 * (i as f32 / sr_in as f32)).sin() * 0.5)
            .collect();
        let output = resample_mono(&input, sr_in, sr_out);
        assert!(
            (output.len() as isize - 4800).abs() < 200,
            "unexpected len: {}",
            output.len()
        );
    }

    #[test]
    fn virtual_cable_detection_matches_common_names() {
        assert!(is_virtual_cable_name("CABLE Input (VB-Audio Virtual Cable)"));
        assert!(is_virtual_cable_name("ChatSynth_Virtual_Cable"));
        assert!(!is_virtual_cable_name("Realtek High Definition Audio"));
    }
}
