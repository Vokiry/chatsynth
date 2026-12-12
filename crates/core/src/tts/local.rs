use crate::audio::resample_mono;
use crate::config::EngineKind;
use crate::models::{LocalModelInfo, ModelKind, ModelSidecarMeta, write_sidecar_meta};
use crate::queue::{SpeechSynthesizer, SynthesisInput};
use crate::tts::AudioClip;
use crate::voice::VoiceOption;
use anyhow::{Context, Result, anyhow, bail};
use sherpa_onnx::{
    GenerationConfig, OfflineTts, OfflineTtsConfig, OfflineTtsKokoroModelConfig,
    OfflineTtsMatchaModelConfig, OfflineTtsModelConfig, OfflineTtsVitsModelConfig,
};
use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use tracing::info;

const MAX_CACHED_MODELS: usize = 3;

pub fn build_local_voice_options(models: &[LocalModelInfo]) -> Vec<VoiceOption> {
    let mut out = Vec::new();
    for m in models.iter().filter(|m| m.valid) {
        let speakers = m.num_speakers.max(1);
        if speakers == 1 {
            out.push(VoiceOption {
                id: format!("local:{}:0", m.id),
                label: m.display_name.clone(),
                engine: EngineKind::Local,
                lang_hint: m.lang_hint,
            });
        } else {
            for sid in 0..speakers {
                out.push(VoiceOption {
                    id: format!("local:{}:{sid}", m.id),
                    label: format!("{} #{sid}", m.display_name),
                    engine: EngineKind::Local,
                    lang_hint: m.lang_hint,
                });
            }
        }
    }
    out
}

pub fn parse_local_voice_id(voice_id: &str) -> Result<(&str, i32)> {
    let rest = voice_id
        .strip_prefix("local:")
        .ok_or_else(|| anyhow!("Некорректный ID локального голоса: {voice_id}"))?;
    let (model_id, sid_s) = rest
        .rsplit_once(':')
        .ok_or_else(|| anyhow!("Некорректный формат ID локального голоса: {voice_id}"))?;
    let sid: i32 = sid_s
        .parse()
        .with_context(|| format!("Некорректный speaker_id в {voice_id}"))?;
    Ok((model_id, sid))
}

struct CachedModel {
    model_id: String,
    tts: Arc<OfflineTts>,
}

pub struct LocalTtsEngine {
    models: Mutex<Vec<LocalModelInfo>>,
    cache: Mutex<VecDeque<CachedModel>>,
    num_threads: Mutex<i32>,
}

impl LocalTtsEngine {
    pub fn new(models: Vec<LocalModelInfo>, num_threads: i32) -> Self {
        Self {
            models: Mutex::new(models),
            cache: Mutex::new(VecDeque::new()),
            num_threads: Mutex::new(num_threads.clamp(1, 8)),
        }
    }

    pub fn update_models(&self, models: Vec<LocalModelInfo>, num_threads: i32) {
        *self.models.lock().unwrap() = models;
        *self.num_threads.lock().unwrap() = num_threads.clamp(1, 8);
        self.cache.lock().unwrap().clear();
    }

    /// Probes `num_speakers` for a valid model and writes `.chatsynth-meta.json` if not yet cached.
    pub fn probe_and_cache_model(&self, model: &mut LocalModelInfo) -> Result<()> {
        if !model.valid {
            return Ok(());
        }
        let tts = self.get_or_load_model(&model.id)?;
        let num_speakers = tts.num_speakers().max(1) as usize;
        let sample_rate = tts.sample_rate();
        model.num_speakers = num_speakers;
        write_sidecar_meta(
            &model.path,
            &ModelSidecarMeta {
                num_speakers,
                sample_rate,
            },
        );
        Ok(())
    }

    fn get_or_load_model(&self, model_id: &str) -> Result<Arc<OfflineTts>> {
        {
            let mut cache = self.cache.lock().unwrap();
            if let Some(pos) = cache.iter().position(|c| c.model_id == model_id) {
                let item = cache.remove(pos).unwrap();
                let tts = item.tts.clone();
                cache.push_back(item);
                return Ok(tts);
            }
        }

        let info = {
            let models = self.models.lock().unwrap();
            models
                .iter()
                .find(|m| m.id == model_id)
                .cloned()
                .ok_or_else(|| anyhow!("Локальная модель не найдена: {model_id}"))?
        };
        if !info.valid {
            bail!(
                "Модель {model_id} повреждена: {}",
                info.error_reason.as_deref().unwrap_or("неизвестная ошибка")
            );
        }

        let threads = *self.num_threads.lock().unwrap();
        let tts = Arc::new(create_offline_tts(&info, threads)?);
        let num_speakers = tts.num_speakers().max(1) as usize;
        let sample_rate = tts.sample_rate();
        write_sidecar_meta(
            &info.path,
            &ModelSidecarMeta {
                num_speakers,
                sample_rate,
            },
        );

        let mut cache = self.cache.lock().unwrap();
        if cache.len() >= MAX_CACHED_MODELS {
            cache.pop_front();
        }
        cache.push_back(CachedModel {
            model_id: model_id.to_string(),
            tts: tts.clone(),
        });
        Ok(tts)
    }

    pub fn synthesize_single_blocking(
        &self,
        voice_id: &str,
        text: &str,
        speed: f32,
    ) -> Result<AudioClip> {
        let trimmed = text.trim();
        if trimmed.is_empty() {
            bail!("Text is empty");
        }
        let (model_id, sid) = parse_local_voice_id(voice_id)?;
        let tts = self.get_or_load_model(model_id)?;

        let gen_cfg = GenerationConfig {
            sid,
            speed: speed.clamp(0.5, 2.5),
            ..Default::default()
        };
        let audio = tts
            .generate_with_config(trimmed, &gen_cfg, None::<fn(&[f32], f32) -> bool>)
            .ok_or_else(|| anyhow!("sherpa-onnx вернул пустой результат для модели {model_id}"))?;

        let samples = audio.samples().to_vec();
        let sample_rate = audio.sample_rate().max(8000) as u32;
        if samples.is_empty() {
            bail!("Локальный синтез вернул 0 сэмплов");
        }
        Ok(AudioClip {
            samples,
            sample_rate,
        })
    }

    pub fn synthesize_segments_blocking(
        &self,
        segments: &[(String, String)],
        speed: f32,
    ) -> Result<AudioClip> {
        let mut combined_samples = Vec::new();
        let mut target_sr: Option<u32> = None;

        for (idx, (voice_id, text)) in segments.iter().enumerate() {
            if text.trim().is_empty() {
                continue;
            }
            let clip = self.synthesize_single_blocking(voice_id, text, speed)?;
            let sr = *target_sr.get_or_insert(clip.sample_rate);
            let resampled = resample_mono(&clip.samples, clip.sample_rate, sr);
            if idx > 0 && !combined_samples.is_empty() {
                let gap = (sr as usize * 80) / 1000;
                combined_samples.resize(combined_samples.len() + gap, 0.0);
            }
            combined_samples.extend(resampled);
        }

        if combined_samples.is_empty() {
            bail!("Сегментный синтез вернул 0 сэмплов");
        }
        Ok(AudioClip {
            samples: combined_samples,
            sample_rate: target_sr.unwrap_or(22_050),
        })
    }
}

impl SpeechSynthesizer for LocalTtsEngine {
    fn synthesize<'a>(
        &'a self,
        _input: SynthesisInput,
    ) -> Pin<Box<dyn Future<Output = Result<AudioClip>> + Send + 'a>> {
        // Prefer `Arc<LocalTtsEngine>` wrapper in CombinedSynthesizer; implemented directly below.
        Box::pin(async move {
            bail!("Use Arc<LocalTtsEngine> wrapper")
        })
    }
}

/// Wrapper around `Arc<LocalTtsEngine>` that runs blocking ONNX inference on tokio's blocking pool.
pub struct AsyncLocalSynthesizer {
    pub engine: Arc<LocalTtsEngine>,
}

impl SpeechSynthesizer for AsyncLocalSynthesizer {
    fn synthesize<'a>(
        &'a self,
        input: SynthesisInput,
    ) -> Pin<Box<dyn Future<Output = Result<AudioClip>> + Send + 'a>> {
        let eng = self.engine.clone();
        Box::pin(async move {
            tokio::task::spawn_blocking(move || match input {
                SynthesisInput::Single {
                    voice_id,
                    text,
                    speed,
                    ..
                } => eng.synthesize_single_blocking(&voice_id, &text, speed),
                SynthesisInput::Segments { segments, speed } => {
                    eng.synthesize_segments_blocking(&segments, speed)
                }
            })
            .await?
        })
    }
}

fn create_offline_tts(info: &LocalModelInfo, threads: i32) -> Result<OfflineTts> {
    info!("Loading local TTS model {} ({:?})", info.id, info.kind);
    let mut model_cfg = OfflineTtsModelConfig {
        num_threads: threads,
        debug: false,
        provider: Some("cpu".to_string()),
        ..Default::default()
    };

    match info.kind {
        ModelKind::PiperVits => {
            model_cfg.vits = OfflineTtsVitsModelConfig {
                model: Some(info.onnx_path.to_string_lossy().into_owned()),
                tokens: Some(info.tokens_path.to_string_lossy().into_owned()),
                data_dir: info.data_dir.as_ref().map(|p| p.to_string_lossy().into_owned()),
                lexicon: info
                    .lexicon_path
                    .as_ref()
                    .map(|p| p.to_string_lossy().into_owned()),
                ..Default::default()
            };
        }
        ModelKind::Kokoro => {
            model_cfg.kokoro = OfflineTtsKokoroModelConfig {
                model: Some(info.onnx_path.to_string_lossy().into_owned()),
                voices: info.voices_bin.as_ref().map(|p| p.to_string_lossy().into_owned()),
                tokens: Some(info.tokens_path.to_string_lossy().into_owned()),
                data_dir: info.data_dir.as_ref().map(|p| p.to_string_lossy().into_owned()),
                lexicon: info
                    .lexicon_path
                    .as_ref()
                    .map(|p| p.to_string_lossy().into_owned()),
                ..Default::default()
            };
        }
        ModelKind::Matcha => {
            model_cfg.matcha = OfflineTtsMatchaModelConfig {
                acoustic_model: Some(info.onnx_path.to_string_lossy().into_owned()),
                vocoder: info
                    .vocoder_path
                    .as_ref()
                    .map(|p| p.to_string_lossy().into_owned()),
                tokens: Some(info.tokens_path.to_string_lossy().into_owned()),
                data_dir: info.data_dir.as_ref().map(|p| p.to_string_lossy().into_owned()),
                lexicon: info
                    .lexicon_path
                    .as_ref()
                    .map(|p| p.to_string_lossy().into_owned()),
                ..Default::default()
            };
        }
    }

    let cfg = OfflineTtsConfig {
        model: model_cfg,
        max_num_sentences: 1,
        ..Default::default()
    };

    OfflineTts::create(&cfg).ok_or_else(|| {
        anyhow!(
            "Не удалось инициализировать модель {} в sherpa-onnx",
            info.id
        )
    })
}
