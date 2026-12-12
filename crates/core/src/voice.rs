use crate::config::{EngineKind, LocalConfig, VoiceMode, YandexConfig};
use rand::seq::IndexedRandom;
use std::collections::HashMap;
use xxhash_rust::xxh3::xxh3_64;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TextLang {
    Ru,
    En,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TextSegment {
    pub text: String,
    pub lang: TextLang,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VoiceOption {
    pub id: String,
    pub label: String,
    pub engine: EngineKind,
    pub lang_hint: Option<TextLang>,
}

/// Picks a voice ID using Rendezvous (Highest Random Weight) hashing.
/// Adding or removing a voice only reassigns roughly 1/N chatters.
pub fn pick_rendezvous_voice<'a>(login: &str, pool: &'a [String]) -> Option<&'a String> {
    if pool.is_empty() {
        return None;
    }
    let key = login.trim().to_lowercase();
    pool.iter().max_by(|a, b| {
        let score_a = rendezvous_score(&key, a);
        let score_b = rendezvous_score(&key, b);
        score_a.cmp(&score_b).then_with(|| a.cmp(b))
    })
}

fn rendezvous_score(login: &str, voice_id: &str) -> u64 {
    let mut buf = Vec::with_capacity(login.len() + 1 + voice_id.len());
    buf.extend_from_slice(login.as_bytes());
    buf.push(0x1f);
    buf.extend_from_slice(voice_id.as_bytes());
    xxh3_64(&buf)
}

pub fn select_yandex_voice(
    login: &str,
    mode: VoiceMode,
    cfg: &YandexConfig,
    all_voices: &[VoiceOption],
) -> Option<String> {
    let pool: Vec<String> = all_voices
        .iter()
        .filter(|v| !cfg.disabled_voices.contains(&v.id))
        .map(|v| v.id.clone())
        .collect();
    let fallback = all_voices.first().map(|v| v.id.clone());

    select_from_pool(login, mode, &cfg.single_voice, &cfg.overrides, &pool, fallback)
}

pub fn select_local_voice(
    login: &str,
    mode: VoiceMode,
    cfg: &LocalConfig,
    all_voices: &[VoiceOption],
    lang: Option<TextLang>,
) -> Option<String> {
    let pool: Vec<String> = all_voices
        .iter()
        .filter(|v| !cfg.disabled_voices.contains(&v.id))
        .filter(|v| match (lang, v.lang_hint) {
            (Some(target), Some(hint)) => hint == target,
            (Some(_), None) => true,
            (None, _) => true,
        })
        .map(|v| v.id.clone())
        .collect();

    // Fall back to full non-disabled pool if no language-matching voice is installed.
    let effective_pool = if pool.is_empty() {
        all_voices
            .iter()
            .filter(|v| !cfg.disabled_voices.contains(&v.id))
            .map(|v| v.id.clone())
            .collect()
    } else {
        pool
    };

    let (single, overrides) = match lang {
        Some(TextLang::Ru) if cfg.dual_language => (&cfg.ru_single_voice, &cfg.ru_overrides),
        Some(TextLang::En) if cfg.dual_language => (&cfg.en_single_voice, &cfg.en_overrides),
        _ => (&cfg.single_voice, &cfg.overrides),
    };

    let fallback = effective_pool
        .first()
        .cloned()
        .or_else(|| all_voices.first().map(|v| v.id.clone()));

    select_from_pool(login, mode, single, overrides, &effective_pool, fallback)
}

fn select_from_pool(
    login: &str,
    mode: VoiceMode,
    single_voice: &str,
    overrides: &HashMap<String, String>,
    pool: &[String],
    fallback: Option<String>,
) -> Option<String> {
    let key = login.trim().to_lowercase();
    match mode {
        VoiceMode::Single => {
            if !single_voice.is_empty() {
                Some(single_voice.to_string())
            } else {
                pool.first().cloned().or(fallback)
            }
        }
        VoiceMode::Hash => {
            if let Some(ov) = overrides.get(&key)
                && !ov.is_empty()
            {
                return Some(ov.clone());
            }
            pick_rendezvous_voice(&key, pool).cloned().or(fallback)
        }
        VoiceMode::Random => {
            let mut rng = rand::rng();
            pool.choose(&mut rng).cloned().or(fallback)
        }
    }
}

/// Splits mixed Russian/English text into contiguous language segments.
/// Neutral tokens (numbers, punctuation, spaces) stay attached to the active segment.
pub fn split_language_segments(text: &str) -> Vec<TextSegment> {
    let mut segments: Vec<TextSegment> = Vec::new();
    let mut current_lang: Option<TextLang> = None;
    let mut buf = String::new();

    for token in text.split_inclusive(char::is_whitespace) {
        let detected = detect_token_lang(token);
        match (current_lang, detected) {
            (None, Some(lang)) => {
                current_lang = Some(lang);
                buf.push_str(token);
            }
            (None, None) => {
                buf.push_str(token);
            }
            (Some(cur), Some(lang)) if cur == lang => {
                buf.push_str(token);
            }
            (Some(cur), Some(new_lang)) => {
                let trimmed = buf.trim().to_string();
                if !trimmed.is_empty() {
                    segments.push(TextSegment {
                        text: trimmed,
                        lang: cur,
                    });
                }
                buf.clear();
                buf.push_str(token);
                current_lang = Some(new_lang);
            }
            (Some(_), None) => {
                buf.push_str(token);
            }
        }
    }

    let trimmed = buf.trim().to_string();
    if !trimmed.is_empty() {
        segments.push(TextSegment {
            text: trimmed,
            lang: current_lang.unwrap_or(TextLang::Ru),
        });
    }
    segments
}

fn detect_token_lang(token: &str) -> Option<TextLang> {
    let mut cyr = 0usize;
    let mut lat = 0usize;
    for ch in token.chars() {
        if ('\u{0400}'..='\u{04FF}').contains(&ch) {
            cyr += 1;
        } else if ch.is_ascii_alphabetic() {
            lat += 1;
        }
    }
    if cyr == 0 && lat == 0 {
        None
    } else if lat > cyr {
        Some(TextLang::En)
    } else {
        Some(TextLang::Ru)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rendezvous_hash_is_deterministic_and_minimal_disruption() {
        let base_pool: Vec<String> = (0..10).map(|i| format!("voice_{i}")).collect();
        let mut extended_pool = base_pool.clone();
        extended_pool.push("voice_10".to_string());

        let mut moved = 0usize;
        let total = 500usize;
        for i in 0..total {
            let user = format!("chatter_{i}");
            let v1 = pick_rendezvous_voice(&user, &base_pool).unwrap();
            let v1_again = pick_rendezvous_voice(&user, &base_pool).unwrap();
            assert_eq!(v1, v1_again);
            let v2 = pick_rendezvous_voice(&user, &extended_pool).unwrap();
            if v1 != v2 {
                moved += 1;
            }
        }
        // Ideal fraction moved is 1/11 (~45 of 500); allow comfortable statistical margin.
        assert!(moved > 15 && moved < 90, "moved={moved} out of {total}");
    }

    #[test]
    fn hash_mode_respects_manual_override() {
        let voices = vec![
            VoiceOption {
                id: "ermil".into(),
                label: "Ермил".into(),
                engine: EngineKind::Yandex,
                lang_hint: Some(TextLang::Ru),
            },
            VoiceOption {
                id: "jane".into(),
                label: "Джейн".into(),
                engine: EngineKind::Yandex,
                lang_hint: Some(TextLang::Ru),
            },
        ];
        let mut cfg = YandexConfig::default();
        cfg.overrides.insert("sewsnek".into(), "jane".into());
        let picked = select_yandex_voice("Sewsnek", VoiceMode::Hash, &cfg, &voices);
        assert_eq!(picked.as_deref(), Some("jane"));
    }

    #[test]
    fn language_segmentation_splits_ru_and_en() {
        let segs = split_language_segments("Привет world how are дела сегодня 123");
        assert_eq!(
            segs,
            vec![
                TextSegment {
                    text: "Привет".into(),
                    lang: TextLang::Ru
                },
                TextSegment {
                    text: "world how are".into(),
                    lang: TextLang::En
                },
                TextSegment {
                    text: "дела сегодня 123".into(),
                    lang: TextLang::Ru
                },
            ]
        );
    }
}
