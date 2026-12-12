use crate::config::EngineKind;
use crate::tts::AudioClip;
use crate::voice::{TextLang, VoiceOption};
use anyhow::{Context, Result, anyhow, bail};
use futures_util::{SinkExt, StreamExt};
use ogg::PacketReader;
use rusty_opus::OpusDecoder;
use serde::Serialize;
use std::io::Cursor;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Semaphore;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::HeaderValue;
use tracing::{debug, warn};
use uuid::Uuid;

const DEFAULT_AUTH_TOKEN: &str = "14e2f152-e03a-439d-9abe-f470c27db24e";
const SPEECHKIT_VERSION: &str = "4.15.0";
const WS_ENDPOINT: &str = "wss://uniproxy.alice.yandex.net/uni.ws";
const OS_VERSION: &str = "10.0.22631";
const OPUS_SAMPLE_RATE: u32 = 48_000;
const MAX_OPUS_FRAME_SAMPLES: usize = 5760; // 120 ms at 48 kHz

pub const YANDEX_VOICES: &[(&str, &str)] = &[
    ("shitova.us", "Алиса (Татьяна Шитова)"),
    ("jane", "Джейн"),
    ("oksana", "Оксана"),
    ("alyss", "Алисса"),
    ("omazh", "Омаж"),
    ("ermil", "Ермил"),
    ("zahar", "Захар"),
    ("kolya", "Коля"),
    ("kostya", "Костя"),
    ("valtz", "Вальц"),
    ("sasha", "Саша"),
    ("krosh", "Крош (Смешарики)"),
    ("robot", "Робот"),
];

pub const YANDEX_EMOTIONS: &[(&str, &str)] = &[
    ("neutral", "Нейтральная"),
    ("good", "Добрая"),
    ("evil", "Злая"),
];

pub fn yandex_voice_options() -> Vec<VoiceOption> {
    YANDEX_VOICES
        .iter()
        .map(|&(id, label)| VoiceOption {
            id: id.to_string(),
            label: label.to_string(),
            engine: EngineKind::Yandex,
            lang_hint: Some(TextLang::Ru),
        })
        .collect()
}

pub fn yandex_voice_label(id: &str) -> &str {
    YANDEX_VOICES
        .iter()
        .find(|&&(vid, _)| vid == id)
        .map(|&(_, label)| label)
        .unwrap_or(id)
}

#[derive(Clone)]
pub struct YandexTtsClient {
    auth_token: String,
    device_uuid: String,
    concurrency: Arc<Semaphore>,
}

impl Default for YandexTtsClient {
    fn default() -> Self {
        Self::new()
    }
}

impl YandexTtsClient {
    pub fn new() -> Self {
        Self {
            auth_token: DEFAULT_AUTH_TOKEN.to_string(),
            device_uuid: Uuid::new_v4().to_string(),
            concurrency: Arc::new(Semaphore::new(2)),
        }
    }

    pub async fn speak(
        &self,
        text: &str,
        voice: &str,
        speed: f32,
        emotion: &str,
    ) -> Result<AudioClip> {
        let trimmed = text.trim();
        if trimmed.is_empty() {
            bail!("Text is empty");
        }
        let voice = if voice.is_empty() { "shitova.us" } else { voice };
        let emotion = if emotion.is_empty() { "neutral" } else { emotion };

        let _permit = self
            .concurrency
            .acquire()
            .await
            .context("Yandex TTS semaphore closed")?;

        let mut last_err = None;
        for attempt in 0..2 {
            match tokio::time::timeout(
                Duration::from_secs(12),
                self.speak_once(trimmed, voice, speed, emotion),
            )
            .await
            {
                Ok(Ok(clip)) => return Ok(clip),
                Ok(Err(err)) => {
                    warn!("Yandex TTS attempt {} failed: {err}", attempt + 1);
                    last_err = Some(err);
                }
                Err(_) => {
                    warn!("Yandex TTS attempt {} timed out", attempt + 1);
                    last_err = Some(anyhow!("Yandex TTS timeout (12s)"));
                }
            }
        }
        Err(last_err.unwrap_or_else(|| anyhow!("Yandex TTS failed")))
    }

    async fn speak_once(
        &self,
        text: &str,
        voice: &str,
        speed: f32,
        emotion: &str,
    ) -> Result<AudioClip> {
        let ogg_bytes = self.fetch_ogg_opus(text, voice, speed, emotion).await?;
        decode_ogg_opus(&ogg_bytes)
    }

    pub async fn fetch_ogg_opus(
        &self,
        text: &str,
        voice: &str,
        speed: f32,
        emotion: &str,
    ) -> Result<Vec<u8>> {
        let ssid = Uuid::new_v4().to_string();
        let mut req = WS_ENDPOINT.into_client_request()?;
        let h = req.headers_mut();
        h.insert("User-Agent", HeaderValue::from_static("WebSocket++/0.8.2"));
        h.insert("X-UPRX-APP-ID", HeaderValue::from_static("YaBro"));
        h.insert("X-UPRX-APP-VERSION", HeaderValue::from_static("Windows"));
        h.insert(
            "X-UPRX-AUTH-TOKEN",
            HeaderValue::from_str(&self.auth_token)?,
        );
        h.insert("X-UPRX-OS-VERSION", HeaderValue::from_static(OS_VERSION));
        h.insert("X-UPRX-PLATFORM", HeaderValue::from_static("Windows"));
        h.insert(
            "X-UPRX-SPEECHKIT-VERSION",
            HeaderValue::from_static(SPEECHKIT_VERSION),
        );
        h.insert("X-UPRX-SSID", HeaderValue::from_str(&ssid)?);
        h.insert("X-UPRX-UUID", HeaderValue::from_str(&self.device_uuid)?);

        let (mut ws, _) = connect_async(req)
            .await
            .context("Failed to connect to Yandex TTS WebSocket")?;

        let sync_msg = build_sync_state(&self.auth_token, &self.device_uuid, voice, speed, emotion);
        ws.send(Message::Text(sync_msg.into()))
            .await
            .context("Failed to send SynchronizeState")?;

        // Wait for SynchronizeStateResponse
        loop {
            match ws.next().await {
                Some(Ok(Message::Text(txt))) => {
                    if txt.contains("SynchronizeStateResponse") {
                        break;
                    }
                }
                Some(Ok(Message::Close(_))) | None => {
                    bail!("Connection closed while waiting for SynchronizeStateResponse");
                }
                Some(Err(err)) => {
                    return Err(err).context("Read error while waiting for SynchronizeStateResponse");
                }
                _ => {}
            }
        }

        let gen_msg = build_tts_generate(text, voice, emotion);
        ws.send(Message::Text(gen_msg.into()))
            .await
            .context("Failed to send TTS.Generate")?;

        let mut audio_chunks = Vec::with_capacity(64 * 1024);
        while let Some(frame) = ws.next().await {
            match frame {
                Ok(Message::Binary(data)) => {
                    // Uniproxy prefixes each binary audio frame with a 4-byte stream header.
                    if data.len() > 4 {
                        audio_chunks.extend_from_slice(&data[4..]);
                    }
                }
                Ok(Message::Text(txt)) => {
                    if txt.contains("streamcontrol") {
                        let fin_msg = build_speech_finished();
                        let _ = ws.send(Message::Text(fin_msg.into())).await;
                        break;
                    }
                }
                Ok(Message::Close(_)) => break,
                Err(err) => {
                    if audio_chunks.is_empty() {
                        return Err(err).context("Error reading Yandex audio chunks");
                    }
                    break;
                }
                _ => {}
            }
        }

        let _ = ws.close(None).await;
        if audio_chunks.is_empty() {
            bail!("No audio data received from Yandex TTS");
        }
        debug!(
            "Yandex TTS generated {} Ogg/Opus bytes for voice={voice}",
            audio_chunks.len()
        );
        Ok(audio_chunks)
    }
}

/// Decodes an Ogg/Opus container into mono 48 kHz `AudioClip`.
pub fn decode_ogg_opus(bytes: &[u8]) -> Result<AudioClip> {
    let mut reader = PacketReader::new(Cursor::new(bytes));
    let mut channels: Option<usize> = None;
    let mut pre_skip: usize = 0;
    let mut decoder: Option<OpusDecoder> = None;
    let mut all_mono = Vec::new();
    let mut packet_buf = Vec::new();

    while let Some(pkt) = reader.read_packet().context("Failed reading Ogg packet")? {
        let data = &pkt.data;
        if data.starts_with(b"OpusHead") {
            if data.len() < 19 {
                bail!("Invalid OpusHead packet");
            }
            let ch = (data[9] as usize).clamp(1, 2);
            pre_skip = u16::from_le_bytes([data[10], data[11]]) as usize;
            channels = Some(ch);
            decoder = Some(
                OpusDecoder::new(OPUS_SAMPLE_RATE as i32, ch)
                    .map_err(|e| anyhow!("OpusDecoder init error: {e:?}"))?,
            );
            continue;
        }
        if data.starts_with(b"OpusTags") {
            continue;
        }

        let ch = channels.unwrap_or(1);
        let dec = match decoder.as_mut() {
            Some(d) => d,
            None => {
                let d = OpusDecoder::new(OPUS_SAMPLE_RATE as i32, ch)
                    .map_err(|e| anyhow!("OpusDecoder fallback init error: {e:?}"))?;
                decoder.insert(d)
            }
        };

        packet_buf.resize(MAX_OPUS_FRAME_SAMPLES * ch, 0.0);
        let decoded_per_ch = dec
            .decode(data, MAX_OPUS_FRAME_SAMPLES, &mut packet_buf)
            .map_err(|e| anyhow!("Opus decode error: {e:?}"))?;

        if ch == 1 {
            all_mono.extend_from_slice(&packet_buf[..decoded_per_ch]);
        } else {
            for i in 0..decoded_per_ch {
                let l = packet_buf[i * 2];
                let r = packet_buf[i * 2 + 1];
                all_mono.push((l + r) * 0.5);
            }
        }
    }

    if pre_skip > 0 && pre_skip < all_mono.len() {
        all_mono.drain(..pre_skip);
    }

    if all_mono.is_empty() {
        bail!("Decoded Ogg/Opus stream produced 0 samples");
    }

    Ok(AudioClip {
        samples: all_mono,
        sample_rate: OPUS_SAMPLE_RATE,
    })
}

#[derive(Serialize)]
struct EventHeader {
    #[serde(rename = "messageId")]
    message_id: String,
    name: &'static str,
    namespace: &'static str,
}

#[derive(Serialize)]
struct EventOuter<T> {
    event: EventInner<T>,
}

#[derive(Serialize)]
struct EventInner<T> {
    header: EventHeader,
    payload: T,
}

#[derive(Serialize)]
struct SyncStatePayload<'a> {
    accept_invalid_auth: bool,
    auth_token: &'a str,
    device: &'static str,
    device_manufacturer: &'static str,
    device_model: &'static str,
    device_revision: &'static str,
    emotion: &'a str,
    network_type: &'static str,
    oauth_token: &'static str,
    platform_info: &'static str,
    speechkit_version: &'static str,
    speed: String,
    uuid: &'a str,
    voice: &'a str,
    yandexuid: &'static str,
    vins: SyncStateVins<'a>,
}

#[derive(Serialize)]
struct SyncStateVins<'a> {
    application: SyncStateApp<'a>,
}

#[derive(Serialize)]
struct SyncStateApp<'a> {
    app_id: &'static str,
    app_version: &'static str,
    device_manufacturer: &'static str,
    device_model: &'static str,
    device_revision: &'static str,
    os_version: &'static str,
    platform: &'static str,
    uuid: &'a str,
}

#[derive(Serialize)]
struct TtsGeneratePayload<'a> {
    emotion: &'a str,
    format: &'static str,
    lang: &'static str,
    oauth_token: &'static str,
    quality: &'static str,
    text: &'a str,
    voice: &'a str,
}

#[derive(Serialize)]
struct EmptyPayload {}

pub fn build_sync_state(
    auth_token: &str,
    device_uuid: &str,
    voice: &str,
    speed: f32,
    emotion: &str,
) -> String {
    let speed_str = format!("{:.2}", speed.clamp(0.5, 2.5));
    let evt = EventOuter {
        event: EventInner {
            header: EventHeader {
                message_id: Uuid::new_v4().to_string(),
                name: "SynchronizeState",
                namespace: "System",
            },
            payload: SyncStatePayload {
                accept_invalid_auth: true,
                auth_token,
                device: " ",
                device_manufacturer: "",
                device_model: "",
                device_revision: "",
                emotion,
                network_type: "",
                oauth_token: "",
                platform_info: "Windows",
                speechkit_version: SPEECHKIT_VERSION,
                speed: speed_str,
                uuid: device_uuid,
                voice,
                yandexuid: "",
                vins: SyncStateVins {
                    application: SyncStateApp {
                        app_id: "YaBro",
                        app_version: "Windows",
                        device_manufacturer: "",
                        device_model: "",
                        device_revision: "",
                        os_version: OS_VERSION,
                        platform: "Windows",
                        uuid: device_uuid,
                    },
                },
            },
        },
    };
    serde_json::to_string(&evt).expect("sync_state serialization cannot fail")
}

pub fn build_tts_generate(text: &str, voice: &str, emotion: &str) -> String {
    let evt = EventOuter {
        event: EventInner {
            header: EventHeader {
                message_id: Uuid::new_v4().to_string(),
                name: "Generate",
                namespace: "TTS",
            },
            payload: TtsGeneratePayload {
                emotion,
                format: "audio/opus",
                lang: "ru-RU",
                oauth_token: "",
                quality: "UltraHigh",
                text,
                voice,
            },
        },
    };
    serde_json::to_string(&evt).expect("tts_generate serialization cannot fail")
}

pub fn build_speech_finished() -> String {
    let evt = EventOuter {
        event: EventInner {
            header: EventHeader {
                message_id: Uuid::new_v4().to_string(),
                name: "SpeechFinished",
                namespace: "TTS",
            },
            payload: EmptyPayload {},
        },
    };
    serde_json::to_string(&evt).expect("speech_finished serialization cannot fail")
}

/// Strips the 4-byte uniproxy header from a binary WebSocket chunk.
pub fn extract_binary_audio_payload(frame: &[u8]) -> &[u8] {
    if frame.len() > 4 { &frame[4..] } else { &[] }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ogg::{PacketWriteEndInfo, PacketWriter};
    use rusty_opus::{Application, OpusEncoder};

    #[test]
    fn protocol_json_builders_match_yandex_schema() {
        let sync: serde_json::Value =
            serde_json::from_str(&build_sync_state("tok", "dev-1", "krosh", 1.25, "good")).unwrap();
        assert_eq!(sync["event"]["header"]["name"], "SynchronizeState");
        assert_eq!(sync["event"]["header"]["namespace"], "System");
        assert_eq!(sync["event"]["payload"]["voice"], "krosh");
        assert_eq!(sync["event"]["payload"]["speed"], "1.25");
        assert_eq!(sync["event"]["payload"]["emotion"], "good");

        let gen_v: serde_json::Value =
            serde_json::from_str(&build_tts_generate("Привет мир", "ermil", "neutral")).unwrap();
        assert_eq!(gen_v["event"]["header"]["name"], "Generate");
        assert_eq!(gen_v["event"]["header"]["namespace"], "TTS");
        assert_eq!(gen_v["event"]["payload"]["format"], "audio/opus");
        assert_eq!(gen_v["event"]["payload"]["text"], "Привет мир");

        let fin: serde_json::Value = serde_json::from_str(&build_speech_finished()).unwrap();
        assert_eq!(fin["event"]["header"]["name"], "SpeechFinished");
    }

    #[test]
    fn binary_header_stripping_skips_4_bytes() {
        assert_eq!(extract_binary_audio_payload(&[0, 0, 0, 1, 0x4f, 0x67]), &[0x4f, 0x67]);
        assert!(extract_binary_audio_payload(&[1, 2, 3, 4]).is_empty());
    }

    #[test]
    fn ogg_opus_roundtrip_decodes_sine_wave() {
        let sr = 48_000;
        let frame = 960; // 20ms
        let mut encoder = OpusEncoder::new(sr, 1, Application::Voip).unwrap();
        let mut raw_ogg = Vec::new();
        {
            let mut pw = PacketWriter::new(&mut raw_ogg);
            let serial = 42u32;

            // OpusHead (19 bytes)
            let mut head = Vec::with_capacity(19);
            head.extend_from_slice(b"OpusHead");
            head.push(1); // version
            head.push(1); // channels
            head.extend_from_slice(&0u16.to_le_bytes()); // pre-skip
            head.extend_from_slice(&(sr as u32).to_le_bytes()); // sample rate
            head.extend_from_slice(&0i16.to_le_bytes()); // output gain
            head.push(0); // mapping family
            pw.write_packet(head, serial, PacketWriteEndInfo::EndPage, 0)
                .unwrap();

            // OpusTags
            let mut tags = Vec::new();
            tags.extend_from_slice(b"OpusTags");
            tags.extend_from_slice(&4u32.to_le_bytes());
            tags.extend_from_slice(b"test");
            tags.extend_from_slice(&0u32.to_le_bytes());
            pw.write_packet(tags, serial, PacketWriteEndInfo::EndPage, 0)
                .unwrap();

            // 5 frames of 440Hz sine wave
            let mut pkt = [0u8; 1500];
            for idx in 0..5 {
                let pcm: Vec<f32> = (0..frame)
                    .map(|i| {
                        let t = (idx * frame + i) as f32 / sr as f32;
                        (2.0 * std::f32::consts::PI * 440.0 * t).sin() * 0.4
                    })
                    .collect();
                let len = encoder.encode(&pcm, frame, &mut pkt).unwrap();
                let end = if idx == 4 {
                    PacketWriteEndInfo::EndStream
                } else {
                    PacketWriteEndInfo::NormalPacket
                };
                pw.write_packet(pkt[..len].to_vec(), serial, end, ((idx + 1) * frame) as u64)
                    .unwrap();
            }
        }

        let clip = decode_ogg_opus(&raw_ogg).expect("should decode generated ogg/opus");
        assert_eq!(clip.sample_rate, 48_000);
        assert_eq!(clip.samples.len(), 5 * 960);
        assert!(clip.rms() > 0.1, "decoded sine RMS too low: {}", clip.rms());
    }
}
