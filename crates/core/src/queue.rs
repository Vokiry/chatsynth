use crate::audio::play_clip_blocking;
use crate::config::{AppConfig, AudioConfig, EngineKind, QueueOverflow};
use crate::emotes::fetch_third_party_emotes;
use crate::moderation::{FilterReason, ModerationOutcome, ModerationPipeline};
use crate::tts::AudioClip;
use crate::tts::yandex::{YandexTtsClient, yandex_voice_label, yandex_voice_options};
use crate::twitch::{ChatBadges, ChatMessage, TwitchEvent};
use crate::twitch_eventsub::ChannelPointRedemption;
use crate::twitch_oauth::RedemptionStatus;
use crate::voice::{
    TextLang, VoiceOption, select_local_voice, select_yandex_voice, split_language_segments,
};
use anyhow::Result;
use std::collections::{HashSet, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use tokio::task::{AbortHandle, JoinHandle};
use tracing::info;

#[derive(Debug, Clone)]
pub enum SynthesisInput {
    Single {
        engine: EngineKind,
        voice_id: String,
        text: String,
        speed: f32,
        emotion: String,
    },
    Segments {
        segments: Vec<(String, String)>, // (voice_id, text)
        speed: f32,
    },
}

pub trait SpeechSynthesizer: Send + Sync + 'static {
    fn synthesize<'a>(
        &'a self,
        input: SynthesisInput,
    ) -> Pin<Box<dyn Future<Output = Result<AudioClip>> + Send + 'a>>;
}

pub trait AudioSink: Send + Sync + 'static {
    fn play<'a>(
        &'a self,
        clip: AudioClip,
        audio_cfg: AudioConfig,
        cancel: Arc<AtomicBool>,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>>;
}

pub struct CpalAudioSink;

impl AudioSink for CpalAudioSink {
    fn play<'a>(
        &'a self,
        clip: AudioClip,
        audio_cfg: AudioConfig,
        cancel: Arc<AtomicBool>,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>> {
        Box::pin(async move {
            tokio::task::spawn_blocking(move || {
                let mon_vol = if audio_cfg.monitor_enabled {
                    Some(audio_cfg.monitor_volume)
                } else {
                    None
                };
                play_clip_blocking(
                    &clip,
                    audio_cfg.output_device.as_deref(),
                    audio_cfg.monitor_device.as_deref(),
                    audio_cfg.volume,
                    mon_vol,
                    &cancel,
                )
            })
            .await?
        })
    }
}

/// Default synthesizer supporting Yandex TTS (and local TTS once registered).
pub struct CombinedSynthesizer {
    yandex: YandexTtsClient,
    local: Option<Arc<dyn SpeechSynthesizer>>,
}

impl CombinedSynthesizer {
    pub fn new(yandex: YandexTtsClient, local: Option<Arc<dyn SpeechSynthesizer>>) -> Self {
        Self { yandex, local }
    }
}

impl SpeechSynthesizer for CombinedSynthesizer {
    fn synthesize<'a>(
        &'a self,
        input: SynthesisInput,
    ) -> Pin<Box<dyn Future<Output = Result<AudioClip>> + Send + 'a>> {
        Box::pin(async move {
            match input {
                SynthesisInput::Single {
                    engine: EngineKind::Yandex,
                    voice_id,
                    text,
                    speed,
                    emotion,
                } => self.yandex.speak(&text, &voice_id, speed, &emotion).await,
                SynthesisInput::Single {
                    engine: EngineKind::Local,
                    voice_id,
                    text,
                    speed,
                    emotion,
                } => {
                    let local = self.local.as_ref().ok_or_else(|| {
                        anyhow::anyhow!("Локальный движок синтеза не инициализирован")
                    })?;
                    local
                        .synthesize(SynthesisInput::Single {
                            engine: EngineKind::Local,
                            voice_id,
                            text,
                            speed,
                            emotion,
                        })
                        .await
                }
                SynthesisInput::Segments { segments, speed } => {
                    let local = self.local.as_ref().ok_or_else(|| {
                        anyhow::anyhow!("Локальный движок синтеза не инициализирован")
                    })?;
                    local
                        .synthesize(SynthesisInput::Segments { segments, speed })
                        .await
                }
            }
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FeedStatus {
    Queued,
    Speaking,
    Spoken,
    Filtered(String),
    Cancelled,
    Error(String),
}

#[derive(Debug, Clone)]
pub struct FeedItem {
    pub msg_id: String,
    pub user_login: String,
    pub display_name: String,
    pub text: String,
    pub voice_label: String,
    pub voice_id: String,
    pub status: FeedStatus,
    pub reward_id: Option<String>,
}

#[derive(Debug, Clone)]
pub struct NowSpeakingInfo {
    pub msg_id: String,
    pub user_login: String,
    pub display_name: String,
    pub text: String,
    pub voice_label: String,
}

#[derive(Debug, Clone)]
pub enum OrchestratorCommand {
    UpdateConfig(Box<AppConfig>),
    SetLocalVoices(Vec<VoiceOption>),
    Skip,
    SetPaused(bool),
    TogglePause,
    ClearQueue,
    Panic,
    SetCaptureNextReward(bool),
    SetEventSubState {
        active: bool,
        broadcaster_login: String,
    },
    SetManageableRewards(HashSet<String>),
    RedemptionReceived(ChannelPointRedemption),
    SpeakPreview {
        text: String,
        voice_id: String,
        engine: EngineKind,
    },
    PlayTestTone,
}

#[derive(Debug, Clone)]
pub enum OrchestratorEvent {
    TwitchStatus {
        connected: bool,
        channel: String,
        detail: String,
    },
    FeedAdd(FeedItem),
    FeedUpdateStatus {
        msg_id: String,
        status: FeedStatus,
    },
    NowSpeaking(Option<NowSpeakingInfo>),
    QueueSize(usize),
    PausedChanged(bool),
    RewardCaptured {
        reward_id: String,
        user: String,
        preview: String,
    },
    UpdateRedemption {
        reward_id: String,
        redemption_id: String,
        status: RedemptionStatus,
    },
    Notice(String),
    Error(String),
}

#[derive(Debug, Clone)]
struct RedemptionMeta {
    reward_id: String,
    redemption_id: String,
}

struct QueuedItem {
    msg_id: String,
    user_login: String,
    display_name: String,
    cleaned_text: String,
    voice_label: String,
    ready_at: Instant,
    synth_input: SynthesisInput,
    prefetch: Option<PrefetchSlot>,
    redemption: Option<RedemptionMeta>,
}

struct PrefetchSlot {
    abort: AbortHandle,
    rx: tokio::sync::oneshot::Receiver<Result<AudioClip>>,
}

struct ActivePlayback {
    msg_id: String,
    user_login: String,
    cancel: Arc<AtomicBool>,
    abort: AbortHandle,
    redemption: Option<RedemptionMeta>,
}

struct PlaybackDone {
    msg_id: String,
    err: Option<String>,
    was_cancelled: bool,
}

pub async fn run_orchestrator(
    mut cfg: AppConfig,
    local_voices_init: Vec<VoiceOption>,
    synth: Arc<dyn SpeechSynthesizer>,
    sink: Arc<dyn AudioSink>,
    mut cmd_rx: mpsc::UnboundedReceiver<OrchestratorCommand>,
    mut twitch_rx: mpsc::UnboundedReceiver<TwitchEvent>,
    ui_tx: mpsc::UnboundedSender<OrchestratorEvent>,
) {
    let mut pipeline = ModerationPipeline::new(&cfg.moderation.banned_words);
    let mut local_voices = local_voices_init;
    let yandex_voices = yandex_voice_options();
    let mut third_party_emotes: HashSet<String> = HashSet::new();
    let mut pending: VecDeque<QueuedItem> = VecDeque::new();
    let mut ready: VecDeque<QueuedItem> = VecDeque::new();
    let mut paused = false;
    let mut capture_next_reward = false;
    let mut eventsub_active = false;
    let mut eventsub_broadcaster = String::new();
    let mut manageable_rewards: HashSet<String> = HashSet::new();
    let mut active: Option<ActivePlayback> = None;

    let (done_tx, mut done_rx) = mpsc::unbounded_channel::<PlaybackDone>();
    let (emotes_tx, mut emotes_rx) = mpsc::unbounded_channel::<HashSet<String>>();
    let mut tick = tokio::time::interval(Duration::from_millis(100));
    let mut seq_counter = 0u64;

    loop {
        tokio::select! {
            _ = tick.tick() => {
                let now = Instant::now();
                while let Some(front) = pending.front() {
                    if now >= front.ready_at {
                        if let Some(item) = pending.pop_front() {
                            push_ready(&mut ready, item, &cfg.moderation, &ui_tx);
                        }
                    } else {
                        break;
                    }
                }
            }
            Some(new_emotes) = emotes_rx.recv() => {
                third_party_emotes = new_emotes;
            }
            Some(done) = done_rx.recv() => {
                if active.as_ref().is_some_and(|a| a.msg_id == done.msg_id) {
                    let finished = active.take();
                    let _ = ui_tx.send(OrchestratorEvent::NowSpeaking(None));
                    let (status, redemp_status) = if done.was_cancelled {
                        (FeedStatus::Cancelled, RedemptionStatus::Canceled)
                    } else if let Some(err) = done.err {
                        let _ = ui_tx.send(OrchestratorEvent::Error(err.clone()));
                        (FeedStatus::Error(err), RedemptionStatus::Canceled)
                    } else {
                        (FeedStatus::Spoken, RedemptionStatus::Fulfilled)
                    };
                    if let Some(act) = finished {
                        emit_redemption_update(act.redemption, redemp_status, &ui_tx);
                    }
                    let _ = ui_tx.send(OrchestratorEvent::FeedUpdateStatus {
                        msg_id: done.msg_id,
                        status,
                    });
                }
            }
            cmd_opt = cmd_rx.recv() => {
                let Some(cmd) = cmd_opt else {
                    if let Some(act) = active.take() {
                        act.cancel.store(true, Ordering::Relaxed);
                        act.abort.abort();
                    }
                    return;
                };
                match cmd {
                    OrchestratorCommand::UpdateConfig(new_cfg) => {
                        cfg = *new_cfg;
                    }
                    OrchestratorCommand::SetLocalVoices(voices) => {
                        local_voices = voices;
                    }
                    OrchestratorCommand::Skip => {
                        if let Some(act) = &active {
                            act.cancel.store(true, Ordering::Relaxed);
                        }
                    }
                    OrchestratorCommand::SetPaused(p) => {
                        paused = p;
                        let _ = ui_tx.send(OrchestratorEvent::PausedChanged(paused));
                    }
                    OrchestratorCommand::TogglePause => {
                        paused = !paused;
                        let _ = ui_tx.send(OrchestratorEvent::PausedChanged(paused));
                    }
                    OrchestratorCommand::ClearQueue => {
                        clear_queues(&mut pending, &mut ready, &ui_tx);
                    }
                    OrchestratorCommand::Panic => {
                        paused = true;
                        let _ = ui_tx.send(OrchestratorEvent::PausedChanged(true));
                        clear_queues(&mut pending, &mut ready, &ui_tx);
                        if let Some(act) = &active {
                            act.cancel.store(true, Ordering::Relaxed);
                        }
                        let _ = ui_tx.send(OrchestratorEvent::Notice("PANIC: звук остановлен, очередь очищена".into()));
                    }
                    OrchestratorCommand::SetCaptureNextReward(enabled) => {
                        capture_next_reward = enabled;
                    }
                    OrchestratorCommand::SetEventSubState {
                        active: es_active,
                        broadcaster_login,
                    } => {
                        eventsub_active = es_active;
                        eventsub_broadcaster = broadcaster_login.to_lowercase();
                    }
                    OrchestratorCommand::SetManageableRewards(ids) => {
                        manageable_rewards = ids;
                    }
                    OrchestratorCommand::RedemptionReceived(redemption) => {
                        if capture_next_reward {
                            capture_next_reward = false;
                            cfg.moderation.only_reward_id = Some(redemption.reward_id.clone());
                            let _ = ui_tx.send(OrchestratorEvent::RewardCaptured {
                                reward_id: redemption.reward_id.clone(),
                                user: redemption.display_name.clone(),
                                preview: if redemption.user_input.is_empty() {
                                    redemption.reward_title.clone()
                                } else {
                                    redemption.user_input.clone()
                                },
                            });
                        }

                        // If a specific reward is bound and this is a different one, do NOT
                        // auto-refund the unrelated reward — just ignore it cleanly.
                        if let Some(target_id) = cfg
                            .moderation
                            .only_reward_id
                            .as_deref()
                            .filter(|s| !s.is_empty())
                            && redemption.reward_id != target_id
                        {
                            let _ = ui_tx.send(OrchestratorEvent::FeedAdd(FeedItem {
                                msg_id: format!("redemp-{}", redemption.redemption_id),
                                user_login: redemption.user_login,
                                display_name: redemption.display_name,
                                text: if redemption.user_input.is_empty() {
                                    format!("[{}]", redemption.reward_title)
                                } else {
                                    redemption.user_input
                                },
                                voice_label: String::new(),
                                voice_id: String::new(),
                                status: FeedStatus::Filtered("другая награда".into()),
                                reward_id: Some(redemption.reward_id),
                            }));
                        } else {
                            let managed_meta = if cfg.moderation.auto_manage_redemptions
                                && manageable_rewards.contains(&redemption.reward_id)
                            {
                                Some(RedemptionMeta {
                                    reward_id: redemption.reward_id.clone(),
                                    redemption_id: redemption.redemption_id.clone(),
                                })
                            } else {
                                None
                            };

                            let is_no_input = redemption.user_input.trim().is_empty();
                            let text = if is_no_input {
                                let tpl = cfg.moderation.reward_no_input_template.trim();
                                if tpl.is_empty() {
                                    format!(
                                        "{} активировал награду {}",
                                        redemption.display_name, redemption.reward_title
                                    )
                                } else {
                                    tpl.replace("{user}", &redemption.display_name)
                                        .replace("{reward}", &redemption.reward_title)
                                }
                            } else {
                                redemption.user_input.clone()
                            };

                            let msg = ChatMessage {
                                id: format!("redemp-{}", redemption.redemption_id),
                                user_id: redemption.user_id,
                                login: redemption.user_login,
                                display_name: redemption.display_name,
                                text,
                                badges: ChatBadges::default(),
                                bits: 0,
                                is_highlighted: false,
                                is_first_msg: false,
                                custom_reward_id: Some(redemption.reward_id),
                                emote_ranges: Vec::new(),
                            };

                            let mut effective_cfg = cfg.clone();
                            if is_no_input {
                                // Template already includes the username; avoid double-prefixing.
                                effective_cfg.moderation.speak_username = false;
                            }

                            handle_chat_message(
                                msg,
                                &effective_cfg,
                                &mut pipeline,
                                &third_party_emotes,
                                &yandex_voices,
                                &local_voices,
                                &mut pending,
                                &mut ready,
                                &ui_tx,
                                managed_meta,
                            );
                        }
                    }
                    OrchestratorCommand::SpeakPreview { text, voice_id, engine } => {
                        seq_counter += 1;
                        let msg_id = format!("preview-{seq_counter}");
                        let label = resolve_voice_label(engine, &voice_id, &local_voices);
                        let (speed, emotion) = match engine {
                            EngineKind::Yandex => (cfg.yandex.speed, cfg.yandex.emotion.clone()),
                            EngineKind::Local => (cfg.local.speed, "neutral".to_string()),
                        };
                        let item = QueuedItem {
                            msg_id,
                            user_login: "preview".into(),
                            display_name: "Предпрослушивание".into(),
                            cleaned_text: text.clone(),
                            voice_label: label,
                            ready_at: Instant::now(),
                            synth_input: SynthesisInput::Single {
                                engine,
                                voice_id,
                                text,
                                speed,
                                emotion,
                            },
                            prefetch: None,
                            redemption: None,
                        };
                        ready.push_front(item);
                    }
                    OrchestratorCommand::PlayTestTone => {
                        if let Some(act) = &active {
                            act.cancel.store(true, Ordering::Relaxed);
                        }
                        let sink_c = sink.clone();
                        let audio_cfg = cfg.audio.clone();
                        let ui_c = ui_tx.clone();
                        tokio::spawn(async move {
                            let cancel = Arc::new(AtomicBool::new(false));
                            if let Err(e) = sink_c.play(crate::audio::test_tone_clip(), audio_cfg, cancel).await {
                                let _ = ui_c.send(OrchestratorEvent::Error(format!("Ошибка теста аудио: {e}")));
                            }
                        });
                    }
                }
            }
            ev_opt = twitch_rx.recv() => {
                let Some(ev) = ev_opt else {
                    return;
                };
                match ev {
                    TwitchEvent::Connected(ch) => {
                        let _ = ui_tx.send(OrchestratorEvent::TwitchStatus {
                            connected: true,
                            channel: ch,
                            detail: "Подключено к чату".into(),
                        });
                    }
                    TwitchEvent::Disconnected(reason) => {
                        let _ = ui_tx.send(OrchestratorEvent::TwitchStatus {
                            connected: false,
                            channel: cfg.channel.clone(),
                            detail: reason,
                        });
                    }
                    TwitchEvent::RoomState { room_id, .. } => {
                        let tx = emotes_tx.clone();
                        tokio::spawn(async move {
                            let set = fetch_third_party_emotes(&room_id).await;
                            let _ = tx.send(set);
                        });
                    }
                    TwitchEvent::ClearMsg { target_msg_id } => {
                        if cfg.moderation.react_clearmsg {
                            remove_by_msg_id(&mut pending, &mut ready, &target_msg_id, &ui_tx);
                            if let Some(act) = &active
                                && act.msg_id == target_msg_id
                            {
                                act.cancel.store(true, Ordering::Relaxed);
                            }
                        }
                    }
                    TwitchEvent::ClearChat { target_user_login } => {
                        if cfg.moderation.react_clearchat {
                            match target_user_login {
                                Some(login) => {
                                    remove_by_user(&mut pending, &mut ready, &login, &ui_tx);
                                    if let Some(act) = &active
                                        && act.user_login == login
                                    {
                                        act.cancel.store(true, Ordering::Relaxed);
                                    }
                                }
                                None => {
                                    clear_queues(&mut pending, &mut ready, &ui_tx);
                                    if let Some(act) = &active {
                                        act.cancel.store(true, Ordering::Relaxed);
                                    }
                                }
                            }
                        }
                    }
                    TwitchEvent::Message(mut msg) => {
                        if msg.id.is_empty() {
                            seq_counter += 1;
                            msg.id = format!("msg-{seq_counter}");
                        }

                        // Deduplicate: when EventSub is active on the current channel,
                        // Channel Points redemptions arrive via EventSub with full metadata.
                        if eventsub_active
                            && !eventsub_broadcaster.is_empty()
                            && cfg.channel.eq_ignore_ascii_case(&eventsub_broadcaster)
                            && msg.custom_reward_id.is_some()
                        {
                            continue;
                        }

                        if capture_next_reward
                            && let Some(reward_id) = &msg.custom_reward_id
                        {
                            capture_next_reward = false;
                            cfg.moderation.only_reward_id = Some(reward_id.clone());
                            let _ = ui_tx.send(OrchestratorEvent::RewardCaptured {
                                reward_id: reward_id.clone(),
                                user: msg.display_name.clone(),
                                preview: msg.text.clone(),
                            });
                        }

                        handle_chat_message(
                            msg,
                            &cfg,
                            &mut pipeline,
                            &third_party_emotes,
                            &yandex_voices,
                            &local_voices,
                            &mut pending,
                            &mut ready,
                            &ui_tx,
                            None,
                        );
                    }
                }
            }
        }

        // Start playback if idle and not paused
        if active.is_none() && !paused && let Some(item) = ready.pop_front() {
            let cancel = Arc::new(AtomicBool::new(false));
            let msg_id = item.msg_id.clone();
            let user_login = item.user_login.clone();

            let _ = ui_tx.send(OrchestratorEvent::FeedUpdateStatus {
                msg_id: msg_id.clone(),
                status: FeedStatus::Speaking,
            });
            let _ = ui_tx.send(OrchestratorEvent::NowSpeaking(Some(NowSpeakingInfo {
                msg_id: msg_id.clone(),
                user_login: user_login.clone(),
                display_name: item.display_name.clone(),
                text: item.cleaned_text.clone(),
                voice_label: item.voice_label.clone(),
            })));

            let synth_c = synth.clone();
            let sink_c = sink.clone();
            let audio_cfg = cfg.audio.clone();
            let done_tx_c = done_tx.clone();
            let cancel_c = cancel.clone();
            let msg_id_c = msg_id.clone();

            let handle: JoinHandle<()> = tokio::spawn(async move {
                let clip_res = match item.prefetch {
                    Some(slot) => match slot.rx.await {
                        Ok(res) => res,
                        Err(_) => synth_c.synthesize(item.synth_input).await,
                    },
                    None => synth_c.synthesize(item.synth_input).await,
                };
                if cancel_c.load(Ordering::Relaxed) {
                    let _ = done_tx_c.send(PlaybackDone {
                        msg_id: msg_id_c,
                        err: None,
                        was_cancelled: true,
                    });
                    return;
                }
                let res = match clip_res {
                    Ok(clip) => sink_c.play(clip, audio_cfg, cancel_c.clone()).await,
                    Err(e) => Err(e),
                };
                let was_cancelled = cancel_c.load(Ordering::Relaxed);
                let _ = done_tx_c.send(PlaybackDone {
                    msg_id: msg_id_c,
                    err: res.err().map(|e| e.to_string()),
                    was_cancelled,
                });
            });

            active = Some(ActivePlayback {
                msg_id,
                user_login,
                cancel,
                abort: handle.abort_handle(),
                redemption: item.redemption,
            });
        }

        // Prefetch the next ready item while current playback runs
        if active.is_some()
            && !paused
            && let Some(next_item) = ready.front_mut()
            && next_item.prefetch.is_none()
        {
            let input = next_item.synth_input.clone();
            let synth_c = synth.clone();
            let (tx, rx) = tokio::sync::oneshot::channel();
            let jh = tokio::spawn(async move {
                let res = synth_c.synthesize(input).await;
                let _ = tx.send(res);
            });
            next_item.prefetch = Some(PrefetchSlot {
                abort: jh.abort_handle(),
                rx,
            });
        }

        let _ = ui_tx.send(OrchestratorEvent::QueueSize(pending.len() + ready.len()));
    }
}

#[allow(clippy::too_many_arguments)]
fn handle_chat_message(
    msg: ChatMessage,
    cfg: &AppConfig,
    pipeline: &mut ModerationPipeline,
    third_party_emotes: &HashSet<String>,
    yandex_voices: &[VoiceOption],
    local_voices: &[VoiceOption],
    pending: &mut VecDeque<QueuedItem>,
    ready: &mut VecDeque<QueuedItem>,
    ui_tx: &mpsc::UnboundedSender<OrchestratorEvent>,
    redemption: Option<RedemptionMeta>,
) {
    match pipeline.process(&msg, third_party_emotes, &cfg.moderation) {
        ModerationOutcome::Filtered(reason) => {
            emit_redemption_update(redemption, RedemptionStatus::Canceled, ui_tx);
            if !matches!(reason, FilterReason::BlacklistedUser) {
                let _ = ui_tx.send(OrchestratorEvent::FeedAdd(FeedItem {
                    msg_id: msg.id,
                    user_login: msg.login,
                    display_name: msg.display_name,
                    text: msg.text,
                    voice_label: String::new(),
                    voice_id: String::new(),
                    status: FeedStatus::Filtered(reason.label_ru().to_string()),
                    reward_id: msg.custom_reward_id,
                }));
            }
        }
        ModerationOutcome::Accepted {
            cleaned_text,
            speak_text,
            effective_user,
            ..
        } => {
            let (voice_id, voice_label, synth_input) = match cfg.engine {
                EngineKind::Yandex => {
                    let vid = select_yandex_voice(
                        &msg.login,
                        cfg.voice_mode,
                        &cfg.yandex,
                        yandex_voices,
                    )
                    .unwrap_or_else(|| "shitova.us".to_string());
                    let label = yandex_voice_label(&vid).to_string();
                    let input = SynthesisInput::Single {
                        engine: EngineKind::Yandex,
                        voice_id: vid.clone(),
                        text: speak_text,
                        speed: cfg.yandex.speed,
                        emotion: cfg.yandex.emotion.clone(),
                    };
                    (vid, label, input)
                }
                EngineKind::Local => {
                    if local_voices.is_empty() {
                        emit_redemption_update(redemption, RedemptionStatus::Canceled, ui_tx);
                        let _ = ui_tx.send(OrchestratorEvent::FeedAdd(FeedItem {
                            msg_id: msg.id,
                            user_login: msg.login,
                            display_name: effective_user,
                            text: cleaned_text,
                            voice_label: "Нет локальных моделей".into(),
                            voice_id: String::new(),
                            status: FeedStatus::Error("Не загружен ни один локальный голос".into()),
                            reward_id: msg.custom_reward_id,
                        }));
                        return;
                    }
                    if cfg.local.dual_language {
                        let segs = split_language_segments(&speak_text);
                        let mut resolved_segs = Vec::with_capacity(segs.len());
                        let mut primary_vid = String::new();
                        for seg in segs {
                            if let Some(v) = select_local_voice(
                                &msg.login,
                                cfg.voice_mode,
                                &cfg.local,
                                local_voices,
                                Some(seg.lang),
                            ) {
                                if primary_vid.is_empty() && seg.lang == TextLang::Ru {
                                    primary_vid = v.clone();
                                }
                                resolved_segs.push((v, seg.text));
                            }
                        }
                        if primary_vid.is_empty() {
                            primary_vid = resolved_segs
                                .first()
                                .map(|(v, _)| v.clone())
                                .unwrap_or_default();
                        }
                        let label = resolve_voice_label(EngineKind::Local, &primary_vid, local_voices);
                        let input = SynthesisInput::Segments {
                            segments: resolved_segs,
                            speed: cfg.local.speed,
                        };
                        (primary_vid, format!("{label} (RU+EN)"), input)
                    } else {
                        let vid = select_local_voice(
                            &msg.login,
                            cfg.voice_mode,
                            &cfg.local,
                            local_voices,
                            None,
                        )
                        .unwrap_or_else(|| local_voices[0].id.clone());
                        let label = resolve_voice_label(EngineKind::Local, &vid, local_voices);
                        let input = SynthesisInput::Single {
                            engine: EngineKind::Local,
                            voice_id: vid.clone(),
                            text: speak_text,
                            speed: cfg.local.speed,
                            emotion: "neutral".to_string(),
                        };
                        (vid, label, input)
                    }
                }
            };

            let _ = ui_tx.send(OrchestratorEvent::FeedAdd(FeedItem {
                msg_id: msg.id.clone(),
                user_login: msg.login.clone(),
                display_name: effective_user.clone(),
                text: cleaned_text.clone(),
                voice_label: voice_label.clone(),
                voice_id: voice_id.clone(),
                status: FeedStatus::Queued,
                reward_id: msg.custom_reward_id,
            }));

            let delay = Duration::from_secs(cfg.moderation.delay_secs);
            let item = QueuedItem {
                msg_id: msg.id,
                user_login: msg.login,
                display_name: effective_user,
                cleaned_text,
                voice_label,
                ready_at: Instant::now() + delay,
                synth_input,
                prefetch: None,
                redemption,
            };

            if delay.is_zero() {
                push_ready(ready, item, &cfg.moderation, ui_tx);
            } else {
                push_pending(pending, ready, item, &cfg.moderation, ui_tx);
            }
        }
    }
}

fn resolve_voice_label(engine: EngineKind, voice_id: &str, local_voices: &[VoiceOption]) -> String {
    match engine {
        EngineKind::Yandex => yandex_voice_label(voice_id).to_string(),
        EngineKind::Local => local_voices
            .iter()
            .find(|v| v.id == voice_id)
            .map(|v| v.label.clone())
            .unwrap_or_else(|| voice_id.to_string()),
    }
}

fn emit_redemption_update(
    redemption: Option<RedemptionMeta>,
    status: RedemptionStatus,
    ui_tx: &mpsc::UnboundedSender<OrchestratorEvent>,
) {
    if let Some(meta) = redemption {
        let _ = ui_tx.send(OrchestratorEvent::UpdateRedemption {
            reward_id: meta.reward_id,
            redemption_id: meta.redemption_id,
            status,
        });
    }
}

fn push_pending(
    pending: &mut VecDeque<QueuedItem>,
    ready: &mut VecDeque<QueuedItem>,
    item: QueuedItem,
    mod_cfg: &crate::config::ModerationConfig,
    ui_tx: &mpsc::UnboundedSender<OrchestratorEvent>,
) {
    let max_len = mod_cfg.max_queue_len.max(1);
    while pending.len() + ready.len() >= max_len {
        match mod_cfg.queue_overflow {
            QueueOverflow::DropNewest => {
                emit_redemption_update(item.redemption, RedemptionStatus::Canceled, ui_tx);
                let _ = ui_tx.send(OrchestratorEvent::FeedUpdateStatus {
                    msg_id: item.msg_id,
                    status: FeedStatus::Cancelled,
                });
                return;
            }
            QueueOverflow::DropOldest => {
                if let Some(mut dropped) = ready.pop_front().or_else(|| pending.pop_front()) {
                    if let Some(pf) = dropped.prefetch.take() {
                        pf.abort.abort();
                    }
                    emit_redemption_update(dropped.redemption, RedemptionStatus::Canceled, ui_tx);
                    let _ = ui_tx.send(OrchestratorEvent::FeedUpdateStatus {
                        msg_id: dropped.msg_id,
                        status: FeedStatus::Cancelled,
                    });
                } else {
                    break;
                }
            }
        }
    }
    pending.push_back(item);
}

fn push_ready(
    ready: &mut VecDeque<QueuedItem>,
    item: QueuedItem,
    mod_cfg: &crate::config::ModerationConfig,
    ui_tx: &mpsc::UnboundedSender<OrchestratorEvent>,
) {
    let max_len = mod_cfg.max_queue_len.max(1);
    while ready.len() >= max_len {
        match mod_cfg.queue_overflow {
            QueueOverflow::DropNewest => {
                emit_redemption_update(item.redemption, RedemptionStatus::Canceled, ui_tx);
                let _ = ui_tx.send(OrchestratorEvent::FeedUpdateStatus {
                    msg_id: item.msg_id,
                    status: FeedStatus::Cancelled,
                });
                return;
            }
            QueueOverflow::DropOldest => {
                if let Some(mut dropped) = ready.pop_front() {
                    if let Some(pf) = dropped.prefetch.take() {
                        pf.abort.abort();
                    }
                    emit_redemption_update(dropped.redemption, RedemptionStatus::Canceled, ui_tx);
                    let _ = ui_tx.send(OrchestratorEvent::FeedUpdateStatus {
                        msg_id: dropped.msg_id,
                        status: FeedStatus::Cancelled,
                    });
                } else {
                    break;
                }
            }
        }
    }
    ready.push_back(item);
}

fn clear_queues(
    pending: &mut VecDeque<QueuedItem>,
    ready: &mut VecDeque<QueuedItem>,
    ui_tx: &mpsc::UnboundedSender<OrchestratorEvent>,
) {
    for mut item in pending.drain(..).chain(ready.drain(..)) {
        if let Some(pf) = item.prefetch.take() {
            pf.abort.abort();
        }
        emit_redemption_update(item.redemption, RedemptionStatus::Canceled, ui_tx);
        let _ = ui_tx.send(OrchestratorEvent::FeedUpdateStatus {
            msg_id: item.msg_id,
            status: FeedStatus::Cancelled,
        });
    }
    info!("Cleared TTS queues");
}

fn remove_by_msg_id(
    pending: &mut VecDeque<QueuedItem>,
    ready: &mut VecDeque<QueuedItem>,
    target_id: &str,
    ui_tx: &mpsc::UnboundedSender<OrchestratorEvent>,
) {
    retain_queue(pending, |it| it.msg_id != target_id, ui_tx);
    retain_queue(ready, |it| it.msg_id != target_id, ui_tx);
}

fn remove_by_user(
    pending: &mut VecDeque<QueuedItem>,
    ready: &mut VecDeque<QueuedItem>,
    login: &str,
    ui_tx: &mpsc::UnboundedSender<OrchestratorEvent>,
) {
    let l = login.to_lowercase();
    retain_queue(pending, |it| it.user_login != l, ui_tx);
    retain_queue(ready, |it| it.user_login != l, ui_tx);
}

fn retain_queue<F>(
    q: &mut VecDeque<QueuedItem>,
    mut keep: F,
    ui_tx: &mpsc::UnboundedSender<OrchestratorEvent>,
) where
    F: FnMut(&QueuedItem) -> bool,
{
    let mut old = std::mem::take(q);
    while let Some(mut item) = old.pop_front() {
        if keep(&item) {
            q.push_back(item);
        } else {
            if let Some(pf) = item.prefetch.take() {
                pf.abort.abort();
            }
            emit_redemption_update(item.redemption, RedemptionStatus::Canceled, ui_tx);
            let _ = ui_tx.send(OrchestratorEvent::FeedUpdateStatus {
                msg_id: item.msg_id,
                status: FeedStatus::Cancelled,
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::twitch::ChatBadges;
    use std::sync::Mutex;

    struct MockSynth {
        calls: Arc<Mutex<Vec<String>>>,
    }

    impl SpeechSynthesizer for MockSynth {
        fn synthesize<'a>(
            &'a self,
            input: SynthesisInput,
        ) -> Pin<Box<dyn Future<Output = Result<AudioClip>> + Send + 'a>> {
            Box::pin(async move {
                let text = match input {
                    SynthesisInput::Single { text, .. } => text,
                    SynthesisInput::Segments { segments, .. } => segments
                        .into_iter()
                        .map(|(_, t)| t)
                        .collect::<Vec<_>>()
                        .join(" "),
                };
                self.calls.lock().unwrap().push(text);
                Ok(AudioClip {
                    samples: vec![0.1; 480],
                    sample_rate: 48_000,
                })
            })
        }
    }

    struct SlowMockSink {
        hold_ms: u64,
        cancelled_count: Arc<AtomicBool>,
    }

    impl AudioSink for SlowMockSink {
        fn play<'a>(
            &'a self,
            _clip: AudioClip,
            _audio_cfg: AudioConfig,
            cancel: Arc<AtomicBool>,
        ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>> {
            Box::pin(async move {
                let steps = (self.hold_ms / 10).max(1);
                for _ in 0..steps {
                    if cancel.load(Ordering::Relaxed) {
                        self.cancelled_count.store(true, Ordering::Relaxed);
                        return Ok(());
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                Ok(())
            })
        }
    }

    fn chat_msg(id: &str, login: &str, text: &str, reward: Option<&str>) -> ChatMessage {
        ChatMessage {
            id: id.into(),
            user_id: "1".into(),
            login: login.into(),
            display_name: login.into(),
            text: text.into(),
            badges: ChatBadges::default(),
            bits: 0,
            is_highlighted: false,
            is_first_msg: false,
            custom_reward_id: reward.map(str::to_string),
            emote_ranges: vec![],
        }
    }

    #[tokio::test]
    async fn clearmsg_cancels_active_and_capture_reward_works() {
        let mut cfg = AppConfig::default();
        cfg.moderation.delay_secs = 0;
        cfg.moderation.user_cooldown_secs = 0;
        cfg.moderation.duplicate_window_secs = 0;

        let calls = Arc::new(Mutex::new(Vec::new()));
        let cancelled = Arc::new(AtomicBool::new(false));
        let synth = Arc::new(MockSynth {
            calls: calls.clone(),
        });
        let sink = Arc::new(SlowMockSink {
            hold_ms: 500,
            cancelled_count: cancelled.clone(),
        });

        let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();
        let (tw_tx, tw_rx) = mpsc::unbounded_channel();
        let (ui_tx, mut ui_rx) = mpsc::unbounded_channel();

        let handle = tokio::spawn(run_orchestrator(
            cfg,
            vec![],
            synth,
            sink,
            cmd_rx,
            tw_rx,
            ui_tx,
        ));

        cmd_tx
            .send(OrchestratorCommand::SetCaptureNextReward(true))
            .unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
        tw_tx
            .send(TwitchEvent::Message(chat_msg(
                "m1",
                "alice",
                "привет чат",
                Some("reward-999"),
            )))
            .unwrap();

        tokio::time::sleep(Duration::from_millis(60)).await;
        tw_tx
            .send(TwitchEvent::ClearMsg {
                target_msg_id: "m1".into(),
            })
            .unwrap();
        tokio::time::sleep(Duration::from_millis(60)).await;

        assert!(cancelled.load(Ordering::Relaxed), "active playback must cancel on CLEARMSG");

        drop(cmd_tx);
        let _ = handle.await;

        let mut captured = None;
        while let Ok(ev) = ui_rx.try_recv() {
            if let OrchestratorEvent::RewardCaptured { reward_id, .. } = ev {
                captured = Some(reward_id);
            }
        }
        assert_eq!(captured.as_deref(), Some("reward-999"));
    }

    #[tokio::test]
    async fn panic_pauses_clears_and_cancels() {
        let mut cfg = AppConfig::default();
        cfg.moderation.delay_secs = 2; // stays in pending
        cfg.moderation.user_cooldown_secs = 0;
        cfg.moderation.duplicate_window_secs = 0;

        let calls = Arc::new(Mutex::new(Vec::new()));
        let synth = Arc::new(MockSynth {
            calls: calls.clone(),
        });
        let sink = Arc::new(SlowMockSink {
            hold_ms: 50,
            cancelled_count: Arc::new(AtomicBool::new(false)),
        });

        let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();
        let (tw_tx, tw_rx) = mpsc::unbounded_channel();
        let (ui_tx, mut ui_rx) = mpsc::unbounded_channel();

        let handle = tokio::spawn(run_orchestrator(
            cfg,
            vec![],
            synth,
            sink,
            cmd_rx,
            tw_rx,
            ui_tx,
        ));

        tw_tx
            .send(TwitchEvent::Message(chat_msg("m1", "bob", "тест один", None)))
            .unwrap();
        tokio::time::sleep(Duration::from_millis(40)).await;
        cmd_tx.send(OrchestratorCommand::Panic).unwrap();
        tokio::time::sleep(Duration::from_millis(40)).await;

        drop(cmd_tx);
        let _ = handle.await;

        assert!(calls.lock().unwrap().is_empty(), "pending message should be cancelled before synthesis");
        let mut saw_paused = false;
        while let Ok(ev) = ui_rx.try_recv() {
            if let OrchestratorEvent::PausedChanged(true) = ev {
                saw_paused = true;
            }
        }
        assert!(saw_paused);
    }

    #[tokio::test]
    async fn eventsub_redemption_dedup_fulfill_and_refund() {
        let mut cfg = AppConfig {
            channel: "sewsnek".to_string(),
            ..Default::default()
        };
        cfg.moderation.delay_secs = 0;
        cfg.moderation.user_cooldown_secs = 0;
        cfg.moderation.duplicate_window_secs = 0;
        cfg.moderation.only_channel_points = true;
        cfg.moderation.auto_manage_redemptions = true;
        cfg.moderation.banned_words = vec!["запрет".to_string()];

        let calls = Arc::new(Mutex::new(Vec::new()));
        let synth = Arc::new(MockSynth {
            calls: calls.clone(),
        });
        let sink = Arc::new(SlowMockSink {
            hold_ms: 20,
            cancelled_count: Arc::new(AtomicBool::new(false)),
        });

        let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();
        let (tw_tx, tw_rx) = mpsc::unbounded_channel();
        let (ui_tx, mut ui_rx) = mpsc::unbounded_channel();

        let handle = tokio::spawn(run_orchestrator(
            cfg,
            vec![],
            synth,
            sink,
            cmd_rx,
            tw_rx,
            ui_tx,
        ));

        cmd_tx
            .send(OrchestratorCommand::SetEventSubState {
                active: true,
                broadcaster_login: "sewsnek".into(),
            })
            .unwrap();
        cmd_tx
            .send(OrchestratorCommand::SetManageableRewards(HashSet::from([
                "rew-managed".to_string(),
            ])))
            .unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;

        // 1. IRC duplicate with custom_reward_id must be ignored while EventSub is active
        tw_tx
            .send(TwitchEvent::Message(chat_msg(
                "irc-dup",
                "alice",
                "дубль из irc",
                Some("rew-managed"),
            )))
            .unwrap();

        // 2. Valid EventSub redemption -> must speak & emit Fulfilled
        cmd_tx
            .send(OrchestratorCommand::RedemptionReceived(
                ChannelPointRedemption {
                    redemption_id: "red-ok".into(),
                    broadcaster_id: "1".into(),
                    broadcaster_login: "sewsnek".into(),
                    user_id: "2".into(),
                    user_login: "alice".into(),
                    display_name: "Alice".into(),
                    user_input: "привет стрим".into(),
                    reward_id: "rew-managed".into(),
                    reward_title: "Озвучка".into(),
                    reward_cost: 500,
                },
            ))
            .unwrap();

        // 3. Banned EventSub redemption -> must NOT speak & must emit Canceled (refund)
        cmd_tx
            .send(OrchestratorCommand::RedemptionReceived(
                ChannelPointRedemption {
                    redemption_id: "red-ban".into(),
                    broadcaster_id: "1".into(),
                    broadcaster_login: "sewsnek".into(),
                    user_id: "3".into(),
                    user_login: "troll".into(),
                    display_name: "Troll".into(),
                    user_input: "это запрет слово".into(),
                    reward_id: "rew-managed".into(),
                    reward_title: "Озвучка".into(),
                    reward_cost: 500,
                },
            ))
            .unwrap();

        tokio::time::sleep(Duration::from_millis(120)).await;
        drop(cmd_tx);
        let _ = handle.await;

        let spoken = calls.lock().unwrap().clone();
        assert_eq!(spoken.len(), 1, "only the non-banned EventSub redemption should speak");
        assert!(spoken[0].contains("привет стрим"));

        let mut updates = Vec::new();
        while let Ok(ev) = ui_rx.try_recv() {
            if let OrchestratorEvent::UpdateRedemption {
                redemption_id,
                status,
                ..
            } = ev
            {
                updates.push((redemption_id, status));
            }
        }
        assert!(updates.contains(&("red-ok".to_string(), RedemptionStatus::Fulfilled)));
        assert!(updates.contains(&("red-ban".to_string(), RedemptionStatus::Canceled)));
    }
}
