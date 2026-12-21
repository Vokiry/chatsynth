#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

use chatsynth_core::audio::{
    ensure_linux_virtual_sink, find_virtual_cable_device, list_output_devices,
};
use chatsynth_core::config::{
    AccessLevel, AppConfig, BannedWordAction, EngineKind, QueueOverflow, VoiceMode,
    normalize_channel,
};
use chatsynth_core::models::{
    CatalogEntry, LocalModelInfo, download_and_extract_model, fetch_catalog, import_tar_bz2,
    scan_local_models,
};
use chatsynth_core::queue::{
    CombinedSynthesizer, CpalAudioSink, FeedStatus, OrchestratorCommand, OrchestratorEvent,
    run_orchestrator,
};
use chatsynth_core::tts::local::{
    AsyncLocalSynthesizer, LocalTtsEngine, build_local_voice_options,
};
use chatsynth_core::tts::yandex::{YandexTtsClient, yandex_voice_label, yandex_voice_options};
use chatsynth_core::twitch::run_twitch_loop;
use chatsynth_core::twitch_eventsub::{EventSubEvent, run_eventsub_loop};
use chatsynth_core::twitch_oauth::{
    CreateRewardParams, CustomReward, TwitchAuthTokens, create_custom_reward,
    delete_custom_reward, effective_client_id, ensure_valid_tokens, list_custom_rewards,
    login_with_pkce, revoke_token, update_custom_reward_enabled, update_redemption_status,
    validate_token,
};
use chatsynth_core::voice::{TextLang, VoiceOption};
use global_hotkey::hotkey::HotKey;
use global_hotkey::{GlobalHotKeyEvent, GlobalHotKeyManager, HotKeyState};
use slint::{CloseRequestResponse, ComponentHandle, ModelRc, SharedString, Timer, TimerMode, VecModel};
use std::cell::{Cell, RefCell};
use std::collections::HashSet;
use std::path::PathBuf;
use std::rc::Rc;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{mpsc, watch};
use tracing::{error, warn};

slint::include_modules!();

const MAX_FEED_ITEMS: usize = 150;

struct HotkeySlot {
    manager: Option<GlobalHotKeyManager>,
    registered: Vec<HotKey>,
    skip_id: Option<u32>,
    pause_id: Option<u32>,
    panic_id: Option<u32>,
}

struct SharedState {
    cfg: AppConfig,
    voices_dir: PathBuf,
    catalog_cache: PathBuf,
    auth_path: PathBuf,
    auth_tokens: Option<TwitchAuthTokens>,
    auth_tx: watch::Sender<Option<TwitchAuthTokens>>,
    oauth_cancel_tx: Option<watch::Sender<bool>>,
    rewards: Vec<CustomReward>,
    http: reqwest::Client,
    local_models: Vec<LocalModelInfo>,
    local_voices: Vec<VoiceOption>,
    catalog: Vec<CatalogEntry>,
    feed: Vec<FeedEntry>,
    capturing_reward: bool,
    channel_tx: watch::Sender<String>,
    cmd_tx: mpsc::UnboundedSender<OrchestratorCommand>,
    local_engine: Arc<LocalTtsEngine>,
    rt_handle: tokio::runtime::Handle,
}

fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let mut cfg = AppConfig::load_default().unwrap_or_else(|e| {
        warn!("Failed to load config, using defaults: {e}");
        AppConfig::default()
    });

    // Auto-select virtual cable if first launch and no device chosen yet.
    if cfg.audio.output_device.is_none()
        && let Some(vc) = find_virtual_cable_device()
    {
        cfg.audio.output_device = Some(vc);
    }

    let voices_dir = AppConfig::default_voices_dir()?;
    let catalog_cache = AppConfig::default_catalog_cache_path()?;
    let auth_path = AppConfig::default_auth_path()?;
    let _ = std::fs::create_dir_all(&voices_dir);

    let saved_auth = TwitchAuthTokens::load_from(&auth_path).unwrap_or_else(|e| {
        warn!("Failed to load Twitch auth tokens: {e}");
        None
    });
    if cfg.channel.is_empty()
        && let Some(ref tok) = saved_auth
    {
        cfg.channel = tok.login.clone();
    }

    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(15))
        .build()
        .unwrap_or_default();

    let mut local_models = scan_local_models(&voices_dir);
    let local_engine = Arc::new(LocalTtsEngine::new(local_models.clone(), cfg.local.num_threads));
    for m in &mut local_models {
        if m.valid
            && let Err(e) = local_engine.probe_and_cache_model(m)
        {
            warn!("Failed to probe model {}: {e}", m.id);
        }
    }
    let local_voices = build_local_voice_options(&local_models);

    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    let rt_handle = rt.handle().clone();

    let (channel_tx, channel_rx) = watch::channel(cfg.channel.clone());
    let (auth_tx, auth_rx) = watch::channel(saved_auth.clone());
    let (twitch_tx, twitch_rx) = mpsc::unbounded_channel();
    let (eventsub_tx, mut eventsub_rx) = mpsc::unbounded_channel::<EventSubEvent>();
    let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();
    let (ui_tx, mut ui_rx) = mpsc::unbounded_channel::<OrchestratorEvent>();

    let yandex_client = YandexTtsClient::new();
    let async_local = Arc::new(AsyncLocalSynthesizer {
        engine: local_engine.clone(),
    });
    let synth = Arc::new(CombinedSynthesizer::new(yandex_client, Some(async_local)));
    let sink = Arc::new(CpalAudioSink);

    let cfg_clone = cfg.clone();
    let lv_clone = local_voices.clone();
    rt_handle.spawn(run_twitch_loop(channel_rx, twitch_tx));
    rt_handle.spawn(run_eventsub_loop(auth_path.clone(), auth_rx, eventsub_tx));
    rt_handle.spawn(run_orchestrator(
        cfg_clone,
        lv_clone,
        synth,
        sink,
        cmd_rx,
        twitch_rx,
        ui_tx,
    ));

    let ui = AppWindow::new()?;
    let ui_weak = ui.as_weak();
    let tray = ChatSynthTray::new()?;
    let tray_weak = tray.as_weak();
    let window_visible = Rc::new(Cell::new(true));

    let hotkeys = Rc::new(RefCell::new(HotkeySlot {
        manager: init_hotkey_manager(),
        registered: Vec::new(),
        skip_id: None,
        pause_id: None,
        panic_id: None,
    }));

    let state = Arc::new(Mutex::new(SharedState {
        cfg,
        voices_dir,
        catalog_cache,
        auth_path,
        auth_tokens: saved_auth,
        auth_tx,
        oauth_cancel_tx: None,
        rewards: Vec::new(),
        http,
        local_models,
        local_voices,
        catalog: Vec::new(),
        feed: Vec::new(),
        capturing_reward: false,
        channel_tx,
        cmd_tx,
        local_engine,
        rt_handle: rt_handle.clone(),
    }));

    // Initial UI & tray population
    let (start_hidden, has_saved_auth) = {
        let st = state.lock().unwrap();
        sync_all_to_ui(&ui, &st);
        sync_auth_to_ui(&ui, &st);
        let status = register_hotkeys(&mut hotkeys.borrow_mut(), &st.cfg.hotkeys);
        ui.set_hotkeys_status(status.into());
        tray.set_tray_visible(st.cfg.close_to_tray);
        update_tray_tooltip(&tray, &ui);
        (
            st.cfg.close_to_tray && st.cfg.start_minimized_to_tray && st.cfg.onboarding_done,
            st.auth_tokens.is_some(),
        )
    };

    // Forward EventSub events to orchestrator & UI
    {
        let st_c = state.clone();
        let uw = ui_weak.clone();
        rt_handle.spawn(async move {
            while let Some(ev) = eventsub_rx.recv().await {
                match ev {
                    EventSubEvent::Status { connected, detail } => {
                        let broadcaster = {
                            let st = st_c.lock().unwrap();
                            let login = st
                                .auth_tokens
                                .as_ref()
                                .map(|t| t.login.clone())
                                .unwrap_or_default();
                            let _ = st.cmd_tx.send(OrchestratorCommand::SetEventSubState {
                                active: connected,
                                broadcaster_login: login.clone(),
                            });
                            login
                        };
                        let _ = broadcaster;
                        let uw_in = uw.clone();
                        let _ = slint::invoke_from_event_loop(move || {
                            if let Some(ui) = uw_in.upgrade() {
                                ui.set_eventsub_connected(connected);
                                ui.set_eventsub_status(detail.into());
                            }
                        });
                    }
                    EventSubEvent::Redemption(r) => {
                        let st = st_c.lock().unwrap();
                        let _ = st.cmd_tx.send(OrchestratorCommand::RedemptionReceived(r));
                    }
                    EventSubEvent::TokensRefreshed(tok) => {
                        let mut st = st_c.lock().unwrap();
                        st.auth_tokens = Some(tok.clone());
                        let _ = st.auth_tx.send(Some(tok));
                    }
                }
            }
        });
    }

    // Periodic hourly token validation (Twitch API requirement) + startup reward load
    {
        let st_c = state.clone();
        let uw = ui_weak.clone();
        if has_saved_auth {
            spawn_load_rewards(&st_c, &uw);
        }
        rt_handle.spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(3600));
            interval.tick().await; // skip immediate
            loop {
                interval.tick().await;
                let maybe = {
                    let st = st_c.lock().unwrap();
                    st.auth_tokens
                        .clone()
                        .map(|t| (st.http.clone(), st.auth_path.clone(), t))
                };
                if let Some((http, auth_path, tok)) = maybe
                    && validate_token(&http, &tok.access_token).await.is_err()
                    && let Ok(fresh) = ensure_valid_tokens(&http, &auth_path, &tok, true).await
                {
                    let mut st = st_c.lock().unwrap();
                    st.auth_tokens = Some(fresh.clone());
                    let _ = st.auth_tx.send(Some(fresh));
                }
            }
        });
    }

    // Forward orchestrator events to Slint event loop
    let state_ev = state.clone();
    let ui_weak_ev = ui_weak.clone();
    let tray_weak_ev = tray_weak.clone();
    rt_handle.spawn(async move {
        while let Some(ev) = ui_rx.recv().await {
            let st_c = state_ev.clone();
            let uw = ui_weak_ev.clone();
            let tw = tray_weak_ev.clone();
            let _ = slint::invoke_from_event_loop(move || {
                if let Some(ui) = uw.upgrade() {
                    let tray_opt = tw.upgrade();
                    handle_orchestrator_event(&ui, tray_opt.as_ref(), &st_c, ev);
                }
            });
        }
    });

    // Load catalog asynchronously at startup (uses cache if <24h)
    {
        let st_c = state.clone();
        let uw = ui_weak.clone();
        rt_handle.spawn(async move {
            let cache_path = st_c.lock().unwrap().catalog_cache.clone();
            let res = fetch_catalog(&cache_path, false).await;
            let _ = slint::invoke_from_event_loop(move || {
                if let Some(ui) = uw.upgrade()
                    && let Ok(entries) = res
                {
                    let mut st = st_c.lock().unwrap();
                    st.catalog = entries;
                    sync_catalog_to_ui(&ui, &st);
                }
            });
        });
    }

    // Global hotkey polling timer
    let hk_timer = Rc::new(Timer::default());
    let state_hk = state.clone();
    let hotkeys_poll = hotkeys.clone();
    hk_timer.start(TimerMode::Repeated, Duration::from_millis(50), move || {
        while let Ok(ev) = GlobalHotKeyEvent::receiver().try_recv() {
            if ev.state != HotKeyState::Pressed {
                continue;
            }
            let hk = hotkeys_poll.borrow();
            let st = state_hk.lock().unwrap();
            if Some(ev.id) == hk.skip_id {
                let _ = st.cmd_tx.send(OrchestratorCommand::Skip);
            } else if Some(ev.id) == hk.pause_id {
                let _ = st.cmd_tx.send(OrchestratorCommand::TogglePause);
            } else if Some(ev.id) == hk.panic_id {
                let _ = st.cmd_tx.send(OrchestratorCommand::Panic);
            }
        }
    });

    wire_callbacks(&ui, &tray, &state, &hotkeys, &window_visible);
    wire_tray(&ui, &tray, &state, &window_visible);

    if start_hidden {
        window_visible.set(false);
        tray.set_window_visible(false);
    } else {
        ui.show()?;
        window_visible.set(true);
        tray.set_window_visible(true);
    }

    slint::run_event_loop()?;

    tray.set_tray_visible(false);
    drop(hk_timer);
    drop(rt);
    Ok(())
}

fn init_hotkey_manager() -> Option<GlobalHotKeyManager> {
    match std::panic::catch_unwind(GlobalHotKeyManager::new) {
        Ok(Ok(mgr)) => Some(mgr),
        Ok(Err(e)) => {
            warn!("GlobalHotKeyManager init failed: {e}");
            None
        }
        Err(_) => {
            warn!("GlobalHotKeyManager panicked during init (Wayland?)");
            None
        }
    }
}

fn register_hotkeys(
    slot: &mut HotkeySlot,
    cfg: &chatsynth_core::config::HotkeyConfig,
) -> String {
    let Some(mgr) = slot.manager.as_ref() else {
        slot.skip_id = None;
        slot.pause_id = None;
        slot.panic_id = None;
        return "Глобальные хоткеи недоступны на этой графической сессии".to_string();
    };

    if !slot.registered.is_empty() {
        let _ = mgr.unregister_all(&slot.registered);
        slot.registered.clear();
    }
    slot.skip_id = None;
    slot.pause_id = None;
    slot.panic_id = None;

    if !cfg.enabled {
        return "Глобальные хоткеи отключены".to_string();
    }

    let mut errors = Vec::new();
    let mut to_register = Vec::new();

    if let Ok(hk) = cfg.skip.parse::<HotKey>() {
        slot.skip_id = Some(hk.id());
        to_register.push(hk);
    } else if !cfg.skip.trim().is_empty() {
        errors.push(format!("неверный формат '{}'", cfg.skip));
    }

    if let Ok(hk) = cfg.pause.parse::<HotKey>() {
        slot.pause_id = Some(hk.id());
        to_register.push(hk);
    } else if !cfg.pause.trim().is_empty() {
        errors.push(format!("неверный формат '{}'", cfg.pause));
    }

    if let Ok(hk) = cfg.panic.parse::<HotKey>() {
        slot.panic_id = Some(hk.id());
        to_register.push(hk);
    } else if !cfg.panic.trim().is_empty() {
        errors.push(format!("неверный формат '{}'", cfg.panic));
    }

    for hk in to_register {
        if let Err(e) = mgr.register(hk) {
            errors.push(format!("ошибка регистрации: {e}"));
        } else {
            slot.registered.push(hk);
        }
    }

    if errors.is_empty() {
        "Глобальные хоткеи активны".to_string()
    } else {
        format!("Часть хоткеев не применена: {}", errors.join("; "))
    }
}

fn wire_tray(
    ui: &AppWindow,
    tray: &ChatSynthTray,
    state: &Arc<Mutex<SharedState>>,
    window_visible: &Rc<Cell<bool>>,
) {
    // Intercept main window close button (X)
    {
        let st_c = state.clone();
        let tw = tray.as_weak();
        let wv = window_visible.clone();
        ui.window().on_close_requested(move || {
            let close_to_tray = st_c.lock().unwrap().cfg.close_to_tray;
            if close_to_tray {
                wv.set(false);
                if let Some(tray) = tw.upgrade() {
                    tray.set_tray_visible(true);
                    tray.set_window_visible(false);
                }
                CloseRequestResponse::HideWindow
            } else {
                wv.set(false);
                if let Some(tray) = tw.upgrade() {
                    tray.set_tray_visible(false);
                }
                let _ = slint::quit_event_loop();
                CloseRequestResponse::HideWindow
            }
        });
    }

    // Left-click tray icon or "Показать окно / Скрыть в трей"
    {
        let uw = ui.as_weak();
        let tw = tray.as_weak();
        let wv = window_visible.clone();
        tray.on_toggle_window(move || {
            let Some(ui) = uw.upgrade() else { return };
            if wv.get() {
                let _ = ui.hide();
                wv.set(false);
                if let Some(tray) = tw.upgrade() {
                    tray.set_window_visible(false);
                }
            } else {
                let _ = ui.show();
                wv.set(true);
                if let Some(tray) = tw.upgrade() {
                    tray.set_window_visible(true);
                }
            }
        });
    }

    {
        let st_c = state.clone();
        tray.on_toggle_pause(move || {
            let st = st_c.lock().unwrap();
            let _ = st.cmd_tx.send(OrchestratorCommand::TogglePause);
        });
    }
    {
        let st_c = state.clone();
        tray.on_skip_current(move || {
            let st = st_c.lock().unwrap();
            let _ = st.cmd_tx.send(OrchestratorCommand::Skip);
        });
    }
    {
        let st_c = state.clone();
        tray.on_panic(move || {
            let st = st_c.lock().unwrap();
            let _ = st.cmd_tx.send(OrchestratorCommand::Panic);
        });
    }
    {
        let uw = ui.as_weak();
        let tw = tray.as_weak();
        let wv = window_visible.clone();
        tray.on_quit_app(move || {
            wv.set(false);
            if let Some(tray) = tw.upgrade() {
                tray.set_tray_visible(false);
            }
            if let Some(ui) = uw.upgrade() {
                let _ = ui.hide();
            }
            let _ = slint::quit_event_loop();
        });
    }
}

fn update_tray_tooltip(tray: &ChatSynthTray, ui: &AppWindow) {
    let tip = if ui.get_paused() {
        "ChatSynth — Пауза".to_string()
    } else if ui.get_connected() && !ui.get_channel_input().is_empty() {
        format!("ChatSynth — #{}", ui.get_channel_input())
    } else {
        "ChatSynth — Ожидание".to_string()
    };
    tray.set_status_tooltip(tip.into());
}

fn wire_callbacks(
    ui: &AppWindow,
    tray: &ChatSynthTray,
    state: &Arc<Mutex<SharedState>>,
    hotkeys: &Rc<RefCell<HotkeySlot>>,
    window_visible: &Rc<Cell<bool>>,
) {
    // Onboarding
    {
        let st_c = state.clone();
        let uw = ui.as_weak();
        ui.on_onboarding_finished(move || {
            let Some(ui) = uw.upgrade() else { return };
            let mut st = st_c.lock().unwrap();
            st.cfg.onboarding_done = true;
            st.cfg.channel = normalize_channel(&ui.get_channel_input());
            st.cfg.engine = if ui.get_engine_index() == 0 {
                EngineKind::Yandex
            } else {
                EngineKind::Local
            };
            st.cfg.voice_mode = idx_to_voice_mode(ui.get_voice_mode_index());
            st.cfg.moderation.only_channel_points = ui.get_only_channel_points();
            let out_dev = ui.get_output_device().to_string();
            st.cfg.audio.output_device = if out_dev.is_empty() { None } else { Some(out_dev) };
            let _ = st.channel_tx.send(st.cfg.channel.clone());
            save_and_push(&st);
            sync_all_to_ui(&ui, &st);
        });
    }

    // Channel & chat controls
    {
        let st_c = state.clone();
        let uw = ui.as_weak();
        ui.on_apply_channel(move |ch| {
            let Some(ui) = uw.upgrade() else { return };
            let mut st = st_c.lock().unwrap();
            st.cfg.channel = normalize_channel(&ch);
            ui.set_channel_input(st.cfg.channel.clone().into());
            let _ = st.channel_tx.send(st.cfg.channel.clone());
            save_and_push(&st);
        });
    }

    {
        let st_c = state.clone();
        ui.on_set_channel_points_mode(move |on| {
            let mut st = st_c.lock().unwrap();
            st.cfg.moderation.only_channel_points = on;
            save_and_push(&st);
        });
    }

    {
        let st_c = state.clone();
        ui.on_toggle_pause(move || {
            let st = st_c.lock().unwrap();
            let _ = st.cmd_tx.send(OrchestratorCommand::TogglePause);
        });
    }
    {
        let st_c = state.clone();
        ui.on_skip_current(move || {
            let st = st_c.lock().unwrap();
            let _ = st.cmd_tx.send(OrchestratorCommand::Skip);
        });
    }
    {
        let st_c = state.clone();
        ui.on_clear_queue(move || {
            let st = st_c.lock().unwrap();
            let _ = st.cmd_tx.send(OrchestratorCommand::ClearQueue);
        });
    }
    {
        let st_c = state.clone();
        ui.on_panic(move || {
            let st = st_c.lock().unwrap();
            let _ = st.cmd_tx.send(OrchestratorCommand::Panic);
        });
    }
    {
        let st_c = state.clone();
        let uw = ui.as_weak();
        ui.on_ban_user(move |login| {
            let Some(ui) = uw.upgrade() else { return };
            let mut st = st_c.lock().unwrap();
            let l = login.trim().to_lowercase();
            if !l.is_empty() && !st.cfg.moderation.blacklist_users.contains(&l) {
                st.cfg.moderation.blacklist_users.push(l.clone());
                save_and_push(&st);
                sync_safety_lists_to_ui(&ui, &st);
                ui.set_banner_is_error(false);
                ui.set_banner_text(format!("Пользователь {l} добавлен в чёрный список").into());
            }
        });
    }

    // Voices callbacks
    {
        let st_c = state.clone();
        let uw = ui.as_weak();
        ui.on_engine_changed(move |idx| {
            let Some(ui) = uw.upgrade() else { return };
            let mut st = st_c.lock().unwrap();
            st.cfg.engine = if idx == 0 {
                EngineKind::Yandex
            } else {
                EngineKind::Local
            };
            save_and_push(&st);
            sync_voices_to_ui(&ui, &st);
        });
    }
    {
        let st_c = state.clone();
        ui.on_mode_changed(move |idx| {
            let mut st = st_c.lock().unwrap();
            st.cfg.voice_mode = idx_to_voice_mode(idx);
            save_and_push(&st);
        });
    }
    {
        let st_c = state.clone();
        ui.on_speed_changed(move |spd| {
            let mut st = st_c.lock().unwrap();
            match st.cfg.engine {
                EngineKind::Yandex => st.cfg.yandex.speed = spd,
                EngineKind::Local => st.cfg.local.speed = spd,
            }
            save_and_push(&st);
        });
    }
    {
        let st_c = state.clone();
        ui.on_emotion_changed(move |emo| {
            let mut st = st_c.lock().unwrap();
            st.cfg.yandex.emotion = emo.to_string();
            save_and_push(&st);
        });
    }
    {
        let st_c = state.clone();
        let uw = ui.as_weak();
        ui.on_dual_language_changed(move |dual| {
            let Some(ui) = uw.upgrade() else { return };
            let mut st = st_c.lock().unwrap();
            st.cfg.local.dual_language = dual;
            save_and_push(&st);
            sync_voices_to_ui(&ui, &st);
        });
    }
    {
        let st_c = state.clone();
        let uw = ui.as_weak();
        ui.on_set_single_voice(move |vid| {
            let Some(ui) = uw.upgrade() else { return };
            let mut st = st_c.lock().unwrap();
            match st.cfg.engine {
                EngineKind::Yandex => st.cfg.yandex.single_voice = vid.to_string(),
                EngineKind::Local => st.cfg.local.single_voice = vid.to_string(),
            }
            save_and_push(&st);
            sync_voices_to_ui(&ui, &st);
        });
    }
    {
        let st_c = state.clone();
        let uw = ui.as_weak();
        ui.on_set_ru_single_voice(move |vid| {
            let Some(ui) = uw.upgrade() else { return };
            let mut st = st_c.lock().unwrap();
            st.cfg.local.ru_single_voice = vid.to_string();
            save_and_push(&st);
            ui.set_ru_single_voice(vid);
        });
    }
    {
        let st_c = state.clone();
        let uw = ui.as_weak();
        ui.on_set_en_single_voice(move |vid| {
            let Some(ui) = uw.upgrade() else { return };
            let mut st = st_c.lock().unwrap();
            st.cfg.local.en_single_voice = vid.to_string();
            save_and_push(&st);
            ui.set_en_single_voice(vid);
        });
    }
    {
        let st_c = state.clone();
        let uw = ui.as_weak();
        ui.on_toggle_voice_in_pool(move |vid, enabled| {
            let Some(ui) = uw.upgrade() else { return };
            let mut st = st_c.lock().unwrap();
            let list = match st.cfg.engine {
                EngineKind::Yandex => &mut st.cfg.yandex.disabled_voices,
                EngineKind::Local => &mut st.cfg.local.disabled_voices,
            };
            let s = vid.to_string();
            if enabled {
                list.retain(|x| x != &s);
            } else if !list.contains(&s) {
                list.push(s);
            }
            save_and_push(&st);
            sync_voices_to_ui(&ui, &st);
        });
    }
    {
        let st_c = state.clone();
        ui.on_preview_voice(move |vid, text| {
            let st = st_c.lock().unwrap();
            let txt = if text.trim().is_empty() {
                "Привет! Проверка голоса.".to_string()
            } else {
                text.to_string()
            };
            let _ = st.cmd_tx.send(OrchestratorCommand::SpeakPreview {
                text: txt,
                voice_id: vid.to_string(),
                engine: st.cfg.engine,
            });
        });
    }
    {
        let st_c = state.clone();
        let uw = ui.as_weak();
        ui.on_add_override(move |login, vid| {
            let Some(ui) = uw.upgrade() else { return };
            let mut st = st_c.lock().unwrap();
            let key = login.trim().trim_start_matches('@').to_lowercase();
            if !key.is_empty() {
                match st.cfg.engine {
                    EngineKind::Yandex => {
                        st.cfg.yandex.overrides.insert(key, vid.to_string());
                    }
                    EngineKind::Local => {
                        st.cfg.local.overrides.insert(key, vid.to_string());
                    }
                }
                save_and_push(&st);
                sync_voices_to_ui(&ui, &st);
            }
        });
    }
    {
        let st_c = state.clone();
        let uw = ui.as_weak();
        ui.on_remove_override(move |login| {
            let Some(ui) = uw.upgrade() else { return };
            let mut st = st_c.lock().unwrap();
            let key = login.to_string();
            match st.cfg.engine {
                EngineKind::Yandex => {
                    st.cfg.yandex.overrides.remove(&key);
                }
                EngineKind::Local => {
                    st.cfg.local.overrides.remove(&key);
                }
            }
            save_and_push(&st);
            sync_voices_to_ui(&ui, &st);
        });
    }

    // Library callbacks
    {
        let st_c = state.clone();
        let uw = ui.as_weak();
        ui.on_rescan_local(move || {
            let Some(ui) = uw.upgrade() else { return };
            rescan_and_sync(&ui, &st_c);
        });
    }
    {
        let st_c = state.clone();
        ui.on_open_voices_folder(move || {
            let dir = st_c.lock().unwrap().voices_dir.clone();
            let _ = std::fs::create_dir_all(&dir);
            let _ = open::that(&dir);
        });
    }
    {
        let st_c = state.clone();
        let uw = ui.as_weak();
        ui.on_import_archive(move || {
            let Some(picked) = rfd::FileDialog::new()
                .add_filter("Архив модели sherpa-onnx", &["bz2", "tar.bz2", "tbz2"])
                .pick_file()
            else {
                return;
            };
            let voices_dir = st_c.lock().unwrap().voices_dir.clone();
            match import_tar_bz2(&picked, &voices_dir) {
                Ok(_) => {
                    if let Some(ui) = uw.upgrade() {
                        rescan_and_sync(&ui, &st_c);
                        ui.set_banner_is_error(false);
                        ui.set_banner_text("Модель успешно импортирована".into());
                    }
                }
                Err(e) => {
                    if let Some(ui) = uw.upgrade() {
                        ui.set_banner_is_error(true);
                        ui.set_banner_text(format!("Ошибка импорта: {e}").into());
                    }
                }
            }
        });
    }
    {
        let st_c = state.clone();
        let uw = ui.as_weak();
        ui.on_delete_model(move |model_id| {
            let path = {
                let st = st_c.lock().unwrap();
                st.local_models
                    .iter()
                    .find(|m| m.id == model_id.as_str())
                    .map(|m| m.path.clone())
            };
            if let Some(p) = path {
                let _ = std::fs::remove_dir_all(&p);
            }
            if let Some(ui) = uw.upgrade() {
                rescan_and_sync(&ui, &st_c);
            }
        });
    }
    {
        let st_c = state.clone();
        ui.on_preview_model(move |model_id| {
            let st = st_c.lock().unwrap();
            let is_en = st
                .local_models
                .iter()
                .find(|m| m.id == model_id.as_str())
                .and_then(|m| m.lang_hint)
                == Some(TextLang::En);
            let text = if is_en {
                "Hello! Testing local voice synthesis in ChatSynth.".to_string()
            } else {
                "Привет! Проверка локального голоса в программе ChatSynth.".to_string()
            };
            let _ = st.cmd_tx.send(OrchestratorCommand::SpeakPreview {
                text,
                voice_id: format!("local:{model_id}:0"),
                engine: EngineKind::Local,
            });
        });
    }
    {
        let st_c = state.clone();
        let uw = ui.as_weak();
        ui.on_refresh_catalog(move || {
            let Some(ui) = uw.upgrade() else { return };
            ui.set_catalog_loading(true);
            let (rt, cache_path) = {
                let st = st_c.lock().unwrap();
                (st.rt_handle.clone(), st.catalog_cache.clone())
            };
            let st_in = st_c.clone();
            let uw_in = uw.clone();
            rt.spawn(async move {
                let res = fetch_catalog(&cache_path, true).await;
                let _ = slint::invoke_from_event_loop(move || {
                    if let Some(ui) = uw_in.upgrade() {
                        ui.set_catalog_loading(false);
                        match res {
                            Ok(entries) => {
                                let mut st = st_in.lock().unwrap();
                                st.catalog = entries;
                                sync_catalog_to_ui(&ui, &st);
                            }
                            Err(e) => {
                                ui.set_banner_is_error(true);
                                ui.set_banner_text(format!("Ошибка каталога: {e}").into());
                            }
                        }
                    }
                });
            });
        });
    }
    {
        let st_c = state.clone();
        let uw = ui.as_weak();
        ui.on_filter_catalog(move |q, lang| {
            let Some(ui) = uw.upgrade() else { return };
            ui.set_search_query(q);
            ui.set_lang_filter(lang);
            let st = st_c.lock().unwrap();
            sync_catalog_to_ui(&ui, &st);
        });
    }
    {
        let st_c = state.clone();
        let uw = ui.as_weak();
        ui.on_download_model(move |url, filename| {
            let Some(ui) = uw.upgrade() else { return };
            ui.set_downloading(true);
            ui.set_download_name(filename.clone());
            ui.set_download_progress(0.0);

            let (rt, voices_dir) = {
                let st = st_c.lock().unwrap();
                (st.rt_handle.clone(), st.voices_dir.clone())
            };
            let st_in = st_c.clone();
            let uw_in = uw.clone();
            let url_s = url.to_string();
            let fname_s = filename.to_string();
            rt.spawn(async move {
                let uw_prog = uw_in.clone();
                let res = download_and_extract_model(&url_s, &fname_s, &voices_dir, move |p| {
                    let u = uw_prog.clone();
                    let _ = slint::invoke_from_event_loop(move || {
                        if let Some(ui) = u.upgrade() {
                            ui.set_download_progress(p);
                        }
                    });
                })
                .await;

                let _ = slint::invoke_from_event_loop(move || {
                    if let Some(ui) = uw_in.upgrade() {
                        ui.set_downloading(false);
                        match res {
                            Ok(_) => {
                                rescan_and_sync(&ui, &st_in);
                                ui.set_banner_is_error(false);
                                ui.set_banner_text(
                                    format!("Модель {fname_s} установлена и готова к работе").into(),
                                );
                            }
                            Err(e) => {
                                ui.set_banner_is_error(true);
                                ui.set_banner_text(format!("Ошибка загрузки модели: {e}").into());
                            }
                        }
                    }
                });
            });
        });
    }

    // Safety callbacks
    {
        let st_c = state.clone();
        let uw = ui.as_weak();
        ui.on_safety_changed(move || {
            let Some(ui) = uw.upgrade() else { return };
            let mut st = st_c.lock().unwrap();
            pull_safety_from_ui(&ui, &mut st.cfg.moderation);
            save_and_push(&st);
        });
    }
    {
        let st_c = state.clone();
        let uw = ui.as_weak();
        ui.on_toggle_capture_reward(move || {
            let Some(ui) = uw.upgrade() else { return };
            let mut st = st_c.lock().unwrap();
            st.capturing_reward = !st.capturing_reward;
            ui.set_capturing_reward(st.capturing_reward);
            let _ = st
                .cmd_tx
                .send(OrchestratorCommand::SetCaptureNextReward(st.capturing_reward));
        });
    }
    {
        let st_c = state.clone();
        let uw = ui.as_weak();
        ui.on_clear_reward_id(move || {
            let Some(ui) = uw.upgrade() else { return };
            let mut st = st_c.lock().unwrap();
            st.cfg.moderation.only_reward_id = None;
            st.cfg.moderation.only_reward_label = None;
            ui.set_only_reward_id("".into());
            ui.set_only_reward_label("".into());
            save_and_push(&st);
        });
    }
    {
        let st_c = state.clone();
        let uw = ui.as_weak();
        ui.on_bind_reward(move |reward_id, label| {
            let Some(ui) = uw.upgrade() else { return };
            let rid = reward_id.trim().to_string();
            if rid.is_empty() {
                return;
            }
            let lbl = label.trim().to_string();
            let mut st = st_c.lock().unwrap();
            st.capturing_reward = false;
            st.cfg.moderation.only_channel_points = true;
            st.cfg.moderation.only_reward_id = Some(rid.clone());
            st.cfg.moderation.only_reward_label = if lbl.is_empty() { None } else { Some(lbl.clone()) };
            let _ = st
                .cmd_tx
                .send(OrchestratorCommand::SetCaptureNextReward(false));
            save_and_push(&st);
            ui.set_capturing_reward(false);
            ui.set_only_channel_points(true);
            ui.set_only_reward_id(rid.clone().into());
            ui.set_only_reward_label(lbl.into());
            ui.set_banner_is_error(false);
            ui.set_banner_text(
                format!("Привязана награда за баллы канала (ID: {rid}). Теперь озвучивается только она.").into(),
            );
        });
    }
    {
        let st_c = state.clone();
        ui.on_open_twitch_rewards(move || {
            let ch = st_c.lock().unwrap().cfg.channel.trim().to_string();
            let url = if ch.is_empty() {
                "https://dashboard.twitch.tv/viewer-rewards/channel-points/rewards".to_string()
            } else {
                format!("https://dashboard.twitch.tv/u/{ch}/viewer-rewards/channel-points/rewards")
            };
            let _ = open::that(&url);
        });
    }
    {
        let st_c = state.clone();
        let uw = ui.as_weak();
        ui.on_twitch_login(move || {
            let Some(ui) = uw.upgrade() else { return };
            let (rt, http, client_id, auth_path, cancel_rx) = {
                let mut st = st_c.lock().unwrap();
                if st.oauth_cancel_tx.is_some() {
                    return;
                }
                let (cancel_tx, cancel_rx) = watch::channel(false);
                st.oauth_cancel_tx = Some(cancel_tx);
                (
                    st.rt_handle.clone(),
                    st.http.clone(),
                    effective_client_id(st.cfg.twitch_client_id.as_deref()),
                    st.auth_path.clone(),
                    cancel_rx,
                )
            };
            ui.set_oauth_in_progress(true);
            ui.set_banner_is_error(false);
            ui.set_banner_text(
                "Открыт браузер для входа в Twitch. Подтвердите доступ, чтобы подключить награды канала.".into(),
            );

            let st_in = st_c.clone();
            let uw_in = uw.clone();
            rt.spawn(async move {
                let res = login_with_pkce(&http, &client_id, cancel_rx, |url| {
                    open::that(url).map_err(|e| anyhow::anyhow!("Не удалось открыть браузер: {e}"))
                })
                .await;

                let _ = slint::invoke_from_event_loop(move || {
                    let Some(ui) = uw_in.upgrade() else { return };
                    ui.set_oauth_in_progress(false);
                    match res {
                        Ok(tokens) => {
                            if let Err(e) = tokens.save_to(&auth_path) {
                                warn!("Failed to save Twitch tokens: {e}");
                            }
                            let login = tokens.login.clone();
                            {
                                let mut st = st_in.lock().unwrap();
                                st.oauth_cancel_tx = None;
                                st.auth_tokens = Some(tokens.clone());
                                st.cfg.channel = login.clone();
                                let _ = st.channel_tx.send(login.clone());
                                let _ = st.auth_tx.send(Some(tokens));
                                save_and_push(&st);
                                sync_auth_to_ui(&ui, &st);
                                ui.set_channel_input(login.clone().into());
                            }
                            ui.set_banner_is_error(false);
                            ui.set_banner_text(
                                format!("Вход через Twitch выполнен (@{login}). Загружаю список наград...").into(),
                            );
                            spawn_load_rewards(&st_in, &uw_in);
                        }
                        Err(e) => {
                            st_in.lock().unwrap().oauth_cancel_tx = None;
                            ui.set_banner_is_error(true);
                            ui.set_banner_text(format!("Twitch OAuth: {e}").into());
                        }
                    }
                });
            });
        });
    }
    {
        let st_c = state.clone();
        let uw = ui.as_weak();
        ui.on_twitch_login_cancel(move || {
            let mut st = st_c.lock().unwrap();
            if let Some(tx) = st.oauth_cancel_tx.take() {
                let _ = tx.send(true);
            }
            if let Some(ui) = uw.upgrade() {
                ui.set_oauth_in_progress(false);
            }
        });
    }
    {
        let st_c = state.clone();
        let uw = ui.as_weak();
        ui.on_twitch_logout(move || {
            let Some(ui) = uw.upgrade() else { return };
            let (rt, http, old_tok, auth_path) = {
                let mut st = st_c.lock().unwrap();
                let old = st.auth_tokens.take();
                st.rewards.clear();
                let _ = st.auth_tx.send(None);
                let _ = st
                    .cmd_tx
                    .send(OrchestratorCommand::SetManageableRewards(HashSet::new()));
                let _ = st.cmd_tx.send(OrchestratorCommand::SetEventSubState {
                    active: false,
                    broadcaster_login: String::new(),
                });
                sync_auth_to_ui(&ui, &st);
                sync_rewards_to_ui(&ui, &st);
                (st.rt_handle.clone(), st.http.clone(), old, st.auth_path.clone())
            };
            TwitchAuthTokens::delete_file(&auth_path);
            if let Some(tok) = old_tok {
                rt.spawn(async move {
                    revoke_token(&http, &tok).await;
                });
            }
            ui.set_eventsub_connected(false);
            ui.set_eventsub_status("".into());
            ui.set_rewards_error("".into());
            ui.set_banner_is_error(false);
            ui.set_banner_text("Выход из аккаунта Twitch выполнен.".into());
        });
    }
    {
        let st_c = state.clone();
        let uw = ui.as_weak();
        ui.on_refresh_rewards(move || {
            spawn_load_rewards(&st_c, &uw);
        });
    }
    {
        let st_c = state.clone();
        let uw = ui.as_weak();
        ui.on_select_reward(move |reward_id, title| {
            let Some(ui) = uw.upgrade() else { return };
            let rid = reward_id.trim().to_string();
            let lbl = title.trim().to_string();
            let mut st = st_c.lock().unwrap();
            st.cfg.moderation.only_channel_points = true;
            if rid.is_empty() {
                st.cfg.moderation.only_reward_id = None;
                st.cfg.moderation.only_reward_label = None;
            } else {
                st.cfg.moderation.only_reward_id = Some(rid.clone());
                st.cfg.moderation.only_reward_label = if lbl.is_empty() { None } else { Some(lbl.clone()) };
            }
            save_and_push(&st);
            ui.set_only_channel_points(true);
            ui.set_only_reward_id(rid.into());
            ui.set_only_reward_label(lbl.into());
        });
    }
    {
        let st_c = state.clone();
        let uw = ui.as_weak();
        ui.on_create_reward(move |title, cost_str, prompt, require_input| {
            let Some(ui) = uw.upgrade() else { return };
            let cost: u64 = match cost_str.trim().parse::<u64>() {
                Ok(v) if v > 0 => v,
                _ => {
                    ui.set_banner_is_error(true);
                    ui.set_banner_text("Укажите корректную цену награды в баллах (число больше 0).".into());
                    return;
                }
            };
            let params = CreateRewardParams {
                title: title.to_string(),
                cost,
                prompt: prompt.to_string(),
                is_user_input_required: require_input,
                should_redemptions_skip_request_queue: false,
            };
            let (rt, http, auth_path, maybe_tok) = {
                let st = st_c.lock().unwrap();
                (st.rt_handle.clone(), st.http.clone(), st.auth_path.clone(), st.auth_tokens.clone())
            };
            let Some(tokens) = maybe_tok else {
                ui.set_banner_is_error(true);
                ui.set_banner_text("Сначала войдите в аккаунт Twitch.".into());
                return;
            };
            ui.set_rewards_loading(true);
            let st_in = st_c.clone();
            let uw_in = uw.clone();
            rt.spawn(async move {
                let res = create_custom_reward(&http, &auth_path, &tokens, &params).await;
                let _ = slint::invoke_from_event_loop(move || {
                    let Some(ui) = uw_in.upgrade() else { return };
                    ui.set_rewards_loading(false);
                    match res {
                        Ok((created, fresh_tok)) => {
                            let label = format!("{} ({} PTS)", created.title, created.cost);
                            {
                                let mut st = st_in.lock().unwrap();
                                st.auth_tokens = Some(fresh_tok.clone());
                                let _ = st.auth_tx.send(Some(fresh_tok));
                                st.rewards.insert(0, created.clone());
                                st.cfg.moderation.only_channel_points = true;
                                st.cfg.moderation.only_reward_id = Some(created.id.clone());
                                st.cfg.moderation.only_reward_label = Some(label.clone());
                                save_and_push(&st);
                                sync_rewards_to_ui(&ui, &st);
                            }
                            ui.set_only_channel_points(true);
                            ui.set_only_reward_id(created.id.into());
                            ui.set_only_reward_label(label.clone().into());
                            ui.set_rewards_error("".into());
                            ui.set_banner_is_error(false);
                            ui.set_banner_text(
                                format!("Награда «{label}» создана в Twitch и выбрана для озвучки (с авто-возвратом баллов).").into(),
                            );
                        }
                        Err(e) => {
                            ui.set_rewards_error(e.to_string().into());
                            ui.set_banner_is_error(true);
                            ui.set_banner_text(format!("{e}").into());
                        }
                    }
                });
            });
        });
    }
    {
        let st_c = state.clone();
        let uw = ui.as_weak();
        ui.on_toggle_reward_enabled(move |reward_id, is_enabled| {
            let Some(ui) = uw.upgrade() else { return };
            let (rt, http, auth_path, maybe_tok) = {
                let st = st_c.lock().unwrap();
                (st.rt_handle.clone(), st.http.clone(), st.auth_path.clone(), st.auth_tokens.clone())
            };
            let Some(tokens) = maybe_tok else { return };
            let rid = reward_id.to_string();
            ui.set_rewards_loading(true);
            let st_in = st_c.clone();
            let uw_in = uw.clone();
            rt.spawn(async move {
                let res = update_custom_reward_enabled(&http, &auth_path, &tokens, &rid, is_enabled).await;
                let _ = slint::invoke_from_event_loop(move || {
                    let Some(ui) = uw_in.upgrade() else { return };
                    ui.set_rewards_loading(false);
                    match res {
                        Ok(fresh_tok) => {
                            let mut st = st_in.lock().unwrap();
                            st.auth_tokens = Some(fresh_tok.clone());
                            let _ = st.auth_tx.send(Some(fresh_tok));
                            if let Some(r) = st.rewards.iter_mut().find(|r| r.id == rid) {
                                r.is_enabled = is_enabled;
                            }
                            sync_rewards_to_ui(&ui, &st);
                        }
                        Err(e) => {
                            ui.set_banner_is_error(true);
                            ui.set_banner_text(format!("{e}").into());
                        }
                    }
                });
            });
        });
    }
    {
        let st_c = state.clone();
        let uw = ui.as_weak();
        ui.on_delete_reward(move |reward_id| {
            let Some(ui) = uw.upgrade() else { return };
            let (rt, http, auth_path, maybe_tok) = {
                let st = st_c.lock().unwrap();
                (st.rt_handle.clone(), st.http.clone(), st.auth_path.clone(), st.auth_tokens.clone())
            };
            let Some(tokens) = maybe_tok else { return };
            let rid = reward_id.to_string();
            ui.set_rewards_loading(true);
            let st_in = st_c.clone();
            let uw_in = uw.clone();
            rt.spawn(async move {
                let res = delete_custom_reward(&http, &auth_path, &tokens, &rid).await;
                let _ = slint::invoke_from_event_loop(move || {
                    let Some(ui) = uw_in.upgrade() else { return };
                    ui.set_rewards_loading(false);
                    match res {
                        Ok(fresh_tok) => {
                            let mut st = st_in.lock().unwrap();
                            st.auth_tokens = Some(fresh_tok.clone());
                            let _ = st.auth_tx.send(Some(fresh_tok));
                            st.rewards.retain(|r| r.id != rid);
                            if st.cfg.moderation.only_reward_id.as_deref() == Some(rid.as_str()) {
                                st.cfg.moderation.only_reward_id = None;
                                st.cfg.moderation.only_reward_label = None;
                                ui.set_only_reward_id("".into());
                                ui.set_only_reward_label("".into());
                                save_and_push(&st);
                            }
                            sync_rewards_to_ui(&ui, &st);
                            ui.set_banner_is_error(false);
                            ui.set_banner_text("Награда удалена с канала Twitch.".into());
                        }
                        Err(e) => {
                            ui.set_banner_is_error(true);
                            ui.set_banner_text(format!("{e}").into());
                        }
                    }
                });
            });
        });
    }
    {
        let st_c = state.clone();
        let uw = ui.as_weak();
        ui.on_add_banned_word(move |w| {
            let Some(ui) = uw.upgrade() else { return };
            let mut st = st_c.lock().unwrap();
            let trimmed = w.trim().to_string();
            if !trimmed.is_empty() && !st.cfg.moderation.banned_words.contains(&trimmed) {
                st.cfg.moderation.banned_words.push(trimmed);
                save_and_push(&st);
                sync_safety_lists_to_ui(&ui, &st);
            }
        });
    }
    {
        let st_c = state.clone();
        let uw = ui.as_weak();
        ui.on_remove_banned_word(move |idx| {
            let Some(ui) = uw.upgrade() else { return };
            let mut st = st_c.lock().unwrap();
            if (idx as usize) < st.cfg.moderation.banned_words.len() {
                st.cfg.moderation.banned_words.remove(idx as usize);
                save_and_push(&st);
                sync_safety_lists_to_ui(&ui, &st);
            }
        });
    }
    {
        let st_c = state.clone();
        let uw = ui.as_weak();
        ui.on_add_blacklist_user(move |u| {
            let Some(ui) = uw.upgrade() else { return };
            let mut st = st_c.lock().unwrap();
            let login = u.trim().trim_start_matches('@').to_lowercase();
            if !login.is_empty() && !st.cfg.moderation.blacklist_users.contains(&login) {
                st.cfg.moderation.blacklist_users.push(login);
                save_and_push(&st);
                sync_safety_lists_to_ui(&ui, &st);
            }
        });
    }
    {
        let st_c = state.clone();
        let uw = ui.as_weak();
        ui.on_remove_blacklist_user(move |idx| {
            let Some(ui) = uw.upgrade() else { return };
            let mut st = st_c.lock().unwrap();
            if (idx as usize) < st.cfg.moderation.blacklist_users.len() {
                st.cfg.moderation.blacklist_users.remove(idx as usize);
                save_and_push(&st);
                sync_safety_lists_to_ui(&ui, &st);
            }
        });
    }
    {
        let st_c = state.clone();
        let uw = ui.as_weak();
        ui.on_add_whitelist_user(move |u| {
            let Some(ui) = uw.upgrade() else { return };
            let mut st = st_c.lock().unwrap();
            let login = u.trim().trim_start_matches('@').to_lowercase();
            if !login.is_empty() && !st.cfg.moderation.whitelist_users.contains(&login) {
                st.cfg.moderation.whitelist_users.push(login);
                save_and_push(&st);
                sync_safety_lists_to_ui(&ui, &st);
            }
        });
    }
    {
        let st_c = state.clone();
        let uw = ui.as_weak();
        ui.on_remove_whitelist_user(move |idx| {
            let Some(ui) = uw.upgrade() else { return };
            let mut st = st_c.lock().unwrap();
            if (idx as usize) < st.cfg.moderation.whitelist_users.len() {
                st.cfg.moderation.whitelist_users.remove(idx as usize);
                save_and_push(&st);
                sync_safety_lists_to_ui(&ui, &st);
            }
        });
    }

    // Audio & Hotkeys callbacks
    {
        let uw = ui.as_weak();
        ui.on_refresh_devices(move || {
            if let Some(ui) = uw.upgrade() {
                sync_devices_to_ui(&ui);
            }
        });
    }
    {
        let st_c = state.clone();
        ui.on_select_output_device(move |name| {
            let mut st = st_c.lock().unwrap();
            st.cfg.audio.output_device = if name.is_empty() {
                None
            } else {
                Some(name.to_string())
            };
            save_and_push(&st);
        });
    }
    {
        let st_c = state.clone();
        ui.on_select_monitor_device(move |name| {
            let mut st = st_c.lock().unwrap();
            st.cfg.audio.monitor_device = if name.is_empty() {
                None
            } else {
                Some(name.to_string())
            };
            save_and_push(&st);
        });
    }
    {
        let st_c = state.clone();
        let uw = ui.as_weak();
        ui.on_audio_changed(move || {
            let Some(ui) = uw.upgrade() else { return };
            let mut st = st_c.lock().unwrap();
            st.cfg.audio.monitor_enabled = ui.get_monitor_enabled();
            st.cfg.audio.volume = ui.get_volume();
            st.cfg.audio.monitor_volume = ui.get_monitor_volume();
            save_and_push(&st);
        });
    }
    {
        let st_c = state.clone();
        ui.on_test_audio(move || {
            let st = st_c.lock().unwrap();
            let _ = st.cmd_tx.send(OrchestratorCommand::PlayTestTone);
        });
    }
    {
        ui.on_open_vbcable_url(move || {
            let _ = open::that("https://vb-audio.com/Cable/");
        });
    }
    {
        let st_c = state.clone();
        let uw = ui.as_weak();
        ui.on_create_linux_sink(move || {
            let Some(ui) = uw.upgrade() else { return };
            match ensure_linux_virtual_sink() {
                Ok(name) => {
                    sync_devices_to_ui(&ui);
                    let mut st = st_c.lock().unwrap();
                    if let Some(found) = list_output_devices()
                        .into_iter()
                        .find(|d| d.is_virtual_cable || d.name.contains("ChatSynth"))
                    {
                        st.cfg.audio.output_device = Some(found.name.clone());
                        ui.set_output_device(found.name.into());
                        save_and_push(&st);
                    }
                    ui.set_banner_is_error(false);
                    ui.set_banner_text(format!("Создан виртуальный выход: {name}").into());
                }
                Err(e) => {
                    ui.set_banner_is_error(true);
                    ui.set_banner_text(format!("{e}").into());
                }
            }
        });
    }
    {
        let st_c = state.clone();
        let hk_c = hotkeys.clone();
        let uw = ui.as_weak();
        ui.on_apply_hotkeys(move || {
            let Some(ui) = uw.upgrade() else { return };
            let mut st = st_c.lock().unwrap();
            st.cfg.hotkeys.enabled = ui.get_hotkeys_enabled();
            st.cfg.hotkeys.skip = ui.get_hk_skip().to_string();
            st.cfg.hotkeys.pause = ui.get_hk_pause().to_string();
            st.cfg.hotkeys.panic = ui.get_hk_panic().to_string();
            let status = register_hotkeys(&mut hk_c.borrow_mut(), &st.cfg.hotkeys);
            ui.set_hotkeys_status(status.into());
            save_and_push(&st);
        });
    }
    {
        let st_c = state.clone();
        let uw = ui.as_weak();
        let tw = tray.as_weak();
        ui.on_tray_settings_changed(move || {
            let Some(ui) = uw.upgrade() else { return };
            let mut st = st_c.lock().unwrap();
            st.cfg.close_to_tray = ui.get_close_to_tray();
            st.cfg.start_minimized_to_tray = ui.get_start_minimized_to_tray();
            if let Some(tray) = tw.upgrade() {
                tray.set_tray_visible(st.cfg.close_to_tray);
                update_tray_tooltip(&tray, &ui);
            }
            save_and_push(&st);
        });
    }
    {
        let uw = ui.as_weak();
        let tw = tray.as_weak();
        let wv = window_visible.clone();
        ui.on_hide_to_tray(move || {
            let Some(ui) = uw.upgrade() else { return };
            wv.set(false);
            if let Some(tray) = tw.upgrade() {
                tray.set_tray_visible(true);
                tray.set_window_visible(false);
            }
            let _ = ui.hide();
        });
    }
    {
        ui.on_open_url(move |url| {
            let _ = open::that(url.as_str());
        });
    }
}

fn rescan_and_sync(ui: &AppWindow, state: &Arc<Mutex<SharedState>>) {
    let mut st = state.lock().unwrap();
    let mut models = scan_local_models(&st.voices_dir);
    st.local_engine
        .update_models(models.clone(), st.cfg.local.num_threads);
    for m in &mut models {
        if m.valid
            && let Err(e) = st.local_engine.probe_and_cache_model(m)
        {
            warn!("Probe model {} failed: {e}", m.id);
        }
    }
    st.local_voices = build_local_voice_options(&models);
    st.local_models = models;
    let _ = st
        .cmd_tx
        .send(OrchestratorCommand::SetLocalVoices(st.local_voices.clone()));
    sync_models_to_ui(ui, &st);
    sync_voices_to_ui(ui, &st);
    sync_catalog_to_ui(ui, &st);
}

fn handle_orchestrator_event(
    ui: &AppWindow,
    tray: Option<&ChatSynthTray>,
    state: &Arc<Mutex<SharedState>>,
    ev: OrchestratorEvent,
) {
    match ev {
        OrchestratorEvent::TwitchStatus {
            connected,
            channel: _,
            detail,
        } => {
            ui.set_connected(connected);
            ui.set_status_detail(detail.into());
            if let Some(t) = tray {
                update_tray_tooltip(t, ui);
            }
        }
        OrchestratorEvent::FeedAdd(item) => {
            let entry = FeedEntry {
                msg_id: item.msg_id.into(),
                user: item.display_name.into(),
                login: item.user_login.into(),
                text: item.text.into(),
                voice_label: item.voice_label.into(),
                status_kind: status_to_int(&item.status),
                status_label: status_to_label(&item.status).into(),
                reward_id: item.reward_id.unwrap_or_default().into(),
            };
            let mut st = state.lock().unwrap();
            st.feed.insert(0, entry);
            st.feed.truncate(MAX_FEED_ITEMS);
            let model = Rc::new(VecModel::from(st.feed.clone()));
            ui.set_feed(ModelRc::from(model));
        }
        OrchestratorEvent::FeedUpdateStatus { msg_id, status } => {
            let mut st = state.lock().unwrap();
            if let Some(row) = st.feed.iter_mut().find(|r| r.msg_id.as_str() == msg_id) {
                row.status_kind = status_to_int(&status);
                row.status_label = status_to_label(&status).into();
                let model = Rc::new(VecModel::from(st.feed.clone()));
                ui.set_feed(ModelRc::from(model));
            }
        }
        OrchestratorEvent::NowSpeaking(info) => match info {
            Some(i) => {
                ui.set_is_speaking(true);
                ui.set_now_user(i.display_name.into());
                ui.set_now_text(i.text.into());
                ui.set_now_voice(i.voice_label.into());
            }
            None => {
                ui.set_is_speaking(false);
                ui.set_now_user("".into());
                ui.set_now_text("".into());
                ui.set_now_voice("".into());
            }
        },
        OrchestratorEvent::QueueSize(sz) => {
            ui.set_queue_size(sz as i32);
        }
        OrchestratorEvent::PausedChanged(p) => {
            ui.set_paused(p);
            if let Some(t) = tray {
                t.set_paused(p);
                update_tray_tooltip(t, ui);
            }
        }
        OrchestratorEvent::RewardCaptured {
            reward_id,
            user,
            preview,
        } => {
            let short_preview: String = preview.chars().take(28).collect();
            let auto_label = if short_preview.is_empty() {
                format!("Награда от {user}")
            } else {
                format!("Награда от {user} («{short_preview}»)")
            };
            let mut st = state.lock().unwrap();
            st.capturing_reward = false;
            st.cfg.moderation.only_channel_points = true;
            st.cfg.moderation.only_reward_id = Some(reward_id.clone());
            st.cfg.moderation.only_reward_label = Some(auto_label.clone());
            save_and_push(&st);
            ui.set_capturing_reward(false);
            ui.set_only_channel_points(true);
            ui.set_only_reward_id(reward_id.clone().into());
            ui.set_only_reward_label(auto_label.into());
            ui.set_banner_is_error(false);
            ui.set_banner_text(
                format!("Поймана награда от {user} («{preview}»). ID: {reward_id} — режим «Только баллы» активирован.").into(),
            );
        }
        OrchestratorEvent::UpdateRedemption {
            reward_id,
            redemption_id,
            status,
        } => {
            let maybe = {
                let st = state.lock().unwrap();
                st.auth_tokens
                    .clone()
                    .map(|t| (st.rt_handle.clone(), st.http.clone(), st.auth_path.clone(), t))
            };
            if let Some((rt, http, auth_path, tokens)) = maybe {
                let st_c = state.clone();
                rt.spawn(async move {
                    match update_redemption_status(
                        &http,
                        &auth_path,
                        &tokens,
                        &reward_id,
                        &redemption_id,
                        status,
                    )
                    .await
                    {
                        Ok(fresh) => {
                            let mut st = st_c.lock().unwrap();
                            st.auth_tokens = Some(fresh.clone());
                            let _ = st.auth_tx.send(Some(fresh));
                        }
                        Err(e) => warn!("Failed to update redemption {redemption_id}: {e}"),
                    }
                });
            }
        }
        OrchestratorEvent::Notice(msg) => {
            ui.set_banner_is_error(false);
            ui.set_banner_text(msg.into());
        }
        OrchestratorEvent::Error(err) => {
            ui.set_banner_is_error(true);
            ui.set_banner_text(err.into());
        }
    }
}

fn status_to_int(s: &FeedStatus) -> i32 {
    match s {
        FeedStatus::Queued => 0,
        FeedStatus::Speaking => 1,
        FeedStatus::Spoken => 2,
        FeedStatus::Filtered(_) => 3,
        FeedStatus::Cancelled => 4,
        FeedStatus::Error(_) => 5,
    }
}

fn status_to_label(s: &FeedStatus) -> String {
    match s {
        FeedStatus::Queued => "в очереди".to_string(),
        FeedStatus::Speaking => "звучит".to_string(),
        FeedStatus::Spoken => "прочитано".to_string(),
        FeedStatus::Filtered(why) => why.clone(),
        FeedStatus::Cancelled => "отменено".to_string(),
        FeedStatus::Error(e) => format!("ошибка: {e}"),
    }
}

fn save_and_push(st: &SharedState) {
    if let Err(e) = st.cfg.save_default() {
        error!("Failed to save config: {e}");
    }
    let _ = st
        .cmd_tx
        .send(OrchestratorCommand::UpdateConfig(Box::new(st.cfg.clone())));
}

fn sync_all_to_ui(ui: &AppWindow, st: &SharedState) {
    ui.set_onboarding_done(st.cfg.onboarding_done);
    ui.set_close_to_tray(st.cfg.close_to_tray);
    ui.set_start_minimized_to_tray(st.cfg.start_minimized_to_tray);
    ui.set_channel_input(st.cfg.channel.clone().into());
    ui.set_is_linux(cfg!(target_os = "linux"));

    ui.set_only_channel_points(st.cfg.moderation.only_channel_points);
    ui.set_delay_secs(st.cfg.moderation.delay_secs as i32);
    ui.set_react_clearmsg(st.cfg.moderation.react_clearmsg);
    ui.set_react_clearchat(st.cfg.moderation.react_clearchat);
    ui.set_only_reward_id(
        st.cfg
            .moderation
            .only_reward_id
            .clone()
            .unwrap_or_default()
            .into(),
    );
    ui.set_only_reward_label(
        st.cfg
            .moderation
            .only_reward_label
            .clone()
            .unwrap_or_default()
            .into(),
    );
    ui.set_auto_manage_redemptions(st.cfg.moderation.auto_manage_redemptions);
    ui.set_reward_no_input_template(st.cfg.moderation.reward_no_input_template.clone().into());
    ui.set_access_level_idx(match st.cfg.moderation.access_level {
        AccessLevel::Everyone => 0,
        AccessLevel::Subscribers => 1,
        AccessLevel::Vips => 2,
        AccessLevel::Moderators => 3,
    });
    ui.set_min_bits(st.cfg.moderation.min_bits as i32);
    ui.set_only_highlighted(st.cfg.moderation.only_highlighted);
    ui.set_skip_first_msg(st.cfg.moderation.skip_first_msg);
    ui.set_banned_action_idx(match st.cfg.moderation.banned_word_action {
        BannedWordAction::Skip => 0,
        BannedWordAction::Beep => 1,
    });
    ui.set_check_nicknames(st.cfg.moderation.check_nicknames);
    ui.set_replace_urls(st.cfg.moderation.replace_urls);
    ui.set_strip_twitch_emotes(st.cfg.moderation.strip_twitch_emotes);
    ui.set_strip_third_party_emotes(st.cfg.moderation.strip_third_party_emotes);
    ui.set_skip_commands(st.cfg.moderation.skip_commands);
    ui.set_strip_leading_mention(st.cfg.moderation.strip_leading_mention);
    ui.set_strip_zalgo(st.cfg.moderation.strip_zalgo_and_invisible);
    ui.set_compress_repeats(st.cfg.moderation.compress_repeats);
    ui.set_speak_username(st.cfg.moderation.speak_username);
    ui.set_username_template(st.cfg.moderation.username_template.clone().into());
    ui.set_user_cooldown_secs(st.cfg.moderation.user_cooldown_secs as i32);
    ui.set_duplicate_window_secs(st.cfg.moderation.duplicate_window_secs as i32);
    ui.set_max_queue_len(st.cfg.moderation.max_queue_len as i32);
    ui.set_overflow_idx(match st.cfg.moderation.queue_overflow {
        QueueOverflow::DropOldest => 0,
        QueueOverflow::DropNewest => 1,
    });
    ui.set_max_msgs_per_min(st.cfg.moderation.max_msgs_per_minute as i32);
    ui.set_max_chars(st.cfg.moderation.max_chars as i32);

    ui.set_output_device(
        st.cfg
            .audio
            .output_device
            .clone()
            .unwrap_or_default()
            .into(),
    );
    ui.set_monitor_device(
        st.cfg
            .audio
            .monitor_device
            .clone()
            .unwrap_or_default()
            .into(),
    );
    ui.set_monitor_enabled(st.cfg.audio.monitor_enabled);
    ui.set_volume(st.cfg.audio.volume);
    ui.set_monitor_volume(st.cfg.audio.monitor_volume);
    ui.set_hotkeys_enabled(st.cfg.hotkeys.enabled);
    ui.set_hk_skip(st.cfg.hotkeys.skip.clone().into());
    ui.set_hk_pause(st.cfg.hotkeys.pause.clone().into());
    ui.set_hk_panic(st.cfg.hotkeys.panic.clone().into());

    sync_safety_lists_to_ui(ui, st);
    sync_voices_to_ui(ui, st);
    sync_models_to_ui(ui, st);
    sync_catalog_to_ui(ui, st);
    sync_devices_to_ui(ui);
}

fn sync_safety_lists_to_ui(ui: &AppWindow, st: &SharedState) {
    let bw: Vec<SharedString> = st
        .cfg
        .moderation
        .banned_words
        .iter()
        .map(SharedString::from)
        .collect();
    ui.set_banned_words(ModelRc::from(Rc::new(VecModel::from(bw))));

    let bl: Vec<SharedString> = st
        .cfg
        .moderation
        .blacklist_users
        .iter()
        .map(SharedString::from)
        .collect();
    ui.set_blacklist_users(ModelRc::from(Rc::new(VecModel::from(bl))));

    let wl: Vec<SharedString> = st
        .cfg
        .moderation
        .whitelist_users
        .iter()
        .map(SharedString::from)
        .collect();
    ui.set_whitelist_users(ModelRc::from(Rc::new(VecModel::from(wl))));
}

fn sync_voices_to_ui(ui: &AppWindow, st: &SharedState) {
    ui.set_engine_index(match st.cfg.engine {
        EngineKind::Yandex => 0,
        EngineKind::Local => 1,
    });
    ui.set_voice_mode_index(match st.cfg.voice_mode {
        VoiceMode::Single => 0,
        VoiceMode::Hash => 1,
        VoiceMode::Random => 2,
    });
    ui.set_yandex_emotion(st.cfg.yandex.emotion.clone().into());
    ui.set_dual_language(st.cfg.local.dual_language);
    ui.set_ru_single_voice(st.cfg.local.ru_single_voice.clone().into());
    ui.set_en_single_voice(st.cfg.local.en_single_voice.clone().into());

    let (all, disabled, single, overrides, speed) = match st.cfg.engine {
        EngineKind::Yandex => (
            yandex_voice_options(),
            &st.cfg.yandex.disabled_voices,
            &st.cfg.yandex.single_voice,
            &st.cfg.yandex.overrides,
            st.cfg.yandex.speed,
        ),
        EngineKind::Local => (
            st.local_voices.clone(),
            &st.cfg.local.disabled_voices,
            &st.cfg.local.single_voice,
            &st.cfg.local.overrides,
            st.cfg.local.speed,
        ),
    };
    ui.set_speed(speed);

    let rows: Vec<VoiceRow> = all
        .iter()
        .map(|v| VoiceRow {
            id: v.id.clone().into(),
            label: v.label.clone().into(),
            lang: match v.lang_hint {
                Some(TextLang::Ru) => "RU".into(),
                Some(TextLang::En) => "EN".into(),
                None => "".into(),
            },
            enabled: !disabled.contains(&v.id),
            is_single: single == &v.id,
        })
        .collect();
    ui.set_voices(ModelRc::from(Rc::new(VecModel::from(rows))));

    let mut ov_rows: Vec<OverrideRow> = overrides
        .iter()
        .map(|(login, vid)| {
            let label = match st.cfg.engine {
                EngineKind::Yandex => yandex_voice_label(vid).to_string(),
                EngineKind::Local => st
                    .local_voices
                    .iter()
                    .find(|v| &v.id == vid)
                    .map(|v| v.label.clone())
                    .unwrap_or_else(|| vid.clone()),
            };
            OverrideRow {
                login: login.clone().into(),
                voice_id: vid.clone().into(),
                voice_label: label.into(),
            }
        })
        .collect();
    ov_rows.sort_by(|a, b| a.login.cmp(&b.login));
    ui.set_overrides(ModelRc::from(Rc::new(VecModel::from(ov_rows))));
}

fn sync_models_to_ui(ui: &AppWindow, st: &SharedState) {
    let rows: Vec<LocalModelRow> = st
        .local_models
        .iter()
        .map(|m| LocalModelRow {
            id: m.id.clone().into(),
            name: m.display_name.clone().into(),
            kind: m.kind.label().into(),
            lang: match m.lang_hint {
                Some(TextLang::Ru) => "RU".into(),
                Some(TextLang::En) => "EN".into(),
                None => "Multi".into(),
            },
            speakers_count: m.num_speakers as i32,
            valid: m.valid,
            error_reason: m.error_reason.clone().unwrap_or_default().into(),
        })
        .collect();
    ui.set_local_models(ModelRc::from(Rc::new(VecModel::from(rows))));
}

fn sync_catalog_to_ui(ui: &AppWindow, st: &SharedState) {
    let query = ui.get_search_query().to_lowercase();
    let lang = ui.get_lang_filter().to_string();
    let installed_ids: HashSet<&str> = st.local_models.iter().map(|m| m.id.as_str()).collect();

    let rows: Vec<CatalogRow> = st
        .catalog
        .iter()
        .filter(|e| lang == "all" || e.lang_code == lang)
        .filter(|e| query.is_empty() || e.name.to_lowercase().contains(&query))
        .take(80)
        .map(|e| {
            let mb = e.size_bytes as f64 / (1024.0 * 1024.0);
            CatalogRow {
                name: e.name.clone().into(),
                filename: e.filename.clone().into(),
                url: e.url.clone().into(),
                size_label: format!("{mb:.1} МБ").into(),
                lang_code: e.lang_code.to_uppercase().into(),
                kind_label: e.kind_label.clone().into(),
                license_note: e.license_note.clone().into(),
                installed: installed_ids.contains(e.name.as_str()),
            }
        })
        .collect();
    ui.set_catalog(ModelRc::from(Rc::new(VecModel::from(rows))));
}

fn sync_devices_to_ui(ui: &AppWindow) {
    let devs = list_output_devices();
    let has_vc = devs.iter().any(|d| d.is_virtual_cable);
    ui.set_has_virtual_cable(has_vc);
    let rows: Vec<DeviceRow> = devs
        .into_iter()
        .map(|d| DeviceRow {
            name: d.name.into(),
            is_default: d.is_default,
            is_virtual: d.is_virtual_cable,
        })
        .collect();
    ui.set_devices(ModelRc::from(Rc::new(VecModel::from(rows))));
}

fn pull_safety_from_ui(ui: &AppWindow, m: &mut chatsynth_core::config::ModerationConfig) {
    m.delay_secs = ui.get_delay_secs().max(0) as u64;
    m.react_clearmsg = ui.get_react_clearmsg();
    m.react_clearchat = ui.get_react_clearchat();
    m.only_channel_points = ui.get_only_channel_points();
    let rid = ui.get_only_reward_id().trim().to_string();
    m.only_reward_id = if rid.is_empty() { None } else { Some(rid) };
    let rlbl = ui.get_only_reward_label().trim().to_string();
    m.only_reward_label = if rlbl.is_empty() { None } else { Some(rlbl) };
    m.auto_manage_redemptions = ui.get_auto_manage_redemptions();
    m.reward_no_input_template = ui.get_reward_no_input_template().to_string();
    m.access_level = match ui.get_access_level_idx() {
        1 => AccessLevel::Subscribers,
        2 => AccessLevel::Vips,
        3 => AccessLevel::Moderators,
        _ => AccessLevel::Everyone,
    };
    m.min_bits = ui.get_min_bits().max(0) as u32;
    m.only_highlighted = ui.get_only_highlighted();
    m.skip_first_msg = ui.get_skip_first_msg();
    m.banned_word_action = if ui.get_banned_action_idx() == 1 {
        BannedWordAction::Beep
    } else {
        BannedWordAction::Skip
    };
    m.check_nicknames = ui.get_check_nicknames();
    m.replace_urls = ui.get_replace_urls();
    m.strip_twitch_emotes = ui.get_strip_twitch_emotes();
    m.strip_third_party_emotes = ui.get_strip_third_party_emotes();
    m.skip_commands = ui.get_skip_commands();
    m.strip_leading_mention = ui.get_strip_leading_mention();
    m.strip_zalgo_and_invisible = ui.get_strip_zalgo();
    m.compress_repeats = ui.get_compress_repeats();
    m.speak_username = ui.get_speak_username();
    m.username_template = ui.get_username_template().to_string();
    m.user_cooldown_secs = ui.get_user_cooldown_secs().max(0) as u64;
    m.duplicate_window_secs = ui.get_duplicate_window_secs().max(0) as u64;
    m.max_queue_len = ui.get_max_queue_len().max(1) as usize;
    m.queue_overflow = if ui.get_overflow_idx() == 1 {
        QueueOverflow::DropNewest
    } else {
        QueueOverflow::DropOldest
    };
    m.max_msgs_per_minute = ui.get_max_msgs_per_min().max(0) as usize;
    m.max_chars = ui.get_max_chars().max(10) as usize;
}

fn idx_to_voice_mode(idx: i32) -> VoiceMode {
    match idx {
        0 => VoiceMode::Single,
        2 => VoiceMode::Random,
        _ => VoiceMode::Hash,
    }
}

fn sync_auth_to_ui(ui: &AppWindow, st: &SharedState) {
    match &st.auth_tokens {
        Some(tok) => {
            ui.set_oauth_logged_in(true);
            ui.set_oauth_user_login(tok.login.clone().into());
        }
        None => {
            ui.set_oauth_logged_in(false);
            ui.set_oauth_user_login("".into());
        }
    }
}

fn sync_rewards_to_ui(ui: &AppWindow, st: &SharedState) {
    let rows: Vec<RewardRow> = st
        .rewards
        .iter()
        .map(|r| RewardRow {
            id: r.id.clone().into(),
            title: r.title.clone().into(),
            cost: r.cost.min(i32::MAX as u64) as i32,
            prompt: r.prompt.clone().into(),
            is_enabled: r.is_enabled,
            is_user_input_required: r.is_user_input_required,
            is_manageable: r.is_manageable,
        })
        .collect();
    ui.set_twitch_rewards(ModelRc::from(Rc::new(VecModel::from(rows))));

    let manageable: HashSet<String> = st
        .rewards
        .iter()
        .filter(|r| r.is_manageable)
        .map(|r| r.id.clone())
        .collect();
    let _ = st
        .cmd_tx
        .send(OrchestratorCommand::SetManageableRewards(manageable));
}

fn spawn_load_rewards(state: &Arc<Mutex<SharedState>>, ui_weak: &slint::Weak<AppWindow>) {
    let (rt, http, auth_path, maybe_tok) = {
        let st = state.lock().unwrap();
        (
            st.rt_handle.clone(),
            st.http.clone(),
            st.auth_path.clone(),
            st.auth_tokens.clone(),
        )
    };
    let Some(tokens) = maybe_tok else {
        return;
    };
    if let Some(ui) = ui_weak.upgrade() {
        ui.set_rewards_loading(true);
        ui.set_rewards_error("".into());
    }
    let st_in = state.clone();
    let uw_in = ui_weak.clone();
    rt.spawn(async move {
        let res = list_custom_rewards(&http, &auth_path, &tokens).await;
        let _ = slint::invoke_from_event_loop(move || {
            let Some(ui) = uw_in.upgrade() else { return };
            ui.set_rewards_loading(false);
            match res {
                Ok((rewards, fresh_tok)) => {
                    let mut st = st_in.lock().unwrap();
                    st.auth_tokens = Some(fresh_tok.clone());
                    let _ = st.auth_tx.send(Some(fresh_tok));
                    st.rewards = rewards;
                    // Refresh bound reward label if bound reward exists in channel list
                    if let Some(bound_id) = st.cfg.moderation.only_reward_id.clone()
                        && let Some(found) = st.rewards.iter().find(|r| r.id == bound_id)
                    {
                        let lbl = format!("{} ({} PTS)", found.title, found.cost);
                        st.cfg.moderation.only_reward_label = Some(lbl.clone());
                        ui.set_only_reward_label(lbl.into());
                    }
                    sync_rewards_to_ui(&ui, &st);
                    ui.set_rewards_error("".into());
                }
                Err(e) => {
                    ui.set_rewards_error(e.to_string().into());
                }
            }
        });
    });
}
