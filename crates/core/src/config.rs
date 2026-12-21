use anyhow::{Context, Result};
use directories::ProjectDirs;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum EngineKind {
    #[default]
    Yandex,
    Local,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum VoiceMode {
    Single,
    #[default]
    Hash,
    Random,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum AccessLevel {
    #[default]
    Everyone,
    Subscribers,
    Vips,
    Moderators,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum BannedWordAction {
    #[default]
    Skip,
    Beep,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum QueueOverflow {
    #[default]
    DropOldest,
    DropNewest,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct YandexConfig {
    pub single_voice: String,
    /// Voices excluded from Hash/Random pools (empty = all enabled).
    pub disabled_voices: Vec<String>,
    /// Manual per-chatter voice overrides (lowercased login -> voice_id).
    pub overrides: HashMap<String, String>,
    pub speed: f32,
    pub emotion: String,
}

impl Default for YandexConfig {
    fn default() -> Self {
        Self {
            single_voice: "shitova.us".to_string(),
            disabled_voices: Vec::new(),
            overrides: HashMap::new(),
            speed: 1.0,
            emotion: "neutral".to_string(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct LocalConfig {
    pub single_voice: String,
    /// Voices excluded from Hash/Random pools (empty = all enabled).
    pub disabled_voices: Vec<String>,
    /// Separate RU and EN voices for mixed-language chat messages.
    pub dual_language: bool,
    pub ru_single_voice: String,
    pub en_single_voice: String,
    pub overrides: HashMap<String, String>,
    pub ru_overrides: HashMap<String, String>,
    pub en_overrides: HashMap<String, String>,
    pub speed: f32,
    pub num_threads: i32,
}

impl Default for LocalConfig {
    fn default() -> Self {
        Self {
            single_voice: String::new(),
            disabled_voices: Vec::new(),
            dual_language: false,
            ru_single_voice: String::new(),
            en_single_voice: String::new(),
            overrides: HashMap::new(),
            ru_overrides: HashMap::new(),
            en_overrides: HashMap::new(),
            speed: 1.0,
            num_threads: 2,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct AudioConfig {
    pub output_device: Option<String>,
    pub monitor_device: Option<String>,
    pub monitor_enabled: bool,
    pub volume: f32,
    pub monitor_volume: f32,
}

impl Default for AudioConfig {
    fn default() -> Self {
        Self {
            output_device: None,
            monitor_device: None,
            monitor_enabled: false,
            volume: 0.9,
            monitor_volume: 0.7,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct ModerationConfig {
    pub delay_secs: u64,
    pub react_clearmsg: bool,
    pub react_clearchat: bool,
    pub access_level: AccessLevel,
    /// Only read messages redeemed via Twitch Channel Points.
    pub only_channel_points: bool,
    /// Optional specific reward UUID when `only_channel_points` is enabled.
    pub only_reward_id: Option<String>,
    /// Optional human-readable label for the bound reward (e.g. "Озвучка 500 баллов").
    pub only_reward_label: Option<String>,
    /// Auto-fulfill spoken redemptions and refund (`CANCELED`) filtered/cancelled ones
    /// for rewards created by this application.
    pub auto_manage_redemptions: bool,
    /// Speech template for Channel Points rewards that do not require viewer text input.
    pub reward_no_input_template: String,
    pub min_bits: u32,
    pub only_highlighted: bool,
    pub skip_first_msg: bool,
    pub blacklist_users: Vec<String>,
    pub whitelist_users: Vec<String>,
    /// Empty by default; user configures their own words or `/regex/` patterns.
    pub banned_words: Vec<String>,
    pub banned_word_action: BannedWordAction,
    pub check_nicknames: bool,
    pub bad_nick_replacement: String,
    pub replace_urls: bool,
    pub url_replacement: String,
    pub strip_twitch_emotes: bool,
    pub strip_third_party_emotes: bool,
    pub skip_commands: bool,
    pub strip_leading_mention: bool,
    pub strip_zalgo_and_invisible: bool,
    pub compress_repeats: bool,
    pub max_chars: usize,
    pub max_words: usize,
    pub speak_username: bool,
    pub username_template: String,
    pub user_cooldown_secs: u64,
    pub duplicate_window_secs: u64,
    pub max_queue_len: usize,
    pub queue_overflow: QueueOverflow,
    pub max_msgs_per_minute: usize,
}

impl Default for ModerationConfig {
    fn default() -> Self {
        Self {
            delay_secs: 4,
            react_clearmsg: true,
            react_clearchat: true,
            access_level: AccessLevel::Everyone,
            only_channel_points: false,
            only_reward_id: None,
            only_reward_label: None,
            auto_manage_redemptions: true,
            reward_no_input_template: "{user} активировал награду {reward}".to_string(),
            min_bits: 0,
            only_highlighted: false,
            skip_first_msg: false,
            blacklist_users: default_bot_blacklist(),
            whitelist_users: Vec::new(),
            banned_words: Vec::new(),
            banned_word_action: BannedWordAction::Skip,
            check_nicknames: true,
            bad_nick_replacement: "кто-то".to_string(),
            replace_urls: true,
            url_replacement: "ссылка".to_string(),
            strip_twitch_emotes: true,
            strip_third_party_emotes: true,
            skip_commands: true,
            strip_leading_mention: true,
            strip_zalgo_and_invisible: true,
            compress_repeats: true,
            max_chars: 250,
            max_words: 40,
            speak_username: true,
            username_template: "{user} говорит: {text}".to_string(),
            user_cooldown_secs: 5,
            duplicate_window_secs: 30,
            max_queue_len: 20,
            queue_overflow: QueueOverflow::DropOldest,
            max_msgs_per_minute: 30,
        }
    }
}

pub fn default_bot_blacklist() -> Vec<String> {
    [
        "nightbot",
        "streamelements",
        "moobot",
        "fossabot",
        "streamlabs",
        "wizebot",
        "botisimo",
        "kofistreambot",
        "sery_bot",
        "soundalerts",
    ]
    .into_iter()
    .map(str::to_string)
    .collect()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct HotkeyConfig {
    pub enabled: bool,
    pub skip: String,
    pub pause: String,
    pub panic: String,
}

impl Default for HotkeyConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            skip: "Ctrl+Shift+F9".to_string(),
            pause: "Ctrl+Shift+F10".to_string(),
            panic: "Ctrl+Shift+F12".to_string(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct AppConfig {
    pub onboarding_done: bool,
    /// Hide the main window to the system tray instead of exiting when closed.
    pub close_to_tray: bool,
    /// Start hidden in the system tray when `close_to_tray` and `onboarding_done` are enabled.
    pub start_minimized_to_tray: bool,
    /// Optional custom Twitch Public App Client ID override (defaults to built-in ChatSynth ID).
    pub twitch_client_id: Option<String>,
    pub channel: String,
    pub engine: EngineKind,
    pub voice_mode: VoiceMode,
    pub yandex: YandexConfig,
    pub local: LocalConfig,
    pub audio: AudioConfig,
    pub moderation: ModerationConfig,
    pub hotkeys: HotkeyConfig,
}

impl AppConfig {
    pub fn project_dirs() -> Option<ProjectDirs> {
        ProjectDirs::from("dev", "chatsynth", "chatsynth")
    }

    pub fn default_config_path() -> Result<PathBuf> {
        let dirs = Self::project_dirs()
            .context("Failed to determine platform config directory")?;
        Ok(dirs.config_dir().join("config.toml"))
    }

    pub fn default_auth_path() -> Result<PathBuf> {
        let dirs = Self::project_dirs()
            .context("Failed to determine platform config directory")?;
        Ok(dirs.config_dir().join("twitch_auth.json"))
    }

    pub fn default_voices_dir() -> Result<PathBuf> {
        let dirs = Self::project_dirs()
            .context("Failed to determine platform data directory")?;
        Ok(dirs.data_dir().join("voices"))
    }

    pub fn default_catalog_cache_path() -> Result<PathBuf> {
        let dirs = Self::project_dirs()
            .context("Failed to determine platform cache directory")?;
        Ok(dirs.cache_dir().join("tts-models-catalog.json"))
    }

    pub fn load_from(path: &Path) -> Result<Self> {
        if !path.exists() {
            return Ok(Self::default());
        }
        let raw = std::fs::read_to_string(path)
            .with_context(|| format!("Failed to read config from {}", path.display()))?;
        let mut cfg: Self = toml::from_str(&raw)
            .with_context(|| format!("Failed to parse TOML config at {}", path.display()))?;
        cfg.normalize();
        Ok(cfg)
    }

    pub fn load_default() -> Result<Self> {
        let path = Self::default_config_path()?;
        Self::load_from(&path)
    }

    pub fn save_to(&self, path: &Path) -> Result<()> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)
                .with_context(|| format!("Failed to create config dir {}", parent.display()))?;
        }
        let toml_str = toml::to_string_pretty(self).context("Failed to serialize config")?;
        let tmp_path = path.with_extension("toml.tmp");
        std::fs::write(&tmp_path, toml_str)
            .with_context(|| format!("Failed to write temp config {}", tmp_path.display()))?;
        std::fs::rename(&tmp_path, path)
            .with_context(|| format!("Failed to move temp config to {}", path.display()))?;
        Ok(())
    }

    pub fn save_default(&self) -> Result<()> {
        let path = Self::default_config_path()?;
        self.save_to(&path)
    }

    pub fn normalize(&mut self) {
        self.channel = normalize_channel(&self.channel);
        self.yandex.speed = self.yandex.speed.clamp(0.5, 2.5);
        self.local.speed = self.local.speed.clamp(0.5, 2.5);
        self.audio.volume = self.audio.volume.clamp(0.0, 2.0);
        self.audio.monitor_volume = self.audio.monitor_volume.clamp(0.0, 2.0);
        self.moderation.delay_secs = self.moderation.delay_secs.min(60);
        if let Some(id) = &self.moderation.only_reward_id {
            let trimmed = id.trim().to_string();
            self.moderation.only_reward_id = if trimmed.is_empty() {
                None
            } else {
                Some(trimmed)
            };
        }
        for u in &mut self.moderation.blacklist_users {
            *u = u.trim().trim_start_matches('@').to_lowercase();
        }
        self.moderation.blacklist_users.retain(|u| !u.is_empty());
        for u in &mut self.moderation.whitelist_users {
            *u = u.trim().trim_start_matches('@').to_lowercase();
        }
        self.moderation.whitelist_users.retain(|u| !u.is_empty());
    }
}

/// Normalizes a Twitch channel input (accepts `@channel`, `#channel`, or `https://twitch.tv/channel`).
pub fn normalize_channel(input: &str) -> String {
    let s = input.trim();
    let s = s
        .strip_prefix("https://www.twitch.tv/")
        .or_else(|| s.strip_prefix("https://twitch.tv/"))
        .or_else(|| s.strip_prefix("http://www.twitch.tv/"))
        .or_else(|| s.strip_prefix("http://twitch.tv/"))
        .unwrap_or(s);
    let s = s.trim_start_matches(|c: char| c == '@' || c == '#' || c.is_whitespace());
    let s = s.split(['/', '?', '#']).next().unwrap_or(s);
    s.trim_matches(|c: char| c == '@' || c == '#' || c.is_whitespace())
        .to_lowercase()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_banned_words_is_empty() {
        let cfg = AppConfig::default();
        assert!(cfg.moderation.banned_words.is_empty());
        assert!(!cfg.moderation.only_channel_points);
        assert!(cfg.moderation.strip_third_party_emotes);
        assert!(cfg.moderation.blacklist_users.contains(&"nightbot".to_string()));
    }

    #[test]
    fn normalize_channel_handles_urls_and_prefixes() {
        assert_eq!(normalize_channel("  @Sewsnek  "), "sewsnek");
        assert_eq!(normalize_channel("#Sewsnek"), "sewsnek");
        assert_eq!(normalize_channel("https://www.twitch.tv/Sewsnek?foo=bar"), "sewsnek");
        assert_eq!(normalize_channel("https://twitch.tv/sewsnek/about"), "sewsnek");
    }

    #[test]
    fn config_roundtrip_toml() {
        let dir = std::env::temp_dir().join(format!("chatsynth_cfg_test_{}", std::process::id()));
        let path = dir.join("config.toml");
        let mut cfg = AppConfig {
            channel: "TestChannel".to_string(),
            close_to_tray: true,
            start_minimized_to_tray: true,
            ..Default::default()
        };
        cfg.moderation.only_channel_points = true;
        cfg.moderation.only_reward_id = Some("abc-123".to_string());
        cfg.normalize();
        cfg.save_to(&path).unwrap();

        let loaded = AppConfig::load_from(&path).unwrap();
        assert_eq!(loaded.channel, "testchannel");
        assert!(loaded.close_to_tray);
        assert!(loaded.start_minimized_to_tray);
        assert!(loaded.moderation.only_channel_points);
        assert_eq!(loaded.moderation.only_reward_id.as_deref(), Some("abc-123"));
        let _ = std::fs::remove_dir_all(&dir);
    }
}
