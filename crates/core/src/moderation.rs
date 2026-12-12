use crate::config::{AccessLevel, BannedWordAction, ModerationConfig};
use crate::twitch::{ChatMessage, EmoteRange};
use regex::{Regex, RegexBuilder};
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::LazyLock;
use std::time::{Duration, Instant};
use unicode_normalization::UnicodeNormalization;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FilterReason {
    BlacklistedUser,
    ChannelPointsRequired,
    WrongRewardId,
    AccessLevelRestricted,
    InsufficientBits,
    NotHighlighted,
    FirstMessageSkipped,
    CommandSkipped,
    BannedWord,
    EmptyAfterCleaning,
    UserCooldown,
    DuplicateMessage,
    RateLimited,
}

impl FilterReason {
    pub fn label_ru(&self) -> &'static str {
        match self {
            Self::BlacklistedUser => "в чёрном списке",
            Self::ChannelPointsRequired => "нужны баллы канала",
            Self::WrongRewardId => "другая награда",
            Self::AccessLevelRestricted => "ограничение по роли",
            Self::InsufficientBits => "мало битсов",
            Self::NotHighlighted => "не выделено",
            Self::FirstMessageSkipped => "первое сообщение",
            Self::CommandSkipped => "команда бота",
            Self::BannedWord => "запрещённое слово",
            Self::EmptyAfterCleaning => "пусто после очистки",
            Self::UserCooldown => "кулдаун юзера",
            Self::DuplicateMessage => "дубликат",
            Self::RateLimited => "лимит сообщений/мин",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ModerationOutcome {
    Accepted {
        cleaned_text: String,
        speak_text: String,
        effective_user: String,
        beeped: bool,
    },
    Filtered(FilterReason),
}

enum CompiledRule {
    Word { skeleton: String },
    Regex(Regex),
}

pub struct BannedWordMatcher {
    rules: Vec<CompiledRule>,
}

impl BannedWordMatcher {
    pub fn compile(patterns: &[String]) -> Self {
        let mut rules = Vec::new();
        for raw in patterns {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                continue;
            }
            if trimmed.len() >= 2 && trimmed.starts_with('/') && trimmed.ends_with('/') {
                let inner = &trimmed[1..trimmed.len() - 1];
                if let Ok(re) = RegexBuilder::new(inner).case_insensitive(true).build() {
                    rules.push(CompiledRule::Regex(re));
                }
            } else {
                let skeleton = normalize_skeleton(trimmed);
                if !skeleton.is_empty() {
                    rules.push(CompiledRule::Word { skeleton });
                }
            }
        }
        Self { rules }
    }

    pub fn is_empty(&self) -> bool {
        self.rules.is_empty()
    }

    pub fn matches(&self, text: &str) -> bool {
        if self.rules.is_empty() {
            return false;
        }
        let skeleton = normalize_skeleton(text);
        let tokens: Vec<String> = text
            .split_whitespace()
            .map(normalize_skeleton)
            .filter(|s| !s.is_empty())
            .collect();

        for rule in &self.rules {
            match rule {
                CompiledRule::Regex(re) => {
                    if re.is_match(text) {
                        return true;
                    }
                }
                CompiledRule::Word { skeleton: pat } => {
                    if tokens.iter().any(|t| t == pat || t.contains(pat.as_str())) {
                        return true;
                    }
                    if skeleton.contains(pat.as_str()) {
                        return true;
                    }
                }
            }
        }
        false
    }

    /// Replaces matched tokens or regex matches with `"бип"`. Returns `(new_text, changed)`.
    pub fn censor_beep(&self, text: &str) -> (String, bool) {
        if self.rules.is_empty() {
            return (text.to_string(), false);
        }
        let mut current = text.to_string();
        let mut changed = false;

        for rule in &self.rules {
            if let CompiledRule::Regex(re) = rule
                && re.is_match(&current)
            {
                current = re.replace_all(&current, "бип").into_owned();
                changed = true;
            }
        }

        let word_pats: Vec<&str> = self
            .rules
            .iter()
            .filter_map(|r| match r {
                CompiledRule::Word { skeleton } => Some(skeleton.as_str()),
                CompiledRule::Regex(_) => None,
            })
            .collect();

        if !word_pats.is_empty() {
            let raw_tokens: Vec<&str> = current.split_whitespace().collect();
            let skel_tokens: Vec<String> =
                raw_tokens.iter().map(|t| normalize_skeleton(t)).collect();
            let mut censored = vec![false; raw_tokens.len()];

            for i in 0..raw_tokens.len() {
                if word_pats
                    .iter()
                    .any(|p| !skel_tokens[i].is_empty() && skel_tokens[i].contains(p))
                {
                    censored[i] = true;
                    changed = true;
                    continue;
                }
                // Detect spaced-out evasion across up to 6 short tokens (e.g. "с п а м")
                let mut joined = String::new();
                for j in i..(i + 6).min(raw_tokens.len()) {
                    if skel_tokens[j].len() > 2 && j > i {
                        break;
                    }
                    joined.push_str(&skel_tokens[j]);
                    if j > i && word_pats.iter().any(|p| joined == *p || joined.contains(p)) {
                        for flag in &mut censored[i..=j] {
                            *flag = true;
                        }
                        changed = true;
                        break;
                    }
                }
            }

            if changed {
                let mut rebuilt = Vec::with_capacity(raw_tokens.len());
                let mut prev_beep = false;
                for (tok, is_bad) in raw_tokens.into_iter().zip(censored) {
                    if is_bad {
                        if !prev_beep {
                            rebuilt.push("бип");
                            prev_beep = true;
                        }
                    } else {
                        rebuilt.push(tok);
                        prev_beep = false;
                    }
                }
                current = rebuilt.join(" ");
            }
        }

        (current, changed)
    }
}

/// Normalizes text to a lowercase, homoglyph-folded, separator-free skeleton
/// with collapsed repeated characters to catch obfuscation attempts.
pub fn normalize_skeleton(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut prev: Option<char> = None;
    for ch in input.nfkc() {
        if is_combining_or_invisible(ch) {
            continue;
        }
        let mapped = fold_homoglyph_and_leet(ch);
        if let Some(c) = mapped
            && c.is_alphanumeric()
            && prev != Some(c)
        {
            out.push(c);
            prev = Some(c);
        }
    }
    out
}

fn fold_homoglyph_and_leet(ch: char) -> Option<char> {
    let lower = ch.to_lowercase().next()?;
    let c = match lower {
        'ё' => 'е',
        'й' => 'и',
        // Latin & common leet -> Cyrillic canonical skeleton
        'a' | '@' => 'а',
        'b' => 'в',
        'c' => 'с',
        'e' => 'е',
        'h' => 'н',
        'k' => 'к',
        'm' => 'м',
        'o' | '0' => 'о',
        'p' => 'р',
        't' => 'т',
        'x' => 'х',
        'y' => 'у',
        '3' => 'з',
        '4' => 'ч',
        '6' => 'б',
        '$' => 'с',
        '1' => 'и',
        other => other,
    };
    Some(c)
}

fn is_combining_or_invisible(ch: char) -> bool {
    unicode_normalization::char::is_combining_mark(ch)
        || matches!(
            ch,
            '\u{00AD}'
                | '\u{034F}'
                | '\u{061C}'
                | '\u{115F}'
                | '\u{1160}'
                | '\u{17B4}'
                | '\u{17B5}'
                | '\u{180E}'
                | '\u{200B}'..='\u{200F}'
                | '\u{202A}'..='\u{202E}'
                | '\u{2060}'..='\u{206F}'
                | '\u{3164}'
                | '\u{FE00}'..='\u{FE0F}'
                | '\u{FEFF}'
                | '\u{FFA0}'
                | '\u{E0000}'..='\u{E007F}'
        )
        || (ch.is_control() && !ch.is_whitespace())
}

static URL_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"(?ix)
        (?:https?://\S+)
        |(?:www\.\S+)
        |(?:\b[a-z0-9-]+\.(?:com|ru|org|net|io|tv|gg|me|xyz|info|biz|dev|ai|co|uk|de|ua|by|kz|su|club|online|shop|store|site|link|ly|cc|be|to)(?:/\S*)?\b)
        |(?:\b(?:\d{1,3}\.){3}\d{1,3}(?::\d+)?(?:/\S*)?\b)
        ",
    )
    .expect("valid URL regex")
});

static LEADING_MENTION_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^@[A-Za-z0-9_]+[,:]?\s*").expect("valid mention regex"));

static LONG_DIGITS_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\d{7,}").expect("valid digits regex"));

pub struct ModerationPipeline {
    last_user_msg: HashMap<String, Instant>,
    recent_texts: VecDeque<(Instant, String)>,
    msg_timestamps: VecDeque<Instant>,
    cached_patterns: Vec<String>,
    matcher: BannedWordMatcher,
}

impl Default for ModerationPipeline {
    fn default() -> Self {
        Self::new(&[])
    }
}

impl ModerationPipeline {
    pub fn new(banned_words: &[String]) -> Self {
        Self {
            last_user_msg: HashMap::new(),
            recent_texts: VecDeque::new(),
            msg_timestamps: VecDeque::new(),
            cached_patterns: banned_words.to_vec(),
            matcher: BannedWordMatcher::compile(banned_words),
        }
    }

    fn ensure_matcher(&mut self, patterns: &[String]) {
        if self.cached_patterns != patterns {
            self.cached_patterns = patterns.to_vec();
            self.matcher = BannedWordMatcher::compile(patterns);
        }
    }

    pub fn process(
        &mut self,
        msg: &ChatMessage,
        third_party_emotes: &HashSet<String>,
        cfg: &ModerationConfig,
    ) -> ModerationOutcome {
        self.process_at(msg, third_party_emotes, cfg, Instant::now())
    }

    pub fn process_at(
        &mut self,
        msg: &ChatMessage,
        third_party_emotes: &HashSet<String>,
        cfg: &ModerationConfig,
        now: Instant,
    ) -> ModerationOutcome {
        self.ensure_matcher(&cfg.banned_words);

        let login = msg.login.to_lowercase();
        if cfg.blacklist_users.iter().any(|u| u == &login) {
            return ModerationOutcome::Filtered(FilterReason::BlacklistedUser);
        }

        // Channel Points mode acts as a global source filter.
        if cfg.only_channel_points {
            let Some(reward_id) = &msg.custom_reward_id else {
                return ModerationOutcome::Filtered(FilterReason::ChannelPointsRequired);
            };
            if let Some(required_id) = &cfg.only_reward_id
                && !required_id.is_empty()
                && reward_id != required_id
            {
                return ModerationOutcome::Filtered(FilterReason::WrongRewardId);
            }
        }

        let is_whitelisted = cfg.whitelist_users.iter().any(|u| u == &login);

        if !is_whitelisted {
            if !passes_access_level(msg, cfg.access_level) {
                return ModerationOutcome::Filtered(FilterReason::AccessLevelRestricted);
            }
            if cfg.min_bits > 0 && msg.bits < cfg.min_bits {
                return ModerationOutcome::Filtered(FilterReason::InsufficientBits);
            }
            if cfg.only_highlighted && !msg.is_highlighted {
                return ModerationOutcome::Filtered(FilterReason::NotHighlighted);
            }
            if cfg.skip_first_msg && msg.is_first_msg {
                return ModerationOutcome::Filtered(FilterReason::FirstMessageSkipped);
            }
        }

        let mut text = msg.text.clone();
        if cfg.skip_commands && text.trim_start().starts_with('!') {
            return ModerationOutcome::Filtered(FilterReason::CommandSkipped);
        }

        if cfg.strip_twitch_emotes && !msg.emote_ranges.is_empty() {
            text = strip_char_ranges(&text, &msg.emote_ranges);
        }

        if cfg.strip_third_party_emotes && !third_party_emotes.is_empty() {
            text = text
                .split_whitespace()
                .filter(|tok| !third_party_emotes.contains(*tok))
                .collect::<Vec<_>>()
                .join(" ");
        }

        if cfg.strip_zalgo_and_invisible {
            text = text
                .chars()
                .filter(|&c| !is_combining_or_invisible(c))
                .collect();
        }

        if cfg.replace_urls {
            let rep = if cfg.url_replacement.trim().is_empty() {
                "ссылка"
            } else {
                cfg.url_replacement.trim()
            };
            text = URL_RE.replace_all(&text, rep).into_owned();
        }

        if cfg.strip_leading_mention {
            text = LEADING_MENTION_RE.replace(&text, "").into_owned();
        }

        if cfg.compress_repeats {
            text = compress_text_repeats(&text);
        }

        text = collapse_whitespace(&text);
        if !has_meaningful_content(&text) {
            return ModerationOutcome::Filtered(FilterReason::EmptyAfterCleaning);
        }

        // Banned words check applies even to whitelisted users.
        let mut beeped = false;
        if !self.matcher.is_empty() {
            match cfg.banned_word_action {
                BannedWordAction::Skip => {
                    if self.matcher.matches(&text) {
                        return ModerationOutcome::Filtered(FilterReason::BannedWord);
                    }
                }
                BannedWordAction::Beep => {
                    let (censored, changed) = self.matcher.censor_beep(&text);
                    if changed {
                        text = collapse_whitespace(&censored);
                        beeped = true;
                    }
                }
            }
        }

        if !has_meaningful_content(&text) {
            return ModerationOutcome::Filtered(FilterReason::EmptyAfterCleaning);
        }

        text = truncate_words_and_chars(&text, cfg.max_words, cfg.max_chars);
        if !has_meaningful_content(&text) {
            return ModerationOutcome::Filtered(FilterReason::EmptyAfterCleaning);
        }

        // Antispam checks (after cleaning so emote-only/command messages don't burn cooldowns).
        if !is_whitelisted {
            if cfg.user_cooldown_secs > 0
                && let Some(prev_at) = self.last_user_msg.get(&login)
                && now.duration_since(*prev_at) < Duration::from_secs(cfg.user_cooldown_secs)
            {
                return ModerationOutcome::Filtered(FilterReason::UserCooldown);
            }

            if cfg.duplicate_window_secs > 0 {
                let window = Duration::from_secs(cfg.duplicate_window_secs);
                while let Some((ts, _)) = self.recent_texts.front() {
                    if now.duration_since(*ts) >= window {
                        self.recent_texts.pop_front();
                    } else {
                        break;
                    }
                }
                let norm = text.to_lowercase();
                if self.recent_texts.iter().any(|(_, t)| t == &norm) {
                    return ModerationOutcome::Filtered(FilterReason::DuplicateMessage);
                }
                self.recent_texts.push_back((now, norm));
            }

            if cfg.max_msgs_per_minute > 0 {
                let minute = Duration::from_secs(60);
                while let Some(ts) = self.msg_timestamps.front() {
                    if now.duration_since(*ts) >= minute {
                        self.msg_timestamps.pop_front();
                    } else {
                        break;
                    }
                }
                if self.msg_timestamps.len() >= cfg.max_msgs_per_minute {
                    return ModerationOutcome::Filtered(FilterReason::RateLimited);
                }
                self.msg_timestamps.push_back(now);
            }

            self.last_user_msg.insert(login, now);
        }

        let mut effective_user = msg.display_name.clone();
        if cfg.check_nicknames
            && !self.matcher.is_empty()
            && (self.matcher.matches(&effective_user) || self.matcher.matches(&msg.login))
        {
            effective_user = if cfg.bad_nick_replacement.trim().is_empty() {
                "кто-то".to_string()
            } else {
                cfg.bad_nick_replacement.clone()
            };
        }

        let speak_text = if cfg.speak_username && !cfg.username_template.trim().is_empty() {
            cfg.username_template
                .replace("{user}", &effective_user)
                .replace("{text}", &text)
        } else {
            text.clone()
        };

        ModerationOutcome::Accepted {
            cleaned_text: text,
            speak_text,
            effective_user,
            beeped,
        }
    }
}

fn passes_access_level(msg: &ChatMessage, level: AccessLevel) -> bool {
    if msg.badges.broadcaster {
        return true;
    }
    match level {
        AccessLevel::Everyone => true,
        AccessLevel::Subscribers => {
            msg.badges.subscriber || msg.badges.vip || msg.badges.moderator
        }
        AccessLevel::Vips => msg.badges.vip || msg.badges.moderator,
        AccessLevel::Moderators => msg.badges.moderator,
    }
}

/// Strips inclusive Unicode scalar (`char`) ranges from `text`.
pub fn strip_char_ranges(text: &str, ranges: &[EmoteRange]) -> String {
    let mut out = String::with_capacity(text.len());
    for (idx, ch) in text.chars().enumerate() {
        let in_emote = ranges.iter().any(|r| idx >= r.start && idx <= r.end);
        if in_emote {
            out.push(' ');
        } else {
            out.push(ch);
        }
    }
    out
}

fn compress_text_repeats(input: &str) -> String {
    let replaced_nums = LONG_DIGITS_RE.replace_all(input, "число");

    // Compress repeated characters (letters max 2, punctuation max 1)
    let mut char_compressed = String::with_capacity(replaced_nums.len());
    let mut prev: Option<char> = None;
    let mut run = 0usize;
    for ch in replaced_nums.chars() {
        let lower_ch = ch.to_lowercase().next().unwrap_or(ch);
        if prev == Some(lower_ch) && !ch.is_whitespace() {
            run += 1;
            let max_run = if ch.is_alphanumeric() { 2 } else { 1 };
            if run <= max_run {
                char_compressed.push(ch);
            }
        } else {
            prev = Some(lower_ch);
            run = 1;
            char_compressed.push(ch);
        }
    }

    // Compress consecutive identical words (>2 -> 2)
    let mut words_out = Vec::new();
    let mut last_word = String::new();
    let mut word_run = 0usize;
    for w in char_compressed.split_whitespace() {
        let wl = w.to_lowercase();
        if wl == last_word {
            word_run += 1;
            if word_run <= 2 {
                words_out.push(w);
            }
        } else {
            last_word = wl;
            word_run = 1;
            words_out.push(w);
        }
    }
    words_out.join(" ")
}

fn collapse_whitespace(input: &str) -> String {
    input.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn has_meaningful_content(input: &str) -> bool {
    input.chars().any(|c| c.is_alphanumeric())
}

fn truncate_words_and_chars(input: &str, max_words: usize, max_chars: usize) -> String {
    let word_limited = if max_words > 0 {
        let words: Vec<&str> = input.split_whitespace().take(max_words).collect();
        words.join(" ")
    } else {
        input.to_string()
    };

    if max_chars > 0 && word_limited.chars().count() > max_chars {
        word_limited.chars().take(max_chars).collect()
    } else {
        word_limited
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::twitch::ChatBadges;

    fn make_msg(login: &str, text: &str) -> ChatMessage {
        ChatMessage {
            id: "1".to_string(),
            user_id: "10".to_string(),
            login: login.to_string(),
            display_name: login.to_string(),
            text: text.to_string(),
            badges: ChatBadges::default(),
            bits: 0,
            is_highlighted: false,
            is_first_msg: false,
            custom_reward_id: None,
            emote_ranges: Vec::new(),
        }
    }

    #[test]
    fn channel_points_mode_without_and_with_reward_id() {
        let mut pipe = ModerationPipeline::default();
        let emotes = HashSet::new();
        let mut cfg = ModerationConfig {
            only_channel_points: true,
            user_cooldown_secs: 0,
            duplicate_window_secs: 0,
            ..Default::default()
        };

        let plain = make_msg("viewer1", "обычное сообщение");
        assert_eq!(
            pipe.process(&plain, &emotes, &cfg),
            ModerationOutcome::Filtered(FilterReason::ChannelPointsRequired)
        );

        let mut reward_a = make_msg("viewer1", "сообщение за баллы");
        reward_a.custom_reward_id = Some("reward-aaa".to_string());
        assert!(matches!(
            pipe.process(&reward_a, &emotes, &cfg),
            ModerationOutcome::Accepted { .. }
        ));

        // Now restrict to specific reward UUID
        cfg.only_reward_id = Some("reward-bbb".to_string());
        assert_eq!(
            pipe.process(&reward_a, &emotes, &cfg),
            ModerationOutcome::Filtered(FilterReason::WrongRewardId)
        );

        let mut reward_b = make_msg("viewer2", "нужная награда");
        reward_b.custom_reward_id = Some("reward-bbb".to_string());
        assert!(matches!(
            pipe.process(&reward_b, &emotes, &cfg),
            ModerationOutcome::Accepted { .. }
        ));
    }

    #[test]
    fn banned_word_evasion_and_regex_and_beep() {
        let words = vec!["редиска".to_string(), "/спам\\d+/".to_string()];
        let mut pipe = ModerationPipeline::new(&words);
        let emotes = HashSet::new();
        let mut cfg = ModerationConfig {
            banned_words: words,
            banned_word_action: BannedWordAction::Skip,
            user_cooldown_secs: 0,
            duplicate_window_secs: 0,
            ..Default::default()
        };

        // Homoglyphs + dots + repeated chars: р.е.д.и.с.к.а with latin e, c, a
        let m1 = make_msg("u1", "ты р.e.д.и.c.к.ааа!");
        assert_eq!(
            pipe.process(&m1, &emotes, &cfg),
            ModerationOutcome::Filtered(FilterReason::BannedWord)
        );

        // Regex match
        let m2 = make_msg("u2", "смотрите Спам123 тут");
        assert_eq!(
            pipe.process(&m2, &emotes, &cfg),
            ModerationOutcome::Filtered(FilterReason::BannedWord)
        );

        // Beep mode
        cfg.banned_word_action = BannedWordAction::Beep;
        let m3 = make_msg("u3", "привет р.e.д.и.c.к.а как дела");
        match pipe.process(&m3, &emotes, &cfg) {
            ModerationOutcome::Accepted {
                cleaned_text,
                beeped,
                ..
            } => {
                assert!(beeped);
                assert_eq!(cleaned_text, "привет бип как дела");
            }
            other => panic!("expected accepted beeped, got {other:?}"),
        }

        // Bad nickname gets replaced
        let m4 = make_msg("rediska_user", "хорошее сообщение");
        let mut m4_bad_nick = m4;
        m4_bad_nick.display_name = "Редиска99".to_string();
        match pipe.process(&m4_bad_nick, &emotes, &cfg) {
            ModerationOutcome::Accepted { effective_user, .. } => {
                assert_eq!(effective_user, "кто-то");
            }
            other => panic!("expected accepted, got {other:?}"),
        }
    }

    #[test]
    fn strips_cyrillic_twitch_emotes_and_third_party_and_urls() {
        let mut pipe = ModerationPipeline::default();
        let mut emotes = HashSet::new();
        emotes.insert("KEKW".to_string());
        let cfg = ModerationConfig::default();

        // "Привет Kappa зацени https://example.com/test KEKW"
        // Indices in chars: "Привет " = 0..7, "Kappa" = 7..=11
        let mut msg = make_msg("viewer", "Привет Kappa зацени https://example.com/test KEKW");
        msg.emote_ranges = vec![EmoteRange { start: 7, end: 11 }];

        match pipe.process(&msg, &emotes, &cfg) {
            ModerationOutcome::Accepted { cleaned_text, .. } => {
                assert_eq!(cleaned_text, "Привет зацени ссылка");
            }
            other => panic!("expected accepted, got {other:?}"),
        }

        // Emote-only message must be filtered
        let mut only_emote = make_msg("viewer2", "KEKW");
        only_emote.emote_ranges = vec![];
        assert_eq!(
            pipe.process(&only_emote, &emotes, &cfg),
            ModerationOutcome::Filtered(FilterReason::EmptyAfterCleaning)
        );
    }

    #[test]
    fn antispam_cooldown_duplicate_and_rate_limit() {
        let mut pipe = ModerationPipeline::default();
        let emotes = HashSet::new();
        let cfg = ModerationConfig {
            user_cooldown_secs: 5,
            duplicate_window_secs: 30,
            max_msgs_per_minute: 2,
            ..Default::default()
        };
        let t0 = Instant::now();

        let m1 = make_msg("alice", "первое сообщение");
        assert!(matches!(
            pipe.process_at(&m1, &emotes, &cfg, t0),
            ModerationOutcome::Accepted { .. }
        ));

        // Same user within cooldown
        let m1_fast = make_msg("alice", "второе сообщение");
        assert_eq!(
            pipe.process_at(&m1_fast, &emotes, &cfg, t0 + Duration::from_secs(2)),
            ModerationOutcome::Filtered(FilterReason::UserCooldown)
        );

        // Duplicate text from different user
        let m2_dup = make_msg("bob", "первое сообщение");
        assert_eq!(
            pipe.process_at(&m2_dup, &emotes, &cfg, t0 + Duration::from_secs(2)),
            ModerationOutcome::Filtered(FilterReason::DuplicateMessage)
        );

        // Second unique message passes
        let m2 = make_msg("bob", "уникальный текст");
        assert!(matches!(
            pipe.process_at(&m2, &emotes, &cfg, t0 + Duration::from_secs(3)),
            ModerationOutcome::Accepted { .. }
        ));

        // Third message in 1 minute hits rate limit (max 2)
        let m3 = make_msg("charlie", "ещё один текст");
        assert_eq!(
            pipe.process_at(&m3, &emotes, &cfg, t0 + Duration::from_secs(4)),
            ModerationOutcome::Filtered(FilterReason::RateLimited)
        );
    }

    #[test]
    fn strips_zalgo_repeats_and_leading_mention() {
        let mut pipe = ModerationPipeline::default();
        let emotes = HashSet::new();
        let cfg = ModerationConfig::default();

        let msg = make_msg(
            "user",
            "@streamer п\u{0301}\u{0302}риииииивет)))))) лол лол лол лол",
        );
        match pipe.process(&msg, &emotes, &cfg) {
            ModerationOutcome::Accepted { cleaned_text, .. } => {
                assert_eq!(cleaned_text, "приивет) лол лол");
            }
            other => panic!("unexpected: {other:?}"),
        }
    }
}
