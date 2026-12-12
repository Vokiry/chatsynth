use futures_util::{SinkExt, StreamExt};
use rand::RngExt;
use std::collections::HashMap;
use std::time::Duration;
use tokio::sync::{mpsc, watch};
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;
use tracing::{debug, info, warn};

const TWITCH_WS_URL: &str = "wss://irc-ws.chat.twitch.tv:443";

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ChatBadges {
    pub broadcaster: bool,
    pub moderator: bool,
    pub vip: bool,
    pub subscriber: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EmoteRange {
    /// Inclusive Unicode scalar index (`char` offset).
    pub start: usize,
    /// Inclusive Unicode scalar index (`char` offset).
    pub end: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChatMessage {
    pub id: String,
    pub user_id: String,
    pub login: String,
    pub display_name: String,
    pub text: String,
    pub badges: ChatBadges,
    pub bits: u32,
    pub is_highlighted: bool,
    pub is_first_msg: bool,
    pub custom_reward_id: Option<String>,
    pub emote_ranges: Vec<EmoteRange>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TwitchEvent {
    Connected(String),
    Disconnected(String),
    RoomState { room_id: String, channel: String },
    Message(ChatMessage),
    ClearMsg { target_msg_id: String },
    ClearChat { target_user_login: Option<String> },
}

/// Parses a single IRCv3 line from Twitch IRC into a `TwitchEvent`.
pub fn parse_irc_line(raw_line: &str) -> Option<TwitchEvent> {
    let line = raw_line.trim_end_matches(['\r', '\n']);
    if line.is_empty() {
        return None;
    }

    let mut rest = line;
    let tags = if let Some(after_at) = rest.strip_prefix('@') {
        let (tag_str, after_tags) = after_at.split_once(' ')?;
        rest = after_tags.trim_start();
        parse_tags(tag_str)
    } else {
        HashMap::new()
    };

    let prefix = if let Some(after_colon) = rest.strip_prefix(':') {
        let (pref, after_pref) = after_colon.split_once(' ')?;
        rest = after_pref.trim_start();
        Some(pref)
    } else {
        None
    };

    let (cmd_and_params, trailing) = if let Some((before_trail, trail)) = rest.split_once(" :") {
        (before_trail, Some(trail))
    } else {
        (rest, None)
    };

    let mut parts = cmd_and_params.split_whitespace();
    let command = parts.next()?;
    let target = parts.next().unwrap_or("");

    match command {
        "PRIVMSG" => {
            let text = trailing.unwrap_or("").to_string();
            let login = prefix
                .and_then(|p| p.split('!').next())
                .unwrap_or("")
                .to_lowercase();
            if login.is_empty() {
                return None;
            }
            let display_name = tags
                .get("display-name")
                .filter(|s| !s.is_empty())
                .cloned()
                .unwrap_or_else(|| login.clone());
            let id = tags.get("id").cloned().unwrap_or_default();
            let user_id = tags.get("user-id").cloned().unwrap_or_default();
            let badges = tags
                .get("badges")
                .map(|b| parse_badges(b))
                .unwrap_or_default();
            let bits = tags
                .get("bits")
                .and_then(|v| v.parse::<u32>().ok())
                .unwrap_or(0);
            let is_highlighted = tags
                .get("msg-id")
                .is_some_and(|v| v == "highlighted-message");
            let is_first_msg = tags.get("first-msg").is_some_and(|v| v == "1");
            let custom_reward_id = tags
                .get("custom-reward-id")
                .filter(|v| !v.is_empty())
                .cloned();
            let emote_ranges = tags
                .get("emotes")
                .map(|e| parse_emote_ranges(e))
                .unwrap_or_default();

            Some(TwitchEvent::Message(ChatMessage {
                id,
                user_id,
                login,
                display_name,
                text,
                badges,
                bits,
                is_highlighted,
                is_first_msg,
                custom_reward_id,
                emote_ranges,
            }))
        }
        "ROOMSTATE" => {
            let room_id = tags.get("room-id")?.clone();
            if room_id.is_empty() {
                return None;
            }
            let channel = target.trim_start_matches('#').to_lowercase();
            Some(TwitchEvent::RoomState { room_id, channel })
        }
        "CLEARMSG" => {
            let target_msg_id = tags.get("target-msg-id")?.clone();
            if target_msg_id.is_empty() {
                return None;
            }
            Some(TwitchEvent::ClearMsg { target_msg_id })
        }
        "CLEARCHAT" => {
            let target_user_login = trailing
                .map(|u| u.trim().to_lowercase())
                .filter(|u| !u.is_empty());
            Some(TwitchEvent::ClearChat { target_user_login })
        }
        _ => None,
    }
}

fn parse_tags(raw: &str) -> HashMap<String, String> {
    let mut map = HashMap::new();
    for pair in raw.split(';') {
        if let Some((k, v)) = pair.split_once('=') {
            map.insert(k.to_string(), unescape_tag_value(v));
        }
    }
    map
}

fn unescape_tag_value(val: &str) -> String {
    let mut out = String::with_capacity(val.len());
    let mut chars = val.chars();
    while let Some(c) = chars.next() {
        if c == '\\' {
            match chars.next() {
                Some(':') => out.push(';'),
                Some('s') => out.push(' '),
                Some('\\') => out.push('\\'),
                Some('r') => out.push('\r'),
                Some('n') => out.push('\n'),
                Some(other) => out.push(other),
                None => break,
            }
        } else {
            out.push(c);
        }
    }
    out
}

fn parse_badges(raw: &str) -> ChatBadges {
    let mut badges = ChatBadges::default();
    for item in raw.split(',') {
        let name = item.split('/').next().unwrap_or("");
        match name {
            "broadcaster" => badges.broadcaster = true,
            "moderator" => badges.moderator = true,
            "vip" => badges.vip = true,
            "subscriber" | "founder" => badges.subscriber = true,
            _ => {}
        }
    }
    badges
}

fn parse_emote_ranges(raw: &str) -> Vec<EmoteRange> {
    let mut ranges = Vec::new();
    if raw.is_empty() {
        return ranges;
    }
    for emote_group in raw.split('/') {
        let Some((_, positions)) = emote_group.split_once(':') else {
            continue;
        };
        for span in positions.split(',') {
            let Some((start_s, end_s)) = span.split_once('-') else {
                continue;
            };
            if let (Ok(start), Ok(end)) = (start_s.parse::<usize>(), end_s.parse::<usize>())
                && start <= end
            {
                ranges.push(EmoteRange { start, end });
            }
        }
    }
    ranges
}

/// Runs the Twitch IRC WebSocket client loop, automatically reconnecting and
/// switching channels when `channel_rx` changes.
pub async fn run_twitch_loop(
    mut channel_rx: watch::Receiver<String>,
    event_tx: mpsc::UnboundedSender<TwitchEvent>,
) {
    let mut backoff_secs = 1u64;

    loop {
        let channel = channel_rx.borrow_and_update().clone();
        if channel.is_empty() {
            let _ = event_tx.send(TwitchEvent::Disconnected(
                "Канал не указан".to_string(),
            ));
            if channel_rx.changed().await.is_err() {
                return;
            }
            continue;
        }

        info!("Connecting to Twitch chat for #{channel}");
        let connect_res = connect_async(TWITCH_WS_URL).await;
        let (ws_stream, _) = match connect_res {
            Ok(ok) => {
                backoff_secs = 1;
                ok
            }
            Err(err) => {
                warn!("Twitch WebSocket connect error: {err}");
                let _ = event_tx.send(TwitchEvent::Disconnected(format!(
                    "Ошибка подключения: {err}"
                )));
                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_secs(backoff_secs)) => {}
                    changed = channel_rx.changed() => {
                        if changed.is_err() { return; }
                        backoff_secs = 1;
                        continue;
                    }
                }
                backoff_secs = (backoff_secs * 2).min(15);
                continue;
            }
        };

        let (mut write, mut read) = ws_stream.split();
        let anon_id: u32 = rand::rng().random_range(10000..99999);
        let init_cmds = [
            "CAP REQ :twitch.tv/tags twitch.tv/commands".to_string(),
            "PASS SCHMOOPIIE".to_string(),
            format!("NICK justinfan{anon_id}"),
            format!("JOIN #{channel}"),
        ];

        let mut init_ok = true;
        for cmd in init_cmds {
            if let Err(err) = write.send(Message::Text(cmd.into())).await {
                warn!("Twitch IRC init send error: {err}");
                init_ok = false;
                break;
            }
        }

        if !init_ok {
            let _ = event_tx.send(TwitchEvent::Disconnected(
                "Сбой инициализации IRC".to_string(),
            ));
            tokio::time::sleep(Duration::from_secs(backoff_secs)).await;
            backoff_secs = (backoff_secs * 2).min(15);
            continue;
        }

        let _ = event_tx.send(TwitchEvent::Connected(channel.clone()));

        loop {
            tokio::select! {
                changed = channel_rx.changed() => {
                    if changed.is_err() {
                        return;
                    }
                    info!("Channel changed, reconnecting Twitch IRC");
                    let _ = write.close().await;
                    backoff_secs = 1;
                    break;
                }
                msg_opt = read.next() => {
                    match msg_opt {
                        Some(Ok(Message::Text(text))) => {
                            for line in text.lines() {
                                if let Some(ping_rest) = line.strip_prefix("PING") {
                                    let pong = format!("PONG{ping_rest}");
                                    debug!("Twitch PING -> {pong}");
                                    if write.send(Message::Text(pong.into())).await.is_err() {
                                        break;
                                    }
                                    continue;
                                }
                                if let Some(ev) = parse_irc_line(line) {
                                    let _ = event_tx.send(ev);
                                }
                            }
                        }
                        Some(Ok(Message::Ping(payload))) => {
                            let _ = write.send(Message::Pong(payload)).await;
                        }
                        Some(Ok(Message::Close(_))) | None => {
                            let _ = event_tx.send(TwitchEvent::Disconnected("Соединение закрыто".to_string()));
                            break;
                        }
                        Some(Err(err)) => {
                            warn!("Twitch WS read error: {err}");
                            let _ = event_tx.send(TwitchEvent::Disconnected(format!("Обрыв связи: {err}")));
                            break;
                        }
                        _ => {}
                    }
                }
            }
        }

        if channel_rx.has_changed().unwrap_or(false) {
            continue;
        }
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_secs(backoff_secs)) => {}
            changed = channel_rx.changed() => {
                if changed.is_err() { return; }
                backoff_secs = 1;
                continue;
            }
        }
        backoff_secs = (backoff_secs * 2).min(15);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_privmsg_with_cyrillic_and_emotes_and_reward() {
        let line = "@badge-info=subscriber/12;badges=subscriber/12,vip/1;bits=100;custom-reward-id=reward-uuid-42;display-name=Стример\\sФанат;emotes=25:7-11/1902:13-17;first-msg=1;id=msg-123;msg-id=highlighted-message;user-id=999 :fanat!fanat@fanat.tmi.twitch.tv PRIVMSG #sewsnek :Привет Kappa Keepo всем";
        let ev = parse_irc_line(line).expect("should parse");
        match ev {
            TwitchEvent::Message(msg) => {
                assert_eq!(msg.id, "msg-123");
                assert_eq!(msg.login, "fanat");
                assert_eq!(msg.display_name, "Стример Фанат");
                assert_eq!(msg.bits, 100);
                assert!(msg.is_highlighted);
                assert!(msg.is_first_msg);
                assert!(msg.badges.subscriber);
                assert!(msg.badges.vip);
                assert!(!msg.badges.moderator);
                assert_eq!(msg.custom_reward_id.as_deref(), Some("reward-uuid-42"));
                assert_eq!(
                    msg.emote_ranges,
                    vec![
                        EmoteRange { start: 7, end: 11 },
                        EmoteRange { start: 13, end: 17 }
                    ]
                );
                assert_eq!(msg.text, "Привет Kappa Keepo всем");
            }
            other => panic!("unexpected event: {other:?}"),
        }
    }

    #[test]
    fn parse_roomstate_clearmsg_clearchat() {
        let rs = "@room-id=123456 :tmi.twitch.tv ROOMSTATE #sewsnek";
        assert_eq!(
            parse_irc_line(rs),
            Some(TwitchEvent::RoomState {
                room_id: "123456".to_string(),
                channel: "sewsnek".to_string(),
            })
        );

        let cm = "@target-msg-id=abc-999 :tmi.twitch.tv CLEARMSG #sewsnek :bad text";
        assert_eq!(
            parse_irc_line(cm),
            Some(TwitchEvent::ClearMsg {
                target_msg_id: "abc-999".to_string(),
            })
        );

        let cc_user = ":tmi.twitch.tv CLEARCHAT #sewsnek :SpammerBoy";
        assert_eq!(
            parse_irc_line(cc_user),
            Some(TwitchEvent::ClearChat {
                target_user_login: Some("spammerboy".to_string()),
            })
        );

        let cc_all = ":tmi.twitch.tv CLEARCHAT #sewsnek";
        assert_eq!(
            parse_irc_line(cc_all),
            Some(TwitchEvent::ClearChat {
                target_user_login: None,
            })
        );
    }
}
