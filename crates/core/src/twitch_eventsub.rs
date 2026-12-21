use crate::twitch_oauth::{TwitchAuthTokens, ensure_valid_tokens, extract_twitch_error};
use anyhow::{Context, Result, anyhow, bail};
use futures_util::{SinkExt, StreamExt};
use reqwest::StatusCode;
use serde::Deserialize;
use std::path::{Path, PathBuf};
use std::time::Duration;
use tokio::sync::{mpsc, watch};
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;
use tracing::{info, warn};

const EVENTSUB_WS_URL: &str = "wss://eventsub.wss.twitch.tv/ws?keepalive_timeout_seconds=30";
const HELIX_EVENTSUB_SUB_URL: &str = "https://api.twitch.tv/helix/eventsub/subscriptions";
const REDEMPTION_ADD_TYPE: &str = "channel.channel_points_custom_reward_redemption.add";

#[derive(Debug, Clone)]
pub struct ChannelPointRedemption {
    pub redemption_id: String,
    pub broadcaster_id: String,
    pub broadcaster_login: String,
    pub user_id: String,
    pub user_login: String,
    pub display_name: String,
    pub user_input: String,
    pub reward_id: String,
    pub reward_title: String,
    pub reward_cost: u64,
}

#[derive(Debug, Clone)]
pub enum EventSubEvent {
    Status {
        connected: bool,
        detail: String,
    },
    Redemption(ChannelPointRedemption),
    TokensRefreshed(TwitchAuthTokens),
}

#[derive(Debug, Deserialize)]
struct WsEnvelope {
    metadata: WsMetadata,
    payload: serde_json::Value,
}

#[derive(Debug, Deserialize)]
struct WsMetadata {
    message_type: String,
    #[serde(default)]
    subscription_type: String,
}

#[derive(Debug, Deserialize)]
struct WelcomePayload {
    session: WelcomeSession,
}

#[derive(Debug, Deserialize)]
struct WelcomeSession {
    id: String,
    #[serde(default = "default_keepalive")]
    keepalive_timeout_seconds: u64,
}

fn default_keepalive() -> u64 {
    30
}

#[derive(Debug, Deserialize)]
struct ReconnectPayload {
    session: ReconnectSession,
}

#[derive(Debug, Deserialize)]
struct ReconnectSession {
    reconnect_url: String,
}

#[derive(Debug, Deserialize)]
struct NotificationPayload {
    event: RedemptionEventDto,
}

#[derive(Debug, Deserialize)]
struct RedemptionEventDto {
    id: String,
    broadcaster_user_id: String,
    broadcaster_user_login: String,
    user_id: String,
    user_login: String,
    user_name: String,
    #[serde(default)]
    user_input: String,
    reward: RedemptionRewardDto,
}

#[derive(Debug, Deserialize)]
struct RedemptionRewardDto {
    id: String,
    title: String,
    #[serde(default)]
    cost: u64,
}

#[derive(Debug)]
enum SessionEnd {
    Reconnect(String),
    AuthChanged,
    PermanentStop(String),
    Error(String),
}

/// Parse a raw Twitch EventSub WebSocket JSON text frame into either a control signal or redemption.
#[derive(Debug)]
pub(crate) enum ParsedFrame {
    Welcome { session_id: String, keepalive_secs: u64 },
    Keepalive,
    Reconnect(String),
    Revocation(String),
    Redemption(ChannelPointRedemption),
    Ignore,
}

pub(crate) fn parse_eventsub_frame(raw: &str) -> Result<ParsedFrame> {
    let env: WsEnvelope = serde_json::from_str(raw).context("Invalid EventSub JSON")?;
    match env.metadata.message_type.as_str() {
        "session_welcome" => {
            let p: WelcomePayload = serde_json::from_value(env.payload)?;
            Ok(ParsedFrame::Welcome {
                session_id: p.session.id,
                keepalive_secs: p.session.keepalive_timeout_seconds.max(10),
            })
        }
        "session_keepalive" => Ok(ParsedFrame::Keepalive),
        "session_reconnect" => {
            let p: ReconnectPayload = serde_json::from_value(env.payload)?;
            Ok(ParsedFrame::Reconnect(p.session.reconnect_url))
        }
        "revocation" => {
            let reason = env
                .payload
                .get("subscription")
                .and_then(|s| s.get("status"))
                .and_then(|v| v.as_str())
                .unwrap_or("revoked")
                .to_string();
            Ok(ParsedFrame::Revocation(reason))
        }
        "notification" if env.metadata.subscription_type == REDEMPTION_ADD_TYPE => {
            let p: NotificationPayload = serde_json::from_value(env.payload)?;
            let ev = p.event;
            Ok(ParsedFrame::Redemption(ChannelPointRedemption {
                redemption_id: ev.id,
                broadcaster_id: ev.broadcaster_user_id,
                broadcaster_login: ev.broadcaster_user_login.to_lowercase(),
                user_id: ev.user_id,
                user_login: ev.user_login.to_lowercase(),
                display_name: if ev.user_name.is_empty() {
                    ev.user_login
                } else {
                    ev.user_name
                },
                user_input: ev.user_input,
                reward_id: ev.reward.id,
                reward_title: ev.reward.title,
                reward_cost: ev.reward.cost,
            }))
        }
        _ => Ok(ParsedFrame::Ignore),
    }
}

/// Persistent Twitch EventSub WebSocket loop for real-time Channel Points redemptions.
pub async fn run_eventsub_loop(
    auth_path: PathBuf,
    mut auth_rx: watch::Receiver<Option<TwitchAuthTokens>>,
    tx: mpsc::UnboundedSender<EventSubEvent>,
) {
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(15))
        .build()
        .unwrap_or_default();

    let mut backoff_secs = 2u64;
    let mut next_url: Option<String> = None;

    loop {
        let maybe_tokens = auth_rx.borrow().clone();
        let Some(tokens) = maybe_tokens else {
            let _ = tx.send(EventSubEvent::Status {
                connected: false,
                detail: "Не авторизован".into(),
            });
            next_url = None;
            backoff_secs = 2;
            if auth_rx.changed().await.is_err() {
                return;
            }
            continue;
        };

        let url = next_url
            .take()
            .unwrap_or_else(|| EVENTSUB_WS_URL.to_string());
        let need_subscribe = url == EVENTSUB_WS_URL;

        match run_single_session(&http, &auth_path, &url, need_subscribe, tokens, &mut auth_rx, &tx)
            .await
        {
            SessionEnd::Reconnect(reconnect_url) => {
                info!("EventSub requested seamless reconnect");
                next_url = Some(reconnect_url);
                backoff_secs = 2;
            }
            SessionEnd::AuthChanged => {
                next_url = None;
                backoff_secs = 2;
            }
            SessionEnd::PermanentStop(reason) => {
                warn!("EventSub stopped until auth changes: {reason}");
                let _ = tx.send(EventSubEvent::Status {
                    connected: false,
                    detail: reason,
                });
                if auth_rx.changed().await.is_err() {
                    return;
                }
                next_url = None;
                backoff_secs = 2;
            }
            SessionEnd::Error(err) => {
                warn!("EventSub session ended: {err}");
                let _ = tx.send(EventSubEvent::Status {
                    connected: false,
                    detail: format!("Переподключение ({backoff_secs}с): {err}"),
                });
                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_secs(backoff_secs)) => {}
                    changed = auth_rx.changed() => {
                        if changed.is_err() {
                            return;
                        }
                        backoff_secs = 2;
                        continue;
                    }
                }
                backoff_secs = (backoff_secs * 2).min(30);
            }
        }
    }
}

async fn run_single_session(
    http: &reqwest::Client,
    auth_path: &Path,
    url: &str,
    need_subscribe: bool,
    mut tokens: TwitchAuthTokens,
    auth_rx: &mut watch::Receiver<Option<TwitchAuthTokens>>,
    tx: &mpsc::UnboundedSender<EventSubEvent>,
) -> SessionEnd {
    let (mut ws, _) = match connect_async(url).await {
        Ok(pair) => pair,
        Err(e) => return SessionEnd::Error(format!("WebSocket: {e}")),
    };

    // Wait for `session_welcome` within 15 seconds
    let (session_id, mut keepalive_secs) = match tokio::time::timeout(
        Duration::from_secs(15),
        wait_for_welcome(&mut ws),
    )
    .await
    {
        Ok(Ok(pair)) => pair,
        Ok(Err(e)) => return SessionEnd::Error(e.to_string()),
        Err(_) => return SessionEnd::Error("таймаут session_welcome".into()),
    };

    if need_subscribe {
        match subscribe_redemptions(http, auth_path, &tokens, &session_id).await {
            Ok((updated, was_refreshed)) => {
                tokens = updated;
                if was_refreshed {
                    let _ = tx.send(EventSubEvent::TokensRefreshed(tokens.clone()));
                }
            }
            Err(SubError::Unavailable(reason)) => return SessionEnd::PermanentStop(reason),
            Err(SubError::Transient(err)) => return SessionEnd::Error(err),
        }
    }

    let _ = tx.send(EventSubEvent::Status {
        connected: true,
        detail: format!("EventSub активен (@{})", tokens.login),
    });

    let mut deadline = tokio::time::Instant::now() + Duration::from_secs(keepalive_secs + 15);

    loop {
        tokio::select! {
            changed = auth_rx.changed() => {
                if changed.is_err() {
                    return SessionEnd::PermanentStop("выход".into());
                }
                // Ignore if only the access_token refreshed for the exact same user_id
                let same_user = auth_rx
                    .borrow()
                    .as_ref()
                    .is_some_and(|t| t.user_id == tokens.user_id && t.client_id == tokens.client_id);
                if !same_user {
                    let _ = ws.close(None).await;
                    return SessionEnd::AuthChanged;
                }
            }
            _ = tokio::time::sleep_until(deadline) => {
                return SessionEnd::Error("таймаут keepalive EventSub".into());
            }
            msg_opt = ws.next() => {
                let Some(msg_res) = msg_opt else {
                    return SessionEnd::Error("соединение закрыто".into());
                };
                match msg_res {
                    Ok(Message::Text(text)) => {
                        deadline = tokio::time::Instant::now() + Duration::from_secs(keepalive_secs + 15);
                        match parse_eventsub_frame(&text) {
                            Ok(ParsedFrame::Welcome { keepalive_secs: k, .. }) => {
                                keepalive_secs = k;
                            }
                            Ok(ParsedFrame::Keepalive) | Ok(ParsedFrame::Ignore) => {}
                            Ok(ParsedFrame::Reconnect(new_url)) => {
                                let _ = ws.close(None).await;
                                return SessionEnd::Reconnect(new_url);
                            }
                            Ok(ParsedFrame::Revocation(reason)) => {
                                return SessionEnd::PermanentStop(format!("Подписка отозвана: {reason}"));
                            }
                            Ok(ParsedFrame::Redemption(r)) => {
                                let _ = tx.send(EventSubEvent::Redemption(r));
                            }
                            Err(e) => warn!("Failed to parse EventSub frame: {e}"),
                        }
                    }
                    Ok(Message::Ping(p)) => {
                        let _ = ws.send(Message::Pong(p)).await;
                        deadline = tokio::time::Instant::now() + Duration::from_secs(keepalive_secs + 15);
                    }
                    Ok(Message::Close(_)) => {
                        return SessionEnd::Error("сервер закрыл EventSub".into());
                    }
                    Ok(_) => {}
                    Err(e) => return SessionEnd::Error(format!("ошибка чтения WS: {e}")),
                }
            }
        }
    }
}

async fn wait_for_welcome<S>(ws: &mut S) -> Result<(String, u64)>
where
    S: StreamExt<Item = std::result::Result<Message, tokio_tungstenite::tungstenite::Error>>
        + Unpin,
{
    while let Some(msg) = ws.next().await {
        let msg = msg?;
        if let Message::Text(text) = msg
            && let ParsedFrame::Welcome {
                session_id,
                keepalive_secs,
            } = parse_eventsub_frame(&text)?
        {
            return Ok((session_id, keepalive_secs));
        }
    }
    bail!("Соединение закрыто до получения session_welcome")
}

enum SubError {
    Unavailable(String),
    Transient(String),
}

async fn subscribe_redemptions(
    http: &reqwest::Client,
    auth_path: &Path,
    tokens: &TwitchAuthTokens,
    session_id: &str,
) -> std::result::Result<(TwitchAuthTokens, bool), SubError> {
    let mut tok = ensure_valid_tokens(http, auth_path, tokens, false)
        .await
        .map_err(|e| SubError::Transient(e.to_string()))?;
    let mut refreshed = tok.access_token != tokens.access_token;

    let payload = serde_json::json!({
        "type": REDEMPTION_ADD_TYPE,
        "version": "1",
        "condition": {
            "broadcaster_user_id": tok.user_id,
        },
        "transport": {
            "method": "websocket",
            "session_id": session_id,
        }
    });

    let mut resp = http
        .post(HELIX_EVENTSUB_SUB_URL)
        .header("Client-Id", &tok.client_id)
        .header("Authorization", format!("Bearer {}", tok.access_token))
        .json(&payload)
        .send()
        .await
        .map_err(|e| SubError::Transient(format!("ошибка подписки EventSub: {e}")))?;

    if resp.status() == StatusCode::UNAUTHORIZED {
        tok = ensure_valid_tokens(http, auth_path, &tok, true)
            .await
            .map_err(|e| SubError::Unavailable(e.to_string()))?;
        refreshed = true;
        resp = http
            .post(HELIX_EVENTSUB_SUB_URL)
            .header("Client-Id", &tok.client_id)
            .header("Authorization", format!("Bearer {}", tok.access_token))
            .json(&payload)
            .send()
            .await
            .map_err(|e| SubError::Transient(format!("ошибка подписки EventSub: {e}")))?;
    }

    if resp.status().is_success() {
        return Ok((tok, refreshed));
    }

    let status = resp.status();
    let body = resp.text().await.unwrap_or_default();
    let msg = extract_twitch_error(&body);

    if status == StatusCode::FORBIDDEN {
        return Err(SubError::Unavailable(format!(
            "Нет доступа к баллам канала (нужен Affiliate/Partner и право channel:manage:redemptions): {msg}"
        )));
    }
    if status == StatusCode::UNAUTHORIZED {
        return Err(SubError::Unavailable(
            "Сессия Twitch истекла — войдите заново".into(),
        ));
    }
    Err(SubError::Transient(
        anyhow!("EventSub HTTP {status}: {msg}").to_string(),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_welcome_and_redemption_notification() {
        let welcome = r#"{
            "metadata": { "message_type": "session_welcome" },
            "payload": { "session": { "id": "sess-42", "keepalive_timeout_seconds": 30 } }
        }"#;
        match parse_eventsub_frame(welcome).unwrap() {
            ParsedFrame::Welcome {
                session_id,
                keepalive_secs,
            } => {
                assert_eq!(session_id, "sess-42");
                assert_eq!(keepalive_secs, 30);
            }
            other => panic!("unexpected: {other:?}"),
        }

        let notif = r#"{
            "metadata": {
                "message_type": "notification",
                "subscription_type": "channel.channel_points_custom_reward_redemption.add"
            },
            "payload": {
                "event": {
                    "id": "redemp-99",
                    "broadcaster_user_id": "100",
                    "broadcaster_user_login": "Sewsnek",
                    "user_id": "200",
                    "user_login": "Kuro_Dev",
                    "user_name": "Kuro_Dev",
                    "user_input": "Привет, стрим!",
                    "reward": {
                        "id": "rew-uuid-1",
                        "title": "Озвучка сообщения",
                        "cost": 500
                    }
                }
            }
        }"#;
        match parse_eventsub_frame(notif).unwrap() {
            ParsedFrame::Redemption(r) => {
                assert_eq!(r.redemption_id, "redemp-99");
                assert_eq!(r.broadcaster_login, "sewsnek");
                assert_eq!(r.user_login, "kuro_dev");
                assert_eq!(r.user_input, "Привет, стрим!");
                assert_eq!(r.reward_id, "rew-uuid-1");
                assert_eq!(r.reward_title, "Озвучка сообщения");
                assert_eq!(r.reward_cost, 500);
            }
            other => panic!("unexpected: {other:?}"),
        }
    }
}
