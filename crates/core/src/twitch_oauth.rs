use anyhow::{Context, Result, anyhow, bail};
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use rand::RngExt;
use reqwest::StatusCode;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tracing::{info, warn};

/// Default Twitch Public Application Client ID for ChatSynth.
pub const DEFAULT_TWITCH_CLIENT_ID: &str = "3akku8vbzy29531tx5ltsceoxie682";
/// Local loopback port registered in Twitch Developer Console.
pub const TWITCH_CALLBACK_PORT: u16 = 17563;
/// Exact OAuth Redirect URL registered in Twitch Developer Console.
pub const TWITCH_REDIRECT_URI: &str = "http://localhost:17563/callback";
/// Scope granting full Channel Points read + create/manage + redemption fulfill/refund.
pub const TWITCH_SCOPES: &str = "channel:manage:redemptions";

const AUTHORIZE_URL: &str = "https://id.twitch.tv/oauth2/authorize";
const TOKEN_URL: &str = "https://id.twitch.tv/oauth2/token";
const VALIDATE_URL: &str = "https://id.twitch.tv/oauth2/validate";
const REVOKE_URL: &str = "https://id.twitch.tv/oauth2/revoke";
const HELIX_USERS_URL: &str = "https://api.twitch.tv/helix/users";
const HELIX_REWARDS_URL: &str = "https://api.twitch.tv/helix/channel_points/custom_rewards";
const HELIX_REDEMPTIONS_URL: &str =
    "https://api.twitch.tv/helix/channel_points/custom_rewards/redemptions";

pub fn effective_client_id(override_id: Option<&str>) -> String {
    override_id
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(DEFAULT_TWITCH_CLIENT_ID)
        .to_string()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TwitchAuthTokens {
    pub client_id: String,
    pub access_token: String,
    pub refresh_token: String,
    pub user_id: String,
    pub login: String,
    pub display_name: String,
    #[serde(default)]
    pub scopes: Vec<String>,
    pub expires_at_unix: u64,
}

impl TwitchAuthTokens {
    pub fn load_from(path: &Path) -> Result<Option<Self>> {
        if !path.exists() {
            return Ok(None);
        }
        let raw = std::fs::read_to_string(path)
            .with_context(|| format!("Failed to read Twitch auth from {}", path.display()))?;
        let tokens: Self = serde_json::from_str(&raw)
            .with_context(|| format!("Failed to parse Twitch auth JSON at {}", path.display()))?;
        if tokens.access_token.is_empty() || tokens.user_id.is_empty() {
            return Ok(None);
        }
        Ok(Some(tokens))
    }

    pub fn save_to(&self, path: &Path) -> Result<()> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)
                .with_context(|| format!("Failed to create auth dir {}", parent.display()))?;
        }
        let json = serde_json::to_string_pretty(self).context("Failed to serialize auth tokens")?;
        let tmp = path.with_extension("json.tmp");
        std::fs::write(&tmp, json)
            .with_context(|| format!("Failed to write temp auth file {}", tmp.display()))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o600));
        }
        std::fs::rename(&tmp, path)
            .with_context(|| format!("Failed to replace auth file {}", path.display()))?;
        Ok(())
    }

    pub fn delete_file(path: &Path) {
        let _ = std::fs::remove_file(path);
    }

    pub fn is_expiring_soon(&self) -> bool {
        now_unix().saturating_add(120) >= self.expires_at_unix
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CustomReward {
    pub id: String,
    pub title: String,
    pub cost: u64,
    #[serde(default)]
    pub prompt: String,
    #[serde(default)]
    pub is_enabled: bool,
    #[serde(default)]
    pub is_paused: bool,
    #[serde(default)]
    pub is_user_input_required: bool,
    /// True if this reward was created by our Twitch Client ID (can be updated/deleted/refunded).
    #[serde(default)]
    pub is_manageable: bool,
}

#[derive(Debug, Clone)]
pub struct CreateRewardParams {
    pub title: String,
    pub cost: u64,
    pub prompt: String,
    pub is_user_input_required: bool,
    /// When false, Twitch keeps redemptions in `UNFULFILLED` so ChatSynth can mark `FULFILLED`
    /// after speaking or `CANCELED` (refund points) if filtered/cancelled.
    pub should_redemptions_skip_request_queue: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RedemptionStatus {
    Fulfilled,
    Canceled,
}

impl RedemptionStatus {
    pub fn as_twitch_str(self) -> &'static str {
        match self {
            Self::Fulfilled => "FULFILLED",
            Self::Canceled => "CANCELED",
        }
    }
}

#[derive(Debug, Deserialize)]
struct TokenEndpointResponse {
    access_token: String,
    #[serde(default)]
    refresh_token: String,
    #[serde(default)]
    expires_in: u64,
    #[serde(default)]
    scope: Vec<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ValidateResponse {
    pub client_id: String,
    pub login: String,
    pub user_id: String,
    #[serde(default)]
    pub scopes: Vec<String>,
    #[serde(default)]
    pub expires_in: u64,
}

#[derive(Debug, Deserialize)]
struct HelixUsersResponse {
    data: Vec<HelixUser>,
}

#[derive(Debug, Deserialize)]
struct HelixUser {
    login: String,
    display_name: String,
}

#[derive(Debug, Deserialize)]
struct HelixRewardsResponse {
    data: Vec<HelixRewardDto>,
}

#[derive(Debug, Deserialize)]
struct HelixRewardDto {
    id: String,
    title: String,
    cost: u64,
    #[serde(default)]
    prompt: String,
    #[serde(default)]
    is_enabled: bool,
    #[serde(default)]
    is_paused: bool,
    #[serde(default)]
    is_user_input_required: bool,
}

#[derive(Debug, Deserialize)]
struct TwitchErrorBody {
    #[serde(default)]
    message: String,
}

/// Generate a cryptographically random RFC 7636 PKCE `code_verifier` (64 unreserved chars).
pub fn generate_code_verifier() -> String {
    const CHARSET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-._~";
    let mut rng = rand::rng();
    (0..64)
        .map(|_| CHARSET[rng.random_range(0..CHARSET.len())] as char)
        .collect()
}

/// Compute RFC 7636 S256 `code_challenge = BASE64URL-ENCODE(SHA256(ASCII(verifier)))`.
pub fn compute_code_challenge(verifier: &str) -> String {
    let hash = Sha256::digest(verifier.as_bytes());
    URL_SAFE_NO_PAD.encode(hash)
}

pub fn generate_state_nonce() -> String {
    const CHARSET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";
    let mut rng = rand::rng();
    (0..32)
        .map(|_| CHARSET[rng.random_range(0..CHARSET.len())] as char)
        .collect()
}

pub fn build_authorize_url(
    client_id: &str,
    redirect_uri: &str,
    scopes: &str,
    state: &str,
    code_challenge: &str,
) -> String {
    format!(
        "{AUTHORIZE_URL}?client_id={}&redirect_uri={}&response_type=code&scope={}&state={}&code_challenge={}&code_challenge_method=S256",
        percent_encode(client_id),
        percent_encode(redirect_uri),
        percent_encode(scopes),
        percent_encode(state),
        percent_encode(code_challenge),
    )
}

/// Runs the full PKCE OAuth flow:
/// 1. Starts temporary loopback listener on `127.0.0.1:17563`
/// 2. Calls `open_url` with the Twitch authorize URL
/// 3. Waits for `/callback?code=...&state=...` (supports cancellation & 3-minute timeout)
/// 4. Exchanges code + `code_verifier` (no `client_secret`) for access + refresh tokens
/// 5. Validates token & fetches broadcaster display name
pub async fn login_with_pkce<F>(
    http: &reqwest::Client,
    client_id: &str,
    mut cancel_rx: watch::Receiver<bool>,
    open_url: F,
) -> Result<TwitchAuthTokens>
where
    F: FnOnce(&str) -> Result<()>,
{
    let listener = TcpListener::bind(("127.0.0.1", TWITCH_CALLBACK_PORT))
        .await
        .with_context(|| {
            format!(
                "Не удалось открыть локальный порт {TWITCH_CALLBACK_PORT} для OAuth-коллбэка Twitch"
            )
        })?;

    let verifier = generate_code_verifier();
    let challenge = compute_code_challenge(&verifier);
    let state = generate_state_nonce();
    let auth_url = build_authorize_url(
        client_id,
        TWITCH_REDIRECT_URI,
        TWITCH_SCOPES,
        &state,
        &challenge,
    );

    open_url(&auth_url)?;

    let code = wait_for_oauth_callback(&listener, &state, &mut cancel_rx).await?;
    drop(listener);

    // Exchange authorization code + PKCE verifier (Public client: NO client_secret)
    let resp = http
        .post(TOKEN_URL)
        .form(&[
            ("client_id", client_id),
            ("code", code.as_str()),
            ("code_verifier", verifier.as_str()),
            ("grant_type", "authorization_code"),
            ("redirect_uri", TWITCH_REDIRECT_URI),
        ])
        .send()
        .await
        .context("Ошибка сети при обмене кода Twitch OAuth на токен")?;

    if !resp.status().is_success() {
        let status = resp.status();
        let body = resp.text().await.unwrap_or_default();
        bail!(
            "Twitch отклонил обмен OAuth-кода ({status}): {}",
            extract_twitch_error(&body)
        );
    }

    let tok: TokenEndpointResponse = resp
        .json()
        .await
        .context("Неверный формат ответа Twitch /oauth2/token")?;

    let validated = validate_token(http, &tok.access_token).await?;
    let display_name = fetch_display_name(http, client_id, &tok.access_token, &validated.user_id)
        .await
        .unwrap_or_else(|_| validated.login.clone());

    let expires_in = if tok.expires_in > 0 {
        tok.expires_in
    } else {
        validated.expires_in
    };

    let scopes = if !tok.scope.is_empty() {
        tok.scope
    } else {
        validated.scopes
    };

    info!(
        "Twitch OAuth login succeeded for {} (id={})",
        validated.login, validated.user_id
    );

    Ok(TwitchAuthTokens {
        client_id: client_id.to_string(),
        access_token: tok.access_token,
        refresh_token: tok.refresh_token,
        user_id: validated.user_id,
        login: validated.login,
        display_name,
        scopes,
        expires_at_unix: now_unix().saturating_add(expires_in),
    })
}

async fn wait_for_oauth_callback(
    listener: &TcpListener,
    expected_state: &str,
    cancel_rx: &mut watch::Receiver<bool>,
) -> Result<String> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(180);

    loop {
        if *cancel_rx.borrow() {
            bail!("Авторизация отменена пользователем");
        }

        let accept_res = tokio::select! {
            _ = tokio::time::sleep_until(deadline) => {
                bail!("Истекло время ожидания подтверждения входа в браузере (3 мин)");
            }
            changed = cancel_rx.changed() => {
                if changed.is_err() || *cancel_rx.borrow() {
                    bail!("Авторизация отменена пользователем");
                }
                continue;
            }
            res = listener.accept() => res,
        };

        let (mut stream, _) = accept_res.context("Ошибка приёма локального OAuth-соединения")?;
        let mut buf = vec![0u8; 8192];
        let n = match tokio::time::timeout(Duration::from_secs(5), stream.read(&mut buf)).await {
            Ok(Ok(n)) if n > 0 => n,
            _ => continue,
        };
        let req_str = String::from_utf8_lossy(&buf[..n]);
        let Some(first_line) = req_str.lines().next() else {
            continue;
        };
        let target = first_line.split_whitespace().nth(1).unwrap_or("");
        let (path, query) = target.split_once('?').unwrap_or((target, ""));

        if path != "/callback" {
            let _ = stream
                .write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                .await;
            continue;
        }

        let params = parse_query_params(query);

        if let Some(err) = params.get("error") {
            let desc = params
                .get("error_description")
                .cloned()
                .unwrap_or_else(|| err.clone());
            let html = callback_html(false, &format!("Ошибка авторизации: {desc}"));
            send_http_html(&mut stream, 400, &html).await;
            bail!("Twitch вернул ошибку авторизации: {desc}");
        }

        let got_state = params.get("state").map(String::as_str).unwrap_or("");
        if got_state != expected_state {
            let html = callback_html(false, "Неверный параметр безопасности (state). Попробуйте войти снова.");
            send_http_html(&mut stream, 400, &html).await;
            bail!("Несовпадение параметра state при OAuth-коллбэке");
        }

        let Some(code) = params.get("code").filter(|c| !c.is_empty()) else {
            let html = callback_html(false, "Код авторизации не получен.");
            send_http_html(&mut stream, 400, &html).await;
            bail!("Код авторизации отсутствует в ответе Twitch");
        };

        let html = callback_html(
            true,
            "Вход через Twitch выполнен успешно. Можно закрыть эту вкладку и вернуться в ChatSynth.",
        );
        send_http_html(&mut stream, 200, &html).await;
        return Ok(code.clone());
    }
}

async fn send_http_html(stream: &mut tokio::net::TcpStream, status: u16, body: &str) {
    let reason = if status == 200 { "OK" } else { "Bad Request" };
    let resp = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: text/html; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let _ = stream.write_all(resp.as_bytes()).await;
    let _ = stream.shutdown().await;
}

fn callback_html(ok: bool, message: &str) -> String {
    let accent = if ok { "#89dceb" } else { "#f38ba8" };
    let tag = if ok { "AUTH OK // TWITCH CONNECTED" } else { "AUTH ERROR" };
    format!(
        r#"<!DOCTYPE html>
<html lang="ru">
<head>
<meta charset="utf-8" />
<title>ChatSynth — Twitch OAuth</title>
<style>
  body {{ margin:0; min-height:100vh; display:grid; place-items:center; background:#11111b; color:#cdd6f4; font-family:system-ui,-apple-system,sans-serif; }}
  .box {{ max-width:480px; background:#181825; border:1px solid rgba(205,214,244,0.19); border-top:2px solid {accent}; padding:24px; }}
  .tag {{ font-family:ui-monospace,monospace; font-size:11px; font-weight:700; letter-spacing:0.08em; color:{accent}; margin-bottom:10px; }}
  h1 {{ margin:0 0 10px 0; font-size:20px; }}
  p {{ margin:0; color:#a6adc8; line-height:1.5; font-size:14px; }}
</style>
</head>
<body>
  <div class="box">
    <div class="tag">[ {tag} ]</div>
    <h1>ChatSynth</h1>
    <p>{message}</p>
  </div>
</body>
</html>"#
    )
}

pub async fn validate_token(http: &reqwest::Client, access_token: &str) -> Result<ValidateResponse> {
    let resp = http
        .get(VALIDATE_URL)
        .header("Authorization", format!("OAuth {access_token}"))
        .send()
        .await
        .context("Ошибка сети при проверке токена Twitch")?;

    if !resp.status().is_success() {
        bail!("Токен Twitch недействителен ({})", resp.status());
    }

    resp.json()
        .await
        .context("Неверный формат ответа Twitch /oauth2/validate")
}

pub async fn refresh_access_token(
    http: &reqwest::Client,
    tokens: &TwitchAuthTokens,
) -> Result<TwitchAuthTokens> {
    if tokens.refresh_token.is_empty() {
        bail!("Отсутствует refresh_token — войдите в Twitch заново");
    }

    // Public client refresh: client_id + refresh_token, NO client_secret
    let resp = http
        .post(TOKEN_URL)
        .form(&[
            ("grant_type", "refresh_token"),
            ("refresh_token", tokens.refresh_token.as_str()),
            ("client_id", tokens.client_id.as_str()),
        ])
        .send()
        .await
        .context("Ошибка сети при обновлении токена Twitch")?;

    if !resp.status().is_success() {
        let status = resp.status();
        let body = resp.text().await.unwrap_or_default();
        bail!(
            "Не удалось обновить токен Twitch ({status}): {}. Войдите заново.",
            extract_twitch_error(&body)
        );
    }

    let fresh: TokenEndpointResponse = resp
        .json()
        .await
        .context("Неверный формат ответа при обновлении токена Twitch")?;

    let mut updated = tokens.clone();
    updated.access_token = fresh.access_token;
    if !fresh.refresh_token.is_empty() {
        updated.refresh_token = fresh.refresh_token;
    }
    if !fresh.scope.is_empty() {
        updated.scopes = fresh.scope;
    }
    updated.expires_at_unix = now_unix().saturating_add(fresh.expires_in.max(3600));
    Ok(updated)
}

/// Ensures the token is fresh (refreshes & saves if expiring soon or `force_refresh` is true).
pub async fn ensure_valid_tokens(
    http: &reqwest::Client,
    auth_path: &Path,
    tokens: &TwitchAuthTokens,
    force_refresh: bool,
) -> Result<TwitchAuthTokens> {
    if !force_refresh && !tokens.is_expiring_soon() {
        return Ok(tokens.clone());
    }
    let refreshed = refresh_access_token(http, tokens).await?;
    if let Err(e) = refreshed.save_to(auth_path) {
        warn!("Failed to persist refreshed Twitch auth tokens: {e}");
    }
    Ok(refreshed)
}

pub async fn revoke_token(http: &reqwest::Client, tokens: &TwitchAuthTokens) {
    let _ = http
        .post(REVOKE_URL)
        .form(&[
            ("client_id", tokens.client_id.as_str()),
            ("token", tokens.access_token.as_str()),
        ])
        .send()
        .await;
}

async fn fetch_display_name(
    http: &reqwest::Client,
    client_id: &str,
    access_token: &str,
    user_id: &str,
) -> Result<String> {
    let resp = http
        .get(HELIX_USERS_URL)
        .query(&[("id", user_id)])
        .header("Client-Id", client_id)
        .header("Authorization", format!("Bearer {access_token}"))
        .send()
        .await?;
    if !resp.status().is_success() {
        bail!("Helix users status {}", resp.status());
    }
    let body: HelixUsersResponse = resp.json().await?;
    body.data
        .into_iter()
        .next()
        .map(|u| {
            if u.display_name.is_empty() {
                u.login
            } else {
                u.display_name
            }
        })
        .ok_or_else(|| anyhow!("Empty Helix users response"))
}

/// Fetches all Channel Points custom rewards for the authenticated broadcaster, marking which
/// ones were created by our app (`is_manageable = true`, supporting edit/delete/auto-refund).
pub async fn list_custom_rewards(
    http: &reqwest::Client,
    auth_path: &Path,
    tokens: &TwitchAuthTokens,
) -> Result<(Vec<CustomReward>, TwitchAuthTokens)> {
    let mut tok = ensure_valid_tokens(http, auth_path, tokens, false).await?;

    let mut resp = send_get_rewards(http, &tok, false).await?;
    if resp.status() == StatusCode::UNAUTHORIZED {
        tok = ensure_valid_tokens(http, auth_path, &tok, true).await?;
        resp = send_get_rewards(http, &tok, false).await?;
    }

    if !resp.status().is_success() {
        return Err(map_rewards_error(resp.status(), &resp.text().await.unwrap_or_default()));
    }
    let all_dto: HelixRewardsResponse = resp
        .json()
        .await
        .context("Неверный формат списка наград Twitch")?;

    // Secondary query to identify rewards manageable by this exact Client-Id
    let manageable_ids: HashSet<String> = match send_get_rewards(http, &tok, true).await {
        Ok(r) if r.status().is_success() => r
            .json::<HelixRewardsResponse>()
            .await
            .map(|d| d.data.into_iter().map(|x| x.id).collect())
            .unwrap_or_default(),
        _ => HashSet::new(),
    };

    let mut rewards: Vec<CustomReward> = all_dto
        .data
        .into_iter()
        .map(|d| {
            let is_manageable = manageable_ids.contains(&d.id);
            CustomReward {
                id: d.id,
                title: d.title,
                cost: d.cost,
                prompt: d.prompt,
                is_enabled: d.is_enabled,
                is_paused: d.is_paused,
                is_user_input_required: d.is_user_input_required,
                is_manageable,
            }
        })
        .collect();

    // Sort: manageable first, then enabled, then by cost ascending, then title
    rewards.sort_by(|a, b| {
        b.is_manageable
            .cmp(&a.is_manageable)
            .then_with(|| b.is_enabled.cmp(&a.is_enabled))
            .then_with(|| a.cost.cmp(&b.cost))
            .then_with(|| a.title.to_lowercase().cmp(&b.title.to_lowercase()))
    });

    Ok((rewards, tok))
}

async fn send_get_rewards(
    http: &reqwest::Client,
    tok: &TwitchAuthTokens,
    only_manageable: bool,
) -> Result<reqwest::Response> {
    let mut req = http
        .get(HELIX_REWARDS_URL)
        .query(&[("broadcaster_id", tok.user_id.as_str())])
        .header("Client-Id", &tok.client_id)
        .header("Authorization", format!("Bearer {}", tok.access_token));
    if only_manageable {
        req = req.query(&[("only_manageable_rewards", "true")]);
    }
    req.send()
        .await
        .context("Ошибка сети при запросе наград Twitch")
}

/// Creates a new custom reward owned by ChatSynth (`is_manageable = true`).
pub async fn create_custom_reward(
    http: &reqwest::Client,
    auth_path: &Path,
    tokens: &TwitchAuthTokens,
    params: &CreateRewardParams,
) -> Result<(CustomReward, TwitchAuthTokens)> {
    let title = params.title.trim();
    if title.is_empty() {
        bail!("Введите название награды");
    }
    if params.cost == 0 {
        bail!("Стоимость награды должна быть больше 0");
    }

    let mut tok = ensure_valid_tokens(http, auth_path, tokens, false).await?;
    let payload = serde_json::json!({
        "title": title,
        "cost": params.cost,
        "prompt": params.prompt.trim(),
        "is_enabled": true,
        "is_user_input_required": params.is_user_input_required,
        "should_redemptions_skip_request_queue": params.should_redemptions_skip_request_queue,
    });

    let mut resp = http
        .post(HELIX_REWARDS_URL)
        .query(&[("broadcaster_id", tok.user_id.as_str())])
        .header("Client-Id", &tok.client_id)
        .header("Authorization", format!("Bearer {}", tok.access_token))
        .json(&payload)
        .send()
        .await
        .context("Ошибка сети при создании награды Twitch")?;

    if resp.status() == StatusCode::UNAUTHORIZED {
        tok = ensure_valid_tokens(http, auth_path, &tok, true).await?;
        resp = http
            .post(HELIX_REWARDS_URL)
            .query(&[("broadcaster_id", tok.user_id.as_str())])
            .header("Client-Id", &tok.client_id)
            .header("Authorization", format!("Bearer {}", tok.access_token))
            .json(&payload)
            .send()
            .await
            .context("Ошибка сети при создании награды Twitch")?;
    }

    if !resp.status().is_success() {
        return Err(map_rewards_error(resp.status(), &resp.text().await.unwrap_or_default()));
    }

    let parsed: HelixRewardsResponse = resp
        .json()
        .await
        .context("Неверный формат ответа при создании награды Twitch")?;
    let dto = parsed
        .data
        .into_iter()
        .next()
        .ok_or_else(|| anyhow!("Twitch не вернул созданную награду"))?;

    Ok((
        CustomReward {
            id: dto.id,
            title: dto.title,
            cost: dto.cost,
            prompt: dto.prompt,
            is_enabled: dto.is_enabled,
            is_paused: dto.is_paused,
            is_user_input_required: dto.is_user_input_required,
            is_manageable: true,
        },
        tok,
    ))
}

/// Enables or disables a manageable reward created by ChatSynth.
pub async fn update_custom_reward_enabled(
    http: &reqwest::Client,
    auth_path: &Path,
    tokens: &TwitchAuthTokens,
    reward_id: &str,
    is_enabled: bool,
) -> Result<TwitchAuthTokens> {
    let mut tok = ensure_valid_tokens(http, auth_path, tokens, false).await?;
    let payload = serde_json::json!({ "is_enabled": is_enabled });

    let mut resp = http
        .patch(HELIX_REWARDS_URL)
        .query(&[
            ("broadcaster_id", tok.user_id.as_str()),
            ("id", reward_id),
        ])
        .header("Client-Id", &tok.client_id)
        .header("Authorization", format!("Bearer {}", tok.access_token))
        .json(&payload)
        .send()
        .await
        .context("Ошибка сети при обновлении награды Twitch")?;

    if resp.status() == StatusCode::UNAUTHORIZED {
        tok = ensure_valid_tokens(http, auth_path, &tok, true).await?;
        resp = http
            .patch(HELIX_REWARDS_URL)
            .query(&[
                ("broadcaster_id", tok.user_id.as_str()),
                ("id", reward_id),
            ])
            .header("Client-Id", &tok.client_id)
            .header("Authorization", format!("Bearer {}", tok.access_token))
            .json(&payload)
            .send()
            .await
            .context("Ошибка сети при обновлении награды Twitch")?;
    }

    if !resp.status().is_success() {
        return Err(map_rewards_error(resp.status(), &resp.text().await.unwrap_or_default()));
    }
    Ok(tok)
}

/// Deletes a manageable reward created by ChatSynth.
pub async fn delete_custom_reward(
    http: &reqwest::Client,
    auth_path: &Path,
    tokens: &TwitchAuthTokens,
    reward_id: &str,
) -> Result<TwitchAuthTokens> {
    let mut tok = ensure_valid_tokens(http, auth_path, tokens, false).await?;

    let mut resp = http
        .delete(HELIX_REWARDS_URL)
        .query(&[
            ("broadcaster_id", tok.user_id.as_str()),
            ("id", reward_id),
        ])
        .header("Client-Id", &tok.client_id)
        .header("Authorization", format!("Bearer {}", tok.access_token))
        .send()
        .await
        .context("Ошибка сети при удалении награды Twitch")?;

    if resp.status() == StatusCode::UNAUTHORIZED {
        tok = ensure_valid_tokens(http, auth_path, &tok, true).await?;
        resp = http
            .delete(HELIX_REWARDS_URL)
            .query(&[
                ("broadcaster_id", tok.user_id.as_str()),
                ("id", reward_id),
            ])
            .header("Client-Id", &tok.client_id)
            .header("Authorization", format!("Bearer {}", tok.access_token))
            .send()
            .await
            .context("Ошибка сети при удалении награды Twitch")?;
    }

    if !resp.status().is_success() {
        return Err(map_rewards_error(resp.status(), &resp.text().await.unwrap_or_default()));
    }
    Ok(tok)
}

/// Marks a redemption for a manageable reward as `FULFILLED` or `CANCELED` (refunds points).
pub async fn update_redemption_status(
    http: &reqwest::Client,
    auth_path: &Path,
    tokens: &TwitchAuthTokens,
    reward_id: &str,
    redemption_id: &str,
    status: RedemptionStatus,
) -> Result<TwitchAuthTokens> {
    let mut tok = ensure_valid_tokens(http, auth_path, tokens, false).await?;
    let payload = serde_json::json!({ "status": status.as_twitch_str() });

    let mut resp = http
        .patch(HELIX_REDEMPTIONS_URL)
        .query(&[
            ("broadcaster_id", tok.user_id.as_str()),
            ("reward_id", reward_id),
            ("id", redemption_id),
        ])
        .header("Client-Id", &tok.client_id)
        .header("Authorization", format!("Bearer {}", tok.access_token))
        .json(&payload)
        .send()
        .await
        .context("Ошибка сети при обновлении статуса награды Twitch")?;

    if resp.status() == StatusCode::UNAUTHORIZED {
        tok = ensure_valid_tokens(http, auth_path, &tok, true).await?;
        resp = http
            .patch(HELIX_REDEMPTIONS_URL)
            .query(&[
                ("broadcaster_id", tok.user_id.as_str()),
                ("reward_id", reward_id),
                ("id", redemption_id),
            ])
            .header("Client-Id", &tok.client_id)
            .header("Authorization", format!("Bearer {}", tok.access_token))
            .json(&payload)
            .send()
            .await
            .context("Ошибка сети при обновлении статуса награды Twitch")?;
    }

    if !resp.status().is_success() {
        return Err(map_rewards_error(resp.status(), &resp.text().await.unwrap_or_default()));
    }
    Ok(tok)
}

fn map_rewards_error(status: StatusCode, raw_body: &str) -> anyhow::Error {
    let msg = extract_twitch_error(raw_body);
    let lower = msg.to_lowercase();
    if status == StatusCode::FORBIDDEN {
        if lower.contains("partner") || lower.contains("affiliate") || lower.contains("broadcaster") {
            return anyhow!(
                "Баллы канала доступны только для аккаунтов Twitch Компаньон (Affiliate) или Партнёр (Partner)"
            );
        }
        if lower.contains("client") || lower.contains("created by") || lower.contains("manage") {
            return anyhow!(
                "Управлять и возвращать баллы можно только для наград, созданных в ChatSynth"
            );
        }
        return anyhow!("Нет прав Twitch API (403): {msg}");
    }
    if status == StatusCode::BAD_REQUEST && lower.contains("duplicate") {
        return anyhow!("Награда с таким названием уже существует на вашем канале");
    }
    anyhow!("Ошибка Twitch API ({status}): {msg}")
}

pub(crate) fn extract_twitch_error(raw: &str) -> String {
    if let Ok(err) = serde_json::from_str::<TwitchErrorBody>(raw)
        && !err.message.is_empty()
    {
        return err.message;
    }
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        "пустой ответ".to_string()
    } else {
        trimmed.chars().take(180).collect()
    }
}

fn now_unix() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

pub fn percent_encode(input: &str) -> String {
    let mut out = String::with_capacity(input.len() + 8);
    for b in input.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            use std::fmt::Write;
            let _ = write!(out, "%{b:02X}");
        }
    }
    out
}

pub fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            b'%' if i + 2 < bytes.len() => {
                if let Ok(hex_str) = std::str::from_utf8(&bytes[i + 1..i + 3])
                    && let Ok(val) = u8::from_str_radix(hex_str, 16)
                {
                    out.push(val);
                    i += 3;
                    continue;
                }
                out.push(b'%');
                i += 1;
            }
            b => {
                out.push(b);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

pub fn parse_query_params(query: &str) -> HashMap<String, String> {
    let mut map = HashMap::new();
    for pair in query.split('&') {
        if pair.is_empty() {
            continue;
        }
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        map.insert(percent_decode(k), percent_decode(v));
    }
    map
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pkce_s256_matches_rfc7636_test_vector() {
        // RFC 7636 Appendix B test vector
        let verifier = "dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk";
        let expected = "E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM";
        assert_eq!(compute_code_challenge(verifier), expected);
    }

    #[test]
    fn generated_verifier_is_valid_length_and_charset() {
        let v = generate_code_verifier();
        assert_eq!(v.len(), 64);
        assert!(
            v.bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~'))
        );
    }

    #[test]
    fn authorize_url_encodes_redirect_and_scopes() {
        let url = build_authorize_url(
            DEFAULT_TWITCH_CLIENT_ID,
            TWITCH_REDIRECT_URI,
            TWITCH_SCOPES,
            "state123",
            "chal456",
        );
        assert!(url.contains("client_id=3akku8vbzy29531tx5ltsceoxie682"));
        assert!(url.contains("redirect_uri=http%3A%2F%2Flocalhost%3A17563%2Fcallback"));
        assert!(url.contains("scope=channel%3Amanage%3Aredemptions"));
        assert!(url.contains("code_challenge=chal456"));
        assert!(url.contains("code_challenge_method=S256"));
        assert!(url.contains("state=state123"));
    }

    #[test]
    fn query_param_parsing_decodes_percent_and_plus() {
        let map = parse_query_params("code=abc%2B123&state=xyz&error_description=access+denied");
        assert_eq!(map.get("code").map(String::as_str), Some("abc+123"));
        assert_eq!(map.get("state").map(String::as_str), Some("xyz"));
        assert_eq!(
            map.get("error_description").map(String::as_str),
            Some("access denied")
        );
    }

    #[test]
    fn auth_tokens_roundtrip_file() {
        let dir = std::env::temp_dir().join(format!("chatsynth_auth_test_{}", std::process::id()));
        let path = dir.join("twitch_auth.json");
        let tok = TwitchAuthTokens {
            client_id: DEFAULT_TWITCH_CLIENT_ID.to_string(),
            access_token: "acc".to_string(),
            refresh_token: "ref".to_string(),
            user_id: "12345".to_string(),
            login: "sewsnek".to_string(),
            display_name: "sewsnek".to_string(),
            scopes: vec![TWITCH_SCOPES.to_string()],
            expires_at_unix: 9_999_999_999,
        };
        tok.save_to(&path).unwrap();
        let loaded = TwitchAuthTokens::load_from(&path).unwrap().unwrap();
        assert_eq!(loaded.user_id, "12345");
        assert_eq!(loaded.login, "sewsnek");
        assert_eq!(loaded.access_token, "acc");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
