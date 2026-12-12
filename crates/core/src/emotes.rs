use serde::Deserialize;
use std::collections::HashSet;
use std::time::Duration;
use tracing::{debug, warn};

/// Fetches global and channel-specific 7TV, BTTV, and FFZ emote names.
/// Network errors are non-fatal; partial results are returned.
pub async fn fetch_third_party_emotes(room_id: &str) -> HashSet<String> {
    let client = match reqwest::Client::builder()
        .timeout(Duration::from_secs(8))
        .user_agent("chatsynth/0.1")
        .build()
    {
        Ok(c) => c,
        Err(e) => {
            warn!("Failed to build reqwest client for emotes: {e}");
            return HashSet::new();
        }
    };

    let (stv_g, stv_c, bttv_g, bttv_c, ffz_g, ffz_c) = tokio::join!(
        fetch_7tv_global(&client),
        fetch_7tv_channel(&client, room_id),
        fetch_bttv_global(&client),
        fetch_bttv_channel(&client, room_id),
        fetch_ffz_global(&client),
        fetch_ffz_channel(&client, room_id),
    );

    let mut set = HashSet::new();
    for list in [stv_g, stv_c, bttv_g, bttv_c, ffz_g, ffz_c] {
        set.extend(list);
    }
    debug!("Loaded {} third-party emotes for room_id={room_id}", set.len());
    set
}

#[derive(Deserialize)]
struct SevenTvSet {
    #[serde(default)]
    emotes: Vec<SevenTvEmote>,
}

#[derive(Deserialize)]
struct SevenTvUser {
    emote_set: Option<SevenTvSet>,
}

#[derive(Deserialize)]
struct SevenTvEmote {
    name: String,
}

async fn fetch_7tv_global(client: &reqwest::Client) -> Vec<String> {
    let Ok(resp) = client.get("https://7tv.io/v3/emote-sets/global").send().await else {
        return Vec::new();
    };
    let Ok(parsed) = resp.json::<SevenTvSet>().await else {
        return Vec::new();
    };
    parsed.emotes.into_iter().map(|e| e.name).collect()
}

async fn fetch_7tv_channel(client: &reqwest::Client, room_id: &str) -> Vec<String> {
    if room_id.is_empty() {
        return Vec::new();
    }
    let url = format!("https://7tv.io/v3/users/twitch/{room_id}");
    let Ok(resp) = client.get(url).send().await else {
        return Vec::new();
    };
    let Ok(parsed) = resp.json::<SevenTvUser>().await else {
        return Vec::new();
    };
    parsed
        .emote_set
        .map(|s| s.emotes.into_iter().map(|e| e.name).collect())
        .unwrap_or_default()
}

#[derive(Deserialize)]
struct BttvEmote {
    code: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct BttvUser {
    #[serde(default)]
    channel_emotes: Vec<BttvEmote>,
    #[serde(default)]
    shared_emotes: Vec<BttvEmote>,
}

async fn fetch_bttv_global(client: &reqwest::Client) -> Vec<String> {
    let Ok(resp) = client
        .get("https://api.betterttv.net/3/cached/emotes/global")
        .send()
        .await
    else {
        return Vec::new();
    };
    let Ok(parsed) = resp.json::<Vec<BttvEmote>>().await else {
        return Vec::new();
    };
    parsed.into_iter().map(|e| e.code).collect()
}

async fn fetch_bttv_channel(client: &reqwest::Client, room_id: &str) -> Vec<String> {
    if room_id.is_empty() {
        return Vec::new();
    }
    let url = format!("https://api.betterttv.net/3/cached/users/twitch/{room_id}");
    let Ok(resp) = client.get(url).send().await else {
        return Vec::new();
    };
    let Ok(parsed) = resp.json::<BttvUser>().await else {
        return Vec::new();
    };
    parsed
        .channel_emotes
        .into_iter()
        .chain(parsed.shared_emotes)
        .map(|e| e.code)
        .collect()
}

#[derive(Deserialize)]
struct FfzRoomResp {
    #[serde(default)]
    sets: std::collections::HashMap<String, FfzSet>,
}

#[derive(Deserialize)]
struct FfzSet {
    #[serde(default)]
    emoticons: Vec<FfzEmote>,
}

#[derive(Deserialize)]
struct FfzEmote {
    name: String,
}

async fn fetch_ffz_global(client: &reqwest::Client) -> Vec<String> {
    let Ok(resp) = client
        .get("https://api.frankerfacez.com/v1/set/global")
        .send()
        .await
    else {
        return Vec::new();
    };
    let Ok(parsed) = resp.json::<FfzRoomResp>().await else {
        return Vec::new();
    };
    parsed
        .sets
        .into_values()
        .flat_map(|s| s.emoticons.into_iter().map(|e| e.name))
        .collect()
}

async fn fetch_ffz_channel(client: &reqwest::Client, room_id: &str) -> Vec<String> {
    if room_id.is_empty() {
        return Vec::new();
    }
    let url = format!("https://api.frankerfacez.com/v1/room/id/{room_id}");
    let Ok(resp) = client.get(url).send().await else {
        return Vec::new();
    };
    let Ok(parsed) = resp.json::<FfzRoomResp>().await else {
        return Vec::new();
    };
    parsed
        .sets
        .into_values()
        .flat_map(|s| s.emoticons.into_iter().map(|e| e.name))
        .collect()
}
