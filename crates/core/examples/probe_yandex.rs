use chatsynth_core::tts::yandex::{YANDEX_VOICES, YandexTtsClient};
use std::collections::HashMap;
use std::hash::{Hash, Hasher};

const CANDIDATE_VOICES: &[&str] = &[
    "good_oksana",
    "evil_oksana",
    "nastya",
    "tanya",
    "levitan",
    "zombie",
    "smoky",
    "marina",
    "lera",
    "alena",
    "filipp",
    "dasha",
    "julia",
    "anton",
    "madirus",
    "nick",
    "dude",
    "voicesearch",
    "masha",
    "alexander",
    "kirill",
    "john",
    "zhanar",
    "saule",
    "nigora",
];

fn hash_bytes(bytes: &[u8]) -> u64 {
    let mut h = std::collections::hash_map::DefaultHasher::new();
    bytes.hash(&mut h);
    h.finish()
}

#[tokio::main]
async fn main() {
    let client = YandexTtsClient::new();
    let phrase = "Привет, это проверка голоса в чате.";

    let mut base_hashes: HashMap<u64, String> = HashMap::new();
    println!("=== Testing configured 13 voices ===");
    for &(id, label) in YANDEX_VOICES {
        match client.fetch_ogg_opus(phrase, id, 1.0, "neutral").await {
            Ok(bytes) => {
                let h = hash_bytes(&bytes);
                let clip = chatsynth_core::tts::yandex::decode_ogg_opus(&bytes);
                match clip {
                    Ok(c) => {
                        println!(
                            "[OK] {id:12} ({label}) -> {} bytes, {:.2}s, rms={:.4}, hash={h:x}",
                            bytes.len(),
                            c.duration_secs(),
                            c.rms()
                        );
                    }
                    Err(e) => println!("[DECODE ERR] {id}: {e}"),
                }
                base_hashes.entry(h).or_insert_with(|| id.to_string());
            }
            Err(e) => println!("[ERR] {id:12} -> {e}"),
        }
    }

    println!("\n=== Testing extra candidate voice IDs ===");
    for &id in CANDIDATE_VOICES {
        match client.fetch_ogg_opus(phrase, id, 1.0, "neutral").await {
            Ok(bytes) => {
                let h = hash_bytes(&bytes);
                if let Some(same_as) = base_hashes.get(&h) {
                    println!("[FALLBACK to {same_as}] {id}");
                } else {
                    println!("[UNIQUE OK] {id} -> {} bytes, hash={h:x}", bytes.len());
                    base_hashes.insert(h, id.to_string());
                }
            }
            Err(e) => println!("[ERR] {id} -> {e}"),
        }
    }
}
