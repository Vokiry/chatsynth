use chatsynth_core::models::{download_and_extract_model, fetch_catalog, scan_local_models};
use chatsynth_core::tts::local::{LocalTtsEngine, build_local_voice_options};
use std::path::PathBuf;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let base_dir = std::env::args()
        .nth(1)
        .map(PathBuf::from)
        .unwrap_or_else(|| std::env::temp_dir().join("chatsynth_probe_local"));
    let voices_dir = base_dir.join("voices");
    let cache_path = base_dir.join("catalog.json");

    println!("Fetching sherpa-onnx tts-models catalog...");
    let catalog = fetch_catalog(&cache_path, false).await?;
    println!("Catalog entries: {}", catalog.len());

    let ru_entry = catalog
        .iter()
        .find(|e| e.name.contains("ru_RU-irina-medium") || e.lang_code == "ru")
        .expect("No Russian model found in catalog");
    println!(
        "Selected model: {} ({:.1} MB)",
        ru_entry.name,
        ru_entry.size_bytes as f64 / (1024.0 * 1024.0)
    );

    let extracted = download_and_extract_model(&ru_entry.url, &ru_entry.filename, &voices_dir, |p| {
        if ((p * 100.0) as u32).is_multiple_of(25) {
            print!(".");
        }
    })
    .await?;
    println!("\nExtracted to {}", extracted.display());

    let mut models = scan_local_models(&voices_dir);
    let engine = LocalTtsEngine::new(models.clone(), 2);
    for m in &mut models {
        engine.probe_and_cache_model(m)?;
    }
    let voices = build_local_voice_options(&models);
    println!("Discovered local voices: {voices:?}");

    let first_voice = &voices.first().expect("no valid voice").id;
    let clip = engine.synthesize_single_blocking(
        first_voice,
        "Привет чат! Проверка локального синтеза речи на процессоре.",
        1.0,
    )?;
    println!(
        "Synthesized: {} samples @ {} Hz, {:.2}s, rms={:.4}",
        clip.samples.len(),
        clip.sample_rate,
        clip.duration_secs(),
        clip.rms()
    );
    assert!(clip.sample_rate > 0);
    assert!(!clip.samples.is_empty());
    assert!(clip.rms() > 0.01);
    Ok(())
}
