use crate::voice::TextLang;
use anyhow::{Context, Result, bail};
use bzip2::read::BzDecoder;
use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use std::fs::{self, File};
use std::io::Write;
use std::path::{Component, Path, PathBuf};
use std::time::{Duration, SystemTime};
use tar::Archive;
use tracing::{debug, info};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ModelKind {
    PiperVits,
    Kokoro,
    Matcha,
}

impl ModelKind {
    pub fn label(&self) -> &'static str {
        match self {
            Self::PiperVits => "Piper VITS",
            Self::Kokoro => "Kokoro",
            Self::Matcha => "Matcha",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct ModelSidecarMeta {
    pub num_speakers: usize,
    pub sample_rate: i32,
}

#[derive(Debug, Clone)]
pub struct LocalModelInfo {
    pub id: String,
    pub display_name: String,
    pub path: PathBuf,
    pub kind: ModelKind,
    pub lang_hint: Option<TextLang>,
    pub valid: bool,
    pub error_reason: Option<String>,
    pub onnx_path: PathBuf,
    pub vocoder_path: Option<PathBuf>,
    pub tokens_path: PathBuf,
    pub data_dir: Option<PathBuf>,
    pub voices_bin: Option<PathBuf>,
    pub lexicon_path: Option<PathBuf>,
    pub num_speakers: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CatalogEntry {
    pub name: String,
    pub filename: String,
    pub url: String,
    pub size_bytes: u64,
    pub lang_code: String,
    pub kind_label: String,
    pub license_note: String,
}

#[derive(Debug, Deserialize)]
struct GitHubRelease {
    #[serde(default)]
    assets: Vec<GitHubAsset>,
}

#[derive(Debug, Deserialize)]
struct GitHubAsset {
    name: String,
    size: u64,
    browser_download_url: String,
}

pub fn infer_lang_hint(name: &str) -> Option<TextLang> {
    let lower = name.to_lowercase();
    if lower.contains("ru_ru") || lower.contains("-ru-") || lower.contains("_ru_") {
        Some(TextLang::Ru)
    } else if lower.contains("en_us")
        || lower.contains("en_gb")
        || lower.contains("-en-")
        || lower.contains("_en_")
    {
        Some(TextLang::En)
    } else {
        None
    }
}

pub fn pretty_model_name(dir_name: &str) -> String {
    dir_name
        .strip_prefix("vits-piper-")
        .or_else(|| dir_name.strip_prefix("kokoro-"))
        .or_else(|| dir_name.strip_prefix("matcha-"))
        .unwrap_or(dir_name)
        .to_string()
}

pub fn read_sidecar_meta(model_dir: &Path) -> Option<ModelSidecarMeta> {
    let meta_path = model_dir.join(".chatsynth-meta.json");
    let raw = fs::read_to_string(meta_path).ok()?;
    serde_json::from_str(&raw).ok()
}

pub fn write_sidecar_meta(model_dir: &Path, meta: &ModelSidecarMeta) {
    let meta_path = model_dir.join(".chatsynth-meta.json");
    if let Ok(json) = serde_json::to_string_pretty(meta) {
        let _ = fs::write(meta_path, json);
    }
}

/// Scans `voices_dir` for installed sherpa-onnx TTS model subdirectories.
pub fn scan_local_models(voices_dir: &Path) -> Vec<LocalModelInfo> {
    if !voices_dir.exists() {
        return Vec::new();
    }
    let Ok(entries) = fs::read_dir(voices_dir) else {
        return Vec::new();
    };

    let mut dirs: Vec<PathBuf> = entries
        .filter_map(|e| e.ok().map(|x| x.path()))
        .filter(|p| p.is_dir())
        .collect();
    dirs.sort();

    dirs.into_iter().map(|dir| inspect_model_dir(&dir)).collect()
}

pub fn inspect_model_dir(dir: &Path) -> LocalModelInfo {
    let id = dir
        .file_name()
        .map(|s| s.to_string_lossy().into_owned())
        .unwrap_or_else(|| "model".to_string());
    let display_name = pretty_model_name(&id);
    let lang_hint = infer_lang_hint(&id);

    let tokens_path = dir.join("tokens.txt");
    let data_dir_cand = dir.join("espeak-ng-data");
    let data_dir = data_dir_cand.is_dir().then_some(data_dir_cand);
    let voices_bin_cand = dir.join("voices.bin");
    let voices_bin = voices_bin_cand.is_file().then_some(voices_bin_cand);
    let lexicon_cand = dir.join("lexicon.txt");
    let lexicon_path = lexicon_cand.is_file().then_some(lexicon_cand);

    let mut onnx_files: Vec<PathBuf> = fs::read_dir(dir)
        .ok()
        .into_iter()
        .flatten()
        .filter_map(|e| e.ok().map(|x| x.path()))
        .filter(|p| p.is_file() && p.extension().is_some_and(|ext| ext == "onnx"))
        .collect();
    onnx_files.sort();

    let (kind, onnx_path, vocoder_path) = if voices_bin.is_some() {
        let main_onnx = onnx_files.first().cloned().unwrap_or_default();
        (ModelKind::Kokoro, main_onnx, None)
    } else if id.to_lowercase().contains("matcha") && onnx_files.len() >= 2 {
        let vocoder = onnx_files
            .iter()
            .find(|p| {
                let n = p.file_name().unwrap_or_default().to_string_lossy().to_lowercase();
                n.contains("vocos") || n.contains("hifigan") || n.contains("vocoder")
            })
            .cloned()
            .or_else(|| onnx_files.get(1).cloned());
        let acoustic = onnx_files
            .iter()
            .find(|p| Some(*p) != vocoder.as_ref())
            .cloned()
            .unwrap_or_default();
        (ModelKind::Matcha, acoustic, vocoder)
    } else {
        // Prefer model.onnx or non-int8 if multiple, otherwise first .onnx
        let main_onnx = onnx_files
            .iter()
            .find(|p| p.file_name().is_some_and(|n| n == "model.onnx"))
            .cloned()
            .or_else(|| onnx_files.first().cloned())
            .unwrap_or_default();
        (ModelKind::PiperVits, main_onnx, None)
    };

    let mut error_reason = None;
    if !onnx_path.is_file() {
        error_reason = Some("Не найден .onnx файл модели".to_string());
    } else if !tokens_path.is_file() {
        error_reason = Some("Не найден файл tokens.txt".to_string());
    } else if kind == ModelKind::PiperVits && data_dir.is_none() && lexicon_path.is_none() {
        error_reason = Some("Не найдена папка espeak-ng-data или файл lexicon.txt".to_string());
    } else if kind == ModelKind::Kokoro && voices_bin.is_none() {
        error_reason = Some("Для Kokoro не найден файл voices.bin".to_string());
    } else if kind == ModelKind::Matcha && vocoder_path.is_none() {
        error_reason = Some("Для Matcha не найден файл вокодера (.onnx)".to_string());
    }

    let num_speakers = read_sidecar_meta(dir)
        .map(|m| m.num_speakers.max(1))
        .unwrap_or(1);

    LocalModelInfo {
        id,
        display_name,
        path: dir.to_path_buf(),
        kind,
        lang_hint,
        valid: error_reason.is_none(),
        error_reason,
        onnx_path,
        vocoder_path,
        tokens_path,
        data_dir,
        voices_bin,
        lexicon_path,
        num_speakers,
    }
}

pub fn parse_catalog_asset(name: &str, size: u64, url: String) -> Option<CatalogEntry> {
    if !name.ends_with(".tar.bz2") {
        return None;
    }
    let stem = name.trim_end_matches(".tar.bz2");
    if !(stem.starts_with("vits-piper-")
        || stem.starts_with("kokoro-")
        || stem.starts_with("matcha-"))
    {
        return None;
    }

    let lower = stem.to_lowercase();
    let kind_label = if lower.starts_with("vits-piper-") {
        "Piper VITS"
    } else if lower.starts_with("kokoro-") {
        "Kokoro"
    } else {
        "Matcha"
    }
    .to_string();

    let lang_code = if lower.contains("ru_ru") || lower.contains("-ru-") || lower.contains("_ru_") {
        "ru"
    } else if lower.contains("multi-lang") || lower.contains("multilang") {
        "multi"
    } else if lower.contains("en_us")
        || lower.contains("en_gb")
        || lower.contains("-en-")
        || lower.contains("_en_")
    {
        "en"
    } else {
        "other"
    }
    .to_string();

    let license_note = if lower.starts_with("kokoro-") {
        "Apache-2.0 (см. карточку модели)"
    } else {
        "См. файл LICENSE / README в архиве модели"
    }
    .to_string();

    Some(CatalogEntry {
        name: stem.to_string(),
        filename: name.to_string(),
        url,
        size_bytes: size,
        lang_code,
        kind_label,
        license_note,
    })
}

pub async fn fetch_catalog(cache_path: &Path, force_refresh: bool) -> Result<Vec<CatalogEntry>> {
    if !force_refresh
        && let Ok(meta) = fs::metadata(cache_path)
        && let Ok(modified) = meta.modified()
        && SystemTime::now()
            .duration_since(modified)
            .unwrap_or(Duration::MAX)
            < Duration::from_secs(24 * 3600)
        && let Ok(raw) = fs::read_to_string(cache_path)
        && let Ok(cached) = serde_json::from_str::<Vec<CatalogEntry>>(&raw)
        && !cached.is_empty()
    {
        debug!("Loaded {} TTS catalog entries from cache", cached.len());
        return Ok(cached);
    }

    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(20))
        .user_agent("chatsynth/0.1")
        .build()?;

    let resp = client
        .get("https://api.github.com/repos/k2-fsa/sherpa-onnx/releases/tags/tts-models")
        .send()
        .await
        .context("Не удалось получить каталог моделей с GitHub")?;

    if !resp.status().is_success() {
        bail!("GitHub API вернул статус {}", resp.status());
    }

    let release: GitHubRelease = resp.json().await.context("Некорректный JSON от GitHub")?;
    let mut entries: Vec<CatalogEntry> = release
        .assets
        .into_iter()
        .filter_map(|a| parse_catalog_asset(&a.name, a.size, a.browser_download_url))
        .collect();

    entries.sort_by(|a, b| {
        lang_priority(&a.lang_code)
            .cmp(&lang_priority(&b.lang_code))
            .then_with(|| a.name.cmp(&b.name))
    });

    if let Some(parent) = cache_path.parent() {
        let _ = fs::create_dir_all(parent);
    }
    if let Ok(json) = serde_json::to_string_pretty(&entries) {
        let _ = fs::write(cache_path, json);
    }

    info!("Fetched {} TTS models from GitHub catalog", entries.len());
    Ok(entries)
}

fn lang_priority(code: &str) -> u8 {
    match code {
        "ru" => 0,
        "multi" => 1,
        "en" => 2,
        _ => 3,
    }
}

pub async fn download_and_extract_model<F>(
    url: &str,
    filename: &str,
    voices_dir: &Path,
    on_progress: F,
) -> Result<PathBuf>
where
    F: Fn(f32) + Send + 'static,
{
    fs::create_dir_all(voices_dir)
        .with_context(|| format!("Не удалось создать папку голосов {}", voices_dir.display()))?;

    let safe_name = Path::new(filename)
        .file_name()
        .map(|s| s.to_string_lossy().into_owned())
        .unwrap_or_else(|| "model.tar.bz2".to_string());
    let temp_archive = voices_dir.join(format!(".download_{safe_name}.part"));

    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(600))
        .user_agent("chatsynth/0.1")
        .build()?;

    let resp = client
        .get(url)
        .send()
        .await
        .context("Ошибка при скачивании архива модели")?;
    if !resp.status().is_success() {
        bail!("Ошибка скачивания: HTTP {}", resp.status());
    }

    let total = resp.content_length().unwrap_or(0);
    let mut downloaded = 0u64;
    let mut file = File::create(&temp_archive)
        .with_context(|| format!("Не удалось создать {}", temp_archive.display()))?;

    let mut stream = resp.bytes_stream();
    while let Some(chunk_res) = stream.next().await {
        let chunk = chunk_res.context("Обрыв при загрузке архива модели")?;
        file.write_all(&chunk)?;
        downloaded += chunk.len() as u64;
        if total > 0 {
            on_progress((downloaded as f32 / total as f32).clamp(0.0, 0.95));
        }
    }
    file.flush()?;
    drop(file);

    let archive_c = temp_archive.clone();
    let voices_c = voices_dir.to_path_buf();
    let extracted = tokio::task::spawn_blocking(move || import_tar_bz2(&archive_c, &voices_c))
        .await??;
    let _ = fs::remove_file(&temp_archive);
    on_progress(1.0);
    Ok(extracted)
}

/// Safely extracts a `.tar.bz2` model archive into `voices_dir`, guarding against path traversal.
pub fn import_tar_bz2(archive_path: &Path, voices_dir: &Path) -> Result<PathBuf> {
    fs::create_dir_all(voices_dir)?;

    // First pass: inspect entry paths to ensure safety and check if there is a single top-level dir.
    let mut first_components = std::collections::HashSet::new();
    {
        let file = File::open(archive_path)
            .with_context(|| format!("Не удалось открыть архив {}", archive_path.display()))?;
        let bz = BzDecoder::new(file);
        let mut archive = Archive::new(bz);
        for entry in archive.entries()? {
            let entry = entry?;
            let path = entry.path()?;
            validate_safe_rel_path(&path)?;
            if entry.header().entry_type().is_symlink() || entry.header().entry_type().is_hard_link()
            {
                bail!("Архив содержит небезопасные ссылки: {}", path.display());
            }
            if let Some(Component::Normal(first)) = path.components().next() {
                first_components.insert(first.to_string_lossy().into_owned());
            }
        }
    }

    let archive_stem = archive_path
        .file_name()
        .map(|s| s.to_string_lossy().into_owned())
        .unwrap_or_else(|| "model".to_string())
        .trim_start_matches(".download_")
        .trim_end_matches(".part")
        .trim_end_matches(".tar.bz2")
        .trim_end_matches(".tbz2")
        .to_string();

    let (dest_root, result_dir) = if first_components.len() == 1 {
        let single_top = first_components.into_iter().next().unwrap();
        (voices_dir.to_path_buf(), voices_dir.join(single_top))
    } else {
        let sub = voices_dir.join(&archive_stem);
        fs::create_dir_all(&sub)?;
        (sub.clone(), sub)
    };

    let file = File::open(archive_path)?;
    let bz = BzDecoder::new(file);
    let mut archive = Archive::new(bz);
    for entry in archive.entries()? {
        let mut entry = entry?;
        let rel_path = entry.path()?.into_owned();
        validate_safe_rel_path(&rel_path)?;
        let out_path = dest_root.join(&rel_path);
        if entry.header().entry_type().is_dir() {
            fs::create_dir_all(&out_path)?;
        } else if entry.header().entry_type().is_file() {
            if let Some(parent) = out_path.parent() {
                fs::create_dir_all(parent)?;
            }
            entry.unpack(&out_path)?;
        }
    }

    Ok(result_dir)
}

fn validate_safe_rel_path(path: &Path) -> Result<()> {
    if path.is_absolute() {
        bail!("Небезопасный абсолютный путь в архиве: {}", path.display());
    }
    for comp in path.components() {
        match comp {
            Component::Normal(_) | Component::CurDir => {}
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => {
                bail!("Обнаружен path traversal в архиве: {}", path.display());
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use bzip2::Compression;
    use bzip2::write::BzEncoder;

    #[test]
    fn scanner_validates_piper_model_and_detects_missing_files() {
        let root = std::env::temp_dir().join(format!("chatsynth_modscan_{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);

        let valid_dir = root.join("vits-piper-ru_RU-irina-medium");
        fs::create_dir_all(valid_dir.join("espeak-ng-data")).unwrap();
        fs::write(valid_dir.join("ru_RU-irina-medium.onnx"), b"stub").unwrap();
        fs::write(valid_dir.join("tokens.txt"), b"a 0\n").unwrap();

        let broken_dir = root.join("vits-piper-en_US-broken");
        fs::create_dir_all(broken_dir.join("espeak-ng-data")).unwrap();
        fs::write(broken_dir.join("en_US.onnx"), b"stub").unwrap();
        // missing tokens.txt

        let models = scan_local_models(&root);
        assert_eq!(models.len(), 2);

        let broken = models.iter().find(|m| m.id == "vits-piper-en_US-broken").unwrap();
        assert!(!broken.valid);
        assert!(broken.error_reason.as_deref().unwrap().contains("tokens.txt"));

        let ok = models.iter().find(|m| m.id == "vits-piper-ru_RU-irina-medium").unwrap();
        assert!(ok.valid);
        assert_eq!(ok.kind, ModelKind::PiperVits);
        assert_eq!(ok.lang_hint, Some(TextLang::Ru));

        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn catalog_asset_parser_filters_and_tags_languages() {
        assert!(parse_catalog_asset("espeak-ng-data.tar.bz2", 100, "u".into()).is_none());
        let ru = parse_catalog_asset(
            "vits-piper-ru_RU-irina-medium.tar.bz2",
            60_000_000,
            "https://example.com/ru.tar.bz2".into(),
        )
        .unwrap();
        assert_eq!(ru.lang_code, "ru");
        assert_eq!(ru.kind_label, "Piper VITS");

        let kokoro = parse_catalog_asset(
            "kokoro-multi-lang-v1_0.tar.bz2",
            300_000_000,
            "https://example.com/k.tar.bz2".into(),
        )
        .unwrap();
        assert_eq!(kokoro.lang_code, "multi");
        assert_eq!(kokoro.kind_label, "Kokoro");
    }

    #[test]
    fn import_tar_bz2_rejects_path_traversal() {
        let root = std::env::temp_dir().join(format!("chatsynth_zipslip_{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).unwrap();

        let bad_archive = root.join("evil.tar.bz2");
        {
            let file = File::create(&bad_archive).unwrap();
            let bz = BzEncoder::new(file, Compression::fast());
            let mut builder = tar::Builder::new(bz);
            let data = b"pwn";
            let mut header = tar::Header::new_gnu();
            header.set_size(data.len() as u64);
            header.set_mode(0o644);
            header.set_cksum();
            // Bypass Builder's path check by writing raw header name bytes
            let path_bytes = b"../outside.txt";
            header.as_old_mut().name[..path_bytes.len()].copy_from_slice(path_bytes);
            header.set_cksum();
            builder.append(&header, &data[..]).unwrap();
            builder.finish().unwrap();
        }

        let voices = root.join("voices");
        let res = import_tar_bz2(&bad_archive, &voices);
        assert!(res.is_err(), "path traversal must be rejected");
        let _ = fs::remove_dir_all(&root);
    }
}
