use futures::StreamExt;
use parking_lot::Mutex;
use serde_json::{json, Value};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

#[derive(Default)]
struct InstallState {
    installing: bool,
    progress: u8,
    message: String,
    error: String,
}

/// FFmpeg 运行时：优先使用 /state/ffmpeg 下的用户安装版，其次查找 PATH 中的系统版。
/// 安装包为静态构建压缩包，下载解压后只保留 ffmpeg 二进制，重启/升级不丢。
pub struct FfmpegRuntime {
    state: Mutex<InstallState>,
}

pub fn local_binary_path(state_dir: &str) -> PathBuf {
    PathBuf::from(state_dir)
        .join("ffmpeg")
        .join(if cfg!(windows) { "ffmpeg.exe" } else { "ffmpeg" })
}

pub fn which(state_dir: &str) -> Option<String> {
    let local = local_binary_path(state_dir);
    if local.is_file() {
        return Some(local.to_string_lossy().to_string());
    }
    std::env::var_os("PATH").and_then(|paths| {
        std::env::split_paths(&paths).find_map(|p| {
            let c = p.join(if cfg!(windows) { "ffmpeg.exe" } else { "ffmpeg" });
            if c.is_file() {
                Some(c.to_string_lossy().to_string())
            } else {
                None
            }
        })
    })
}

pub fn version_of(bin: &str) -> String {
    let Ok(out) = std::process::Command::new(bin).arg("-version").output() else {
        return String::new();
    };
    let text = String::from_utf8_lossy(&out.stdout);
    let first = text.lines().next().unwrap_or("").trim();
    first
        .strip_prefix("ffmpeg version ")
        .unwrap_or(first)
        .split_whitespace()
        .next()
        .unwrap_or("")
        .to_string()
}

fn install_url() -> Result<String, String> {
    if let Ok(custom) = std::env::var("FFMPEG_INSTALL_URL") {
        let custom = custom.trim().to_string();
        if !custom.is_empty() {
            return Ok(custom);
        }
    }
    let url = match std::env::consts::ARCH {
        "x86_64" => {
            "https://github.com/FFmpeg-Builds/FFmpeg-Builds/releases/download/latest/ffmpeg-master-latest-linux64-gpl.tar.xz"
        }
        "aarch64" => {
            "https://github.com/FFmpeg-Builds/FFmpeg-Builds/releases/download/latest/ffmpeg-master-latest-linuxarm64-gpl.tar.xz"
        }
        other => {
            return Err(format!(
                "暂不支持自动安装当前架构 ({other}) 的 FFmpeg，请手动安装 ffmpeg 并加入 PATH"
            ))
        }
    };
    Ok(url.to_string())
}

impl FfmpegRuntime {
    pub fn new() -> Self {
        Self {
            state: Mutex::new(InstallState::default()),
        }
    }

    fn set_progress(&self, progress: u8, message: &str) {
        let mut st = self.state.lock();
        st.progress = progress.min(99);
        st.message = message.to_string();
    }

    pub fn status(&self, state_dir: &str) -> Value {
        let local_path = local_binary_path(state_dir);
        let local = local_path.is_file();
        let bin = which(state_dir);
        let version = bin.as_deref().map(version_of).unwrap_or_default();
        let st = self.state.lock();
        json!({
            "ok": true,
            "installed": bin.is_some(),
            "local": local,
            "path": bin.clone().unwrap_or_default(),
            "version": version,
            "installing": st.installing,
            "progress": st.progress,
            "error": st.error,
            "message": st.message,
        })
    }

    pub fn start_install(self: &Arc<Self>, state_dir: &str) -> Result<(), String> {
        if which(state_dir).is_some() {
            return Err("FFmpeg 已安装".into());
        }
        {
            let mut st = self.state.lock();
            if st.installing {
                return Err("FFmpeg 正在安装中，请稍候".into());
            }
            st.installing = true;
            st.progress = 0;
            st.error.clear();
            st.message = "准备下载…".into();
        }
        let me = self.clone();
        let state_dir = state_dir.to_string();
        tokio::spawn(async move {
            let result = install_worker(&state_dir, me.clone()).await;
            let mut st = me.state.lock();
            st.installing = false;
            match result {
                Ok(()) => {
                    st.progress = 100;
                    st.message = "安装完成".into();
                    st.error.clear();
                }
                Err(e) => {
                    st.message.clear();
                    st.error = e;
                }
            }
        });
        Ok(())
    }
}

async fn install_worker(state_dir: &str, runtime: Arc<FfmpegRuntime>) -> Result<(), String> {
    let url = install_url()?;
    let dir = PathBuf::from(state_dir).join("ffmpeg");
    tokio::fs::create_dir_all(&dir)
        .await
        .map_err(|e| format!("创建 FFmpeg 目录失败: {e}"))?;
    let tmp = dir.join("ffmpeg.download");
    let _ = tokio::fs::remove_file(&tmp).await;

    let client = reqwest::Client::builder()
        .user_agent("ark-push-ffmpeg-installer/1.0")
        .timeout(Duration::from_secs(1800))
        .build()
        .map_err(|e| format!("初始化下载器失败: {e}"))?;
    let resp = client
        .get(&url)
        .send()
        .await
        .map_err(|e| format!("下载 FFmpeg 失败: {e}"))?;
    if !resp.status().is_success() {
        return Err(format!("下载 FFmpeg 失败: HTTP {}", resp.status()));
    }
    let total = resp.content_length().unwrap_or(0);
    let mut file = tokio::fs::File::create(&tmp)
        .await
        .map_err(|e| format!("创建临时文件失败: {e}"))?;
    let mut stream = resp.bytes_stream();
    let mut downloaded: u64 = 0;
    let mut last_pct: u8 = u8::MAX;
    {
        use tokio::io::AsyncWriteExt;
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(|e| format!("下载 FFmpeg 中断: {e}"))?;
            file.write_all(&chunk)
                .await
                .map_err(|e| format!("写入 FFmpeg 失败: {e}"))?;
            downloaded += chunk.len() as u64;
            let pct = if total > 0 {
                ((downloaded.saturating_mul(100) / total).min(99)) as u8
            } else {
                0
            };
            if pct != last_pct {
                last_pct = pct;
                let msg = if total > 0 {
                    format!(
                        "下载中 {:.1} MB / {:.1} MB",
                        downloaded as f64 / 1048576.0,
                        total as f64 / 1048576.0
                    )
                } else {
                    format!("下载中 {:.1} MB", downloaded as f64 / 1048576.0)
                };
                runtime.set_progress(pct, &msg);
            }
        }
        file.flush()
            .await
            .map_err(|e| format!("写入 FFmpeg 失败: {e}"))?;
    }
    drop(file);

    runtime.set_progress(99, "解压 FFmpeg…");
    let dest = local_binary_path(state_dir);
    let _ = tokio::fs::remove_file(&dest).await;
    let tmp_for_extract = tmp.clone();
    let dest_for_extract = dest.clone();
    let extracted = tokio::task::spawn_blocking(move || -> Result<(), String> {
        use std::io::{BufReader, Read};
        let mut magic = [0u8; 6];
        {
            let mut probe = std::fs::File::open(&tmp_for_extract).map_err(|e| e.to_string())?;
            let _ = probe.read(&mut magic);
        }
        let is_xz = magic[0] == 0xFD && &magic[1..6] == b"7zXZ\x00";
        let is_zip = &magic[0..2] == b"PK";
        if is_xz {
            let file = std::fs::File::open(&tmp_for_extract).map_err(|e| e.to_string())?;
            let decoder = xz2::read::XzDecoder::new(BufReader::new(file));
            let mut archive = tar::Archive::new(decoder);
            let entries = archive
                .entries()
                .map_err(|e| format!("读取 FFmpeg 压缩包失败: {e}"))?;
            let mut found = false;
            for entry in entries {
                let mut entry = match entry {
                    Ok(e) => e,
                    Err(_) => continue,
                };
                let path = entry
                    .path()
                    .map(|p| p.to_string_lossy().replace('\\', "/"))
                    .unwrap_or_default();
                if path == "ffmpeg" || path.ends_with("/bin/ffmpeg") || path.ends_with("/ffmpeg") {
                    let mut out =
                        std::fs::File::create(&dest_for_extract).map_err(|e| e.to_string())?;
                    std::io::copy(&mut entry, &mut out).map_err(|e| e.to_string())?;
                    found = true;
                    break;
                }
            }
            if found {
                Ok(())
            } else {
                Err("压缩包内未找到 ffmpeg 可执行文件".to_string())
            }
        } else if is_zip {
            let file = std::fs::File::open(&tmp_for_extract).map_err(|e| e.to_string())?;
            let mut archive =
                zip::ZipArchive::new(file).map_err(|e| format!("读取 FFmpeg zip 失败: {e}"))?;
            let mut found = false;
            for i in 0..archive.len() {
                let Ok(mut entry) = archive.by_index(i) else {
                    continue;
                };
                let name = entry.name().replace('\\', "/");
                if name == "ffmpeg" || name.ends_with("/bin/ffmpeg") || name.ends_with("/ffmpeg") {
                    let mut out =
                        std::fs::File::create(&dest_for_extract).map_err(|e| e.to_string())?;
                    std::io::copy(&mut entry, &mut out).map_err(|e| e.to_string())?;
                    found = true;
                    break;
                }
            }
            if found {
                Ok(())
            } else {
                Err("压缩包内未找到 ffmpeg 可执行文件".to_string())
            }
        } else {
            // 自定义 FFMPEG_INSTALL_URL 指向裸二进制时直接使用。
            std::fs::rename(&tmp_for_extract, &dest_for_extract).map_err(|e| e.to_string())
        }
    })
    .await
    .map_err(|e| format!("解压任务失败: {e}"))?;
    let _ = tokio::fs::remove_file(&tmp).await;
    extracted?;

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&dest, std::fs::Permissions::from_mode(0o755))
            .map_err(|e| format!("设置 FFmpeg 执行权限失败: {e}"))?;
    }
    runtime.set_progress(99, "校验 FFmpeg…");
    let meta = tokio::fs::metadata(&dest)
        .await
        .map_err(|e| format!("FFmpeg 文件不存在: {e}"))?;
    if meta.len() < 100_000 {
        let _ = tokio::fs::remove_file(&dest).await;
        return Err("下载内容不是有效的 FFmpeg 可执行文件".into());
    }
    let bin_str = dest.to_string_lossy().to_string();
    let version = tokio::task::spawn_blocking(move || version_of(&bin_str))
        .await
        .map_err(|e| format!("校验 FFmpeg 失败: {e}"))?;
    if version.is_empty() {
        let _ = tokio::fs::remove_file(&dest).await;
        return Err("FFmpeg 无法执行，可能下载源异常".into());
    }
    tracing::info!("FFmpeg installed to {} ({version})", dest.display());
    Ok(())
}
