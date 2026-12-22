use futures::StreamExt;
use std::io::{Read, Seek, SeekFrom};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

#[derive(Debug, Clone, Default, PartialEq)]
pub struct MediaProbe {
    pub width: Option<u32>,
    pub height: Option<u32>,
    pub duration: Option<f64>,
}

pub fn resolution_label(width: Option<u32>, height: Option<u32>) -> Option<String> {
    let w = width?;
    let h = height?;
    if w == 0 || h == 0 {
        return None;
    }
    let short = w.min(h);
    let label = if short >= 4320 {
        "8K".to_string()
    } else if short >= 2160 {
        "4K".to_string()
    } else if short >= 1440 {
        "2K".to_string()
    } else if short >= 1080 {
        "1080P".to_string()
    } else if short >= 720 {
        "720P".to_string()
    } else if short >= 480 {
        "480P".to_string()
    } else if short >= 360 {
        "360P".to_string()
    } else {
        format!("{short}P")
    };
    Some(label)
}

pub fn duration_text(secs: Option<f64>) -> Option<String> {
    let s = secs?;
    if !s.is_finite() || s <= 0.0 {
        return None;
    }
    if s < 60.0 {
        return Some(format!("{}秒", s.round().max(1.0) as u64));
    }
    if s < 3600.0 {
        return Some(format!("{}分钟", (s / 60.0).round().max(1.0) as u64));
    }
    let rounded = (s / 3600.0 * 10.0).round() / 10.0;
    if (rounded.fract()).abs() < 0.05 {
        Some(format!("{}小时", rounded.round() as u64))
    } else {
        Some(format!("{:.1}小时", rounded))
    }
}

/// Format seconds as a compact clock label: mm:ss under one hour, hh:mm:ss above.
pub fn duration_clock(secs: Option<f64>) -> Option<String> {
    let s = secs?;
    if !s.is_finite() || s <= 0.0 {
        return None;
    }
    let total = s.round().max(1.0) as u64;
    let h = total / 3600;
    let m = (total % 3600) / 60;
    let sec = total % 60;
    if h > 0 {
        Some(format!("{:02}:{:02}:{:02}", h, m, sec))
    } else {
        Some(format!("{:02}:{:02}", m, sec))
    }
}

pub fn http_client() -> reqwest::Client {
    reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::limited(8))
        .connect_timeout(Duration::from_secs(8))
        .timeout(Duration::from_secs(25))
        .build()
        .unwrap_or_else(|_| reqwest::Client::new())
}

pub enum ProbeSource {
    Local {
        file: std::fs::File,
        size: u64,
    },
    Remote {
        client: reqwest::Client,
        url: String,
        ua: String,
        size: Option<u64>,
    },
    LitePan {
        client: Arc<crate::litepan::LitePanClient>,
        http: reqwest::Client,
        account_id: i64,
        file_id: String,
        file_name: String,
        ua: String,
        direct: Option<String>,
        size: Option<u64>,
    },
}

const MAX_READ: usize = 16 * 1024 * 1024;

impl ProbeSource {
    pub fn local(path: &Path) -> Result<Self, String> {
        let file = std::fs::File::open(path).map_err(|e| format!("打开本地文件失败: {e}"))?;
        let size = file
            .metadata()
            .map_err(|e| format!("读取本地文件信息失败: {e}"))?
            .len();
        Ok(Self::Local { file, size })
    }

    pub fn remote(client: reqwest::Client, url: String, ua: String) -> Self {
        Self::Remote {
            client,
            url,
            ua,
            size: None,
        }
    }

    pub fn litepan(
        client: Arc<crate::litepan::LitePanClient>,
        http: reqwest::Client,
        account_id: i64,
        file_id: String,
        file_name: String,
        ua: String,
    ) -> Self {
        Self::LitePan {
            client,
            http,
            account_id,
            file_id,
            file_name,
            ua,
            direct: None,
            size: None,
        }
    }

    pub async fn size(&mut self) -> Result<u64, String> {
        match self {
            Self::Local { size, .. } => Ok(*size),
            Self::Remote {
                client,
                url,
                ua,
                size: cached_size,
            } => {
                if let Some(size) = *cached_size {
                    return Ok(size);
                }
                let size = probe_remote_size(client, url, ua).await?;
                *cached_size = Some(size);
                Ok(size)
            }
            Self::LitePan {
                client,
                http,
                account_id,
                file_id,
                file_name,
                ua,
                direct,
                size: cached_size,
            } => {
                if let Some(size) = *cached_size {
                    return Ok(size);
                }
                if let Some(url) = direct.as_deref() {
                    let size = probe_remote_size(http, url, ua).await?;
                    *cached_size = Some(size);
                    return Ok(size);
                }
                let resp = client
                    .open_stream(*account_id, file_id, file_name, "bytes=0-0", ua)
                    .await
                    .map_err(|e| format!("网盘解析媒体地址失败: {e}"))?;
                let status = resp.status();
                if status.is_redirection() {
                    let location = resp
                        .headers()
                        .get(reqwest::header::LOCATION)
                        .and_then(|v| v.to_str().ok())
                        .map(str::to_string)
                        .ok_or_else(|| "网盘重定向缺少 Location".to_string())?;
                    *direct = Some(location.clone());
                    let size = probe_remote_size(http, &location, ua).await?;
                    *cached_size = Some(size);
                    return Ok(size);
                }
                if let Some(total) = total_from_headers(&resp) {
                    *cached_size = Some(total);
                    return Ok(total);
                }
                Err("网盘返回中无法确定文件大小".to_string())
            }
        }
    }

    pub async fn read_at(&mut self, offset: u64, len: usize) -> Result<Vec<u8>, String> {
        let len = len.min(MAX_READ);
        if len == 0 {
            return Ok(Vec::new());
        }
        match self {
            Self::Local { file, size } => {
                if offset >= *size {
                    return Ok(Vec::new());
                }
                file.seek(SeekFrom::Start(offset))
                    .map_err(|e| format!("定位本地文件失败: {e}"))?;
                let mut buf = vec![0u8; len];
                let mut filled = 0usize;
                while filled < len {
                    match file.read(&mut buf[filled..]) {
                        Ok(0) => break,
                        Ok(n) => filled += n,
                        Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                        Err(e) => return Err(format!("读取本地文件失败: {e}")),
                    }
                }
                buf.truncate(filled);
                Ok(buf)
            }
            Self::Remote {
                client,
                url,
                ua,
                size,
            } => {
                let (bytes, total) = http_read_range(client, url, ua, offset, len).await?;
                if let Some(total) = total {
                    *size = Some(total);
                }
                Ok(bytes)
            }
            Self::LitePan {
                client,
                http,
                account_id,
                file_id,
                file_name,
                ua,
                direct,
                size,
            } => {
                if let Some(url) = direct.clone() {
                    let (bytes, total) = http_read_range(http, &url, ua, offset, len).await?;
                    if let Some(total) = total {
                        *size = Some(total);
                    }
                    return Ok(bytes);
                }
                let range = format!(
                    "bytes={}-{}",
                    offset,
                    offset.saturating_add(len as u64).saturating_sub(1)
                );
                let resp = client
                    .open_stream(*account_id, file_id, file_name, &range, ua)
                    .await
                    .map_err(|e| format!("网盘读取失败: {e}"))?;
                let status = resp.status();
                if status.is_redirection() {
                    let location = resp
                        .headers()
                        .get(reqwest::header::LOCATION)
                        .and_then(|v| v.to_str().ok())
                        .map(str::to_string)
                        .ok_or_else(|| "网盘重定向缺少 Location".to_string())?;
                    *direct = Some(location.clone());
                    let (bytes, total) = http_read_range(http, &location, ua, offset, len).await?;
                    if let Some(total) = total {
                        *size = Some(total);
                    }
                    return Ok(bytes);
                }
                if !status.is_success() {
                    return Err(format!("网盘返回 HTTP {}", status.as_u16()));
                }
                if let Some(total) = total_from_headers(&resp) {
                    *size = Some(total);
                }
                let is_partial = status == reqwest::StatusCode::PARTIAL_CONTENT;
                read_response_bytes(resp, if is_partial { 0 } else { offset }, len).await
            }
        }
    }
}

fn total_from_headers(resp: &reqwest::Response) -> Option<u64> {
    if let Some(cr) = resp
        .headers()
        .get(reqwest::header::CONTENT_RANGE)
        .and_then(|v| v.to_str().ok())
    {
        if let Some(total) = cr.rsplit('/').next().and_then(|s| s.trim().parse::<u64>().ok()) {
            return Some(total);
        }
    }
    if resp.status() == reqwest::StatusCode::OK {
        if let Some(len) = resp
            .headers()
            .get(reqwest::header::CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.trim().parse::<u64>().ok())
        {
            return Some(len);
        }
    }
    None
}

async fn probe_remote_size(
    client: &reqwest::Client,
    url: &str,
    ua: &str,
) -> Result<u64, String> {
    let mut req = client
        .get(url)
        .header(reqwest::header::RANGE, "bytes=0-0");
    if !ua.trim().is_empty() {
        req = req.header(reqwest::header::USER_AGENT, ua.trim());
    }
    let resp = req.send().await.map_err(|e| format!("连接媒体地址失败: {e}"))?;
    let status = resp.status();
    if status.is_server_error() {
        return Err(format!("媒体地址返回 HTTP {}", status.as_u16()));
    }
    if let Some(total) = total_from_headers(&resp) {
        return Ok(total);
    }
    Err(format!("无法获取媒体大小 (HTTP {})", status.as_u16()))
}

async fn read_response_bytes(
    resp: reqwest::Response,
    skip: u64,
    len: usize,
) -> Result<Vec<u8>, String> {
    let mut out = Vec::with_capacity(len);
    let mut skipped = 0u64;
    let mut stream = resp.bytes_stream();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|e| format!("读取媒体响应失败: {e}"))?;
        if skipped < skip {
            let need = (skip - skipped) as usize;
            if need >= chunk.len() {
                skipped += chunk.len() as u64;
                continue;
            }
            skipped = skip;
            let rest = &chunk[need..];
            let take = rest.len().min(len - out.len());
            out.extend_from_slice(&rest[..take]);
        } else {
            let take = chunk.len().min(len - out.len());
            out.extend_from_slice(&chunk[..take]);
        }
        if out.len() >= len {
            break;
        }
    }
    Ok(out)
}

async fn http_read_range(
    client: &reqwest::Client,
    url: &str,
    ua: &str,
    offset: u64,
    len: usize,
) -> Result<(Vec<u8>, Option<u64>), String> {
    let end = offset.saturating_add(len as u64).saturating_sub(1);
    let mut req = client
        .get(url)
        .header(reqwest::header::RANGE, format!("bytes={offset}-{end}"));
    if !ua.trim().is_empty() {
        req = req.header(reqwest::header::USER_AGENT, ua.trim());
    }
    let resp = req.send().await.map_err(|e| format!("请求媒体地址失败: {e}"))?;
    let status = resp.status();
    if status == reqwest::StatusCode::RANGE_NOT_SATISFIABLE {
        return Ok((Vec::new(), total_from_headers(&resp)));
    }
    if !status.is_success() {
        return Err(format!("媒体地址返回 HTTP {}", status.as_u16()));
    }
    let total = total_from_headers(&resp);
    let skip = if status == reqwest::StatusCode::PARTIAL_CONTENT {
        0
    } else {
        offset
    };
    let bytes = read_response_bytes(resp, skip, len).await?;
    Ok((bytes, total))
}

fn be_u16(b: &[u8]) -> u16 {
    u16::from_be_bytes([b[0], b[1]])
}
fn be_u32(b: &[u8]) -> u32 {
    u32::from_be_bytes([b[0], b[1], b[2], b[3]])
}
fn be_u64(b: &[u8]) -> u64 {
    u64::from_be_bytes([b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7]])
}

pub async fn probe_source(
    src: &mut ProbeSource,
    ext_hint: &str,
) -> Result<Option<MediaProbe>, String> {
    let head = src.read_at(0, 16).await?;
    if head.len() >= 12 && &head[4..8] == b"ftyp" {
        return probe_mp4(src).await;
    }
    if head.len() >= 4 && head[..4] == [0x1A, 0x45, 0xDF, 0xA3] {
        return probe_mkv(src).await;
    }
    let ext = ext_hint
        .rsplit('.')
        .next()
        .unwrap_or("")
        .to_ascii_lowercase();
    if matches!(ext.as_str(), "mp4" | "m4v" | "mov" | "3gp") {
        return probe_mp4(src).await;
    }
    if matches!(ext.as_str(), "mkv" | "webm") {
        return probe_mkv(src).await;
    }
    Ok(None)
}

pub async fn probe_local(path: &Path, name_hint: &str) -> Result<Option<MediaProbe>, String> {
    let mut src = ProbeSource::local(path)?;
    probe_source(&mut src, name_hint).await
}

/// 纯 Rust 解析不支持的格式（ts/avi/flv 等）在已安装 FFmpeg 时用 `ffmpeg -i` 兜底。
pub async fn probe_with_ffmpeg(bin: &str, input: &str) -> Result<Option<MediaProbe>, String> {
    let mut cmd = tokio::process::Command::new(bin);
    cmd.args(["-hide_banner", "-i", input])
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::piped());
    let output = match tokio::time::timeout(Duration::from_secs(12), cmd.output()).await {
        Ok(Ok(o)) => o,
        Ok(Err(e)) => return Err(format!("ffmpeg 探测失败: {e}")),
        Err(_) => return Err("ffmpeg 探测超时".into()),
    };
    let text = String::from_utf8_lossy(&output.stderr);
    let mut probe = MediaProbe::default();
    for line in text.lines() {
        let trimmed = line.trim();
        if probe.duration.is_none() {
            if let Some(pos) = trimmed.find("Duration:") {
                let rest = trimmed[pos + "Duration:".len()..].trim();
                let stamp = rest.split([',', ' ']).next().unwrap_or("").trim();
                if let Some(secs) = parse_ffmpeg_duration(stamp) {
                    probe.duration = Some(secs);
                }
            }
        }
        if probe.width.is_none() && trimmed.contains("Video:") {
            if let Some((w, h)) = parse_ffmpeg_dimensions(trimmed) {
                probe.width = Some(w);
                probe.height = Some(h);
            }
        }
    }
    if probe.width.is_some() || probe.duration.is_some() {
        Ok(Some(probe))
    } else {
        Ok(None)
    }
}

fn parse_ffmpeg_duration(stamp: &str) -> Option<f64> {
    let parts: Vec<&str> = stamp.split(':').collect();
    if parts.len() != 3 {
        return None;
    }
    let h: f64 = parts[0].parse().ok()?;
    let m: f64 = parts[1].parse().ok()?;
    let s: f64 = parts[2].parse().ok()?;
    let total = h * 3600.0 + m * 60.0 + s;
    if total.is_finite() && total > 0.0 {
        Some(total)
    } else {
        None
    }
}

fn parse_ffmpeg_dimensions(line: &str) -> Option<(u32, u32)> {
    let bytes = line.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        if !bytes[i].is_ascii_digit() {
            i += 1;
            continue;
        }
        let start = i;
        while i < bytes.len() && bytes[i].is_ascii_digit() {
            i += 1;
        }
        if i < bytes.len() && (bytes[i] == b'x' || bytes[i] == b'X') {
            let w: u32 = line[start..i].parse().ok()?;
            let hstart = i + 1;
            let mut j = hstart;
            while j < bytes.len() && bytes[j].is_ascii_digit() {
                j += 1;
            }
            if j > hstart {
                let h: u32 = line[hstart..j].parse().ok()?;
                if (160..=7680).contains(&w) && (120..=4320).contains(&h) {
                    return Some((w, h));
                }
            }
        }
        if i == start {
            i += 1;
        }
    }
    None
}

struct AtomHeader {
    typ: [u8; 4],
    header_len: u64,
    size: u64,
}

async fn read_atom_header(src: &mut ProbeSource, pos: u64, end: u64) -> Result<Option<AtomHeader>, String> {
    if pos + 8 > end {
        return Ok(None);
    }
    let hdr = src.read_at(pos, 16).await?;
    if hdr.len() < 8 {
        return Ok(None);
    }
    let size32 = be_u32(&hdr[0..4]) as u64;
    let mut typ = [0u8; 4];
    typ.copy_from_slice(&hdr[4..8]);
    let (size, header_len) = if size32 == 1 {
        if hdr.len() < 16 {
            return Ok(None);
        }
        (be_u64(&hdr[8..16]), 16u64)
    } else if size32 == 0 {
        (end.saturating_sub(pos), 8u64)
    } else {
        (size32, 8u64)
    };
    if size < header_len {
        return Ok(None);
    }
    let size = if size32 == 0 {
        end.saturating_sub(pos)
    } else {
        size.min(end.saturating_sub(pos))
    };
    Ok(Some(AtomHeader {
        typ,
        header_len,
        size,
    }))
}

async fn probe_mp4(src: &mut ProbeSource) -> Result<Option<MediaProbe>, String> {
    let total = src.size().await?;
    let mut pos = 0u64;
    let mut scanned = 0usize;
    while pos + 8 <= total && scanned < 128 {
        scanned += 1;
        let Some(atom) = read_atom_header(src, pos, total).await? else {
            break;
        };
        let payload = pos + atom.header_len;
        let atom_end = pos.saturating_add(atom.size).min(total);
        if &atom.typ == b"moov" {
            let info = parse_moov(src, payload, atom_end).await?;
            if info.width.is_some() || info.height.is_some() || info.duration.is_some() {
                return Ok(Some(info));
            }
        }
        if atom.size == 0 {
            break;
        }
        pos = pos.saturating_add(atom.size);
    }
    Ok(None)
}

#[derive(Default)]
struct Mp4Info {
    width: Option<u32>,
    height: Option<u32>,
    duration: Option<f64>,
}

struct Mp4Track {
    width: Option<u32>,
    height: Option<u32>,
    duration: Option<f64>,
}

async fn parse_moov(
    src: &mut ProbeSource,
    start: u64,
    end: u64,
) -> Result<MediaProbe, String> {
    let mut out = Mp4Info::default();
    let mut timescale = 0u32;
    let mut raw_duration = 0u64;
    let mut fragment_duration: Option<u64> = None;
    let mut track_fallback_duration: Option<f64> = None;
    let mut pos = start;
    let mut steps = 0usize;
    while pos + 8 <= end && steps < 4096 {
        steps += 1;
        let Some(atom) = read_atom_header(src, pos, end).await? else {
            break;
        };
        let payload = pos + atom.header_len;
        let atom_end = pos.saturating_add(atom.size).min(end);
        let plen = atom_end.saturating_sub(payload);
        match &atom.typ {
            b"mvhd" => {
                let data = src.read_at(payload, plen.min(40) as usize).await?;
                if data.len() >= 20 {
                    let version = data[0];
                    if version == 1 {
                        if data.len() >= 32 {
                            timescale = be_u32(&data[20..24]);
                            raw_duration = be_u64(&data[24..32]);
                        }
                    } else {
                        timescale = be_u32(&data[12..16]);
                        raw_duration = be_u32(&data[16..20]) as u64;
                        if raw_duration == u32::MAX as u64 {
                            raw_duration = 0;
                        }
                    }
                }
            }
            b"trak" => {
                let track = parse_trak(src, payload, atom_end).await?;
                if out.width.is_none() && track.width.unwrap_or(0) > 0 {
                    out.width = track.width;
                    out.height = track.height;
                }
                if track_fallback_duration.is_none() {
                    if let Some(d) = track.duration {
                        if d > 0.0 {
                            track_fallback_duration = Some(d);
                        }
                    }
                }
            }
            b"mvex" => {
                fragment_duration = parse_mvex_fragment_duration(src, payload, atom_end).await?;
            }
            _ => {}
        }
        if atom.size == 0 {
            break;
        }
        pos = pos.saturating_add(atom.size);
    }
    if timescale > 0 {
        let dur = if raw_duration > 0 {
            raw_duration
        } else {
            fragment_duration.unwrap_or(0)
        };
        if dur > 0 {
            out.duration = Some(dur as f64 / timescale as f64);
        }
    }
    if out.duration.is_none() {
        out.duration = track_fallback_duration;
    }
    Ok(MediaProbe {
        width: out.width,
        height: out.height,
        duration: out.duration,
    })
}

async fn parse_mvex_fragment_duration(
    src: &mut ProbeSource,
    start: u64,
    end: u64,
) -> Result<Option<u64>, String> {
    let mut pos = start;
    let mut steps = 0usize;
    while pos + 8 <= end && steps < 64 {
        steps += 1;
        let Some(atom) = read_atom_header(src, pos, end).await? else {
            break;
        };
        if &atom.typ == b"mehd" {
            let payload = pos + atom.header_len;
            let plen = pos.saturating_add(atom.size).min(end).saturating_sub(payload);
            let data = src.read_at(payload, plen.min(16) as usize).await?;
            if data.len() >= 8 {
                if data[0] == 1 {
                    if data.len() >= 12 {
                        return Ok(Some(be_u64(&data[4..12])));
                    }
                } else {
                    return Ok(Some(be_u32(&data[4..8]) as u64));
                }
            }
        }
        if atom.size == 0 {
            break;
        }
        pos = pos.saturating_add(atom.size);
    }
    Ok(None)
}

async fn parse_trak(
    src: &mut ProbeSource,
    start: u64,
    end: u64,
) -> Result<Mp4Track, String> {
    let mut width: Option<u32> = None;
    let mut height: Option<u32> = None;
    let mut duration: Option<f64> = None;
    let mut pos = start;
    let mut steps = 0usize;
    while pos + 8 <= end && steps < 256 {
        steps += 1;
        let Some(atom) = read_atom_header(src, pos, end).await? else {
            break;
        };
        let payload = pos + atom.header_len;
        let atom_end = pos.saturating_add(atom.size).min(end);
        let plen = atom_end.saturating_sub(payload);
        match &atom.typ {
            b"tkhd" => {
                let data = src.read_at(payload, plen.min(96) as usize).await?;
                if data.len() >= 4 {
                    let version = data[0];
                    let offset = if version == 1 { 88usize } else { 76usize };
                    if data.len() >= offset + 8 {
                        let w = be_u32(&data[offset..offset + 4]) / 65536;
                        let h = be_u32(&data[offset + 4..offset + 8]) / 65536;
                        if w > 0 && h > 0 {
                            width = Some(w);
                            height = Some(h);
                        }
                    }
                }
            }
            b"mdia" => {
                let media = parse_mdia(src, payload, atom_end).await?;
                if width.is_none() && media.0.is_some() {
                    width = media.0;
                    height = media.1;
                }
                if duration.is_none() {
                    duration = media.2;
                }
            }
            _ => {}
        }
        if atom.size == 0 {
            break;
        }
        pos = pos.saturating_add(atom.size);
    }
    Ok(Mp4Track {
        width,
        height,
        duration,
    })
}

async fn parse_mdia(
    src: &mut ProbeSource,
    start: u64,
    end: u64,
) -> Result<(Option<u32>, Option<u32>, Option<f64>), String> {
    let mut width = None;
    let mut height = None;
    let mut duration = None;
    let mut pos = start;
    let mut steps = 0usize;
    while pos + 8 <= end && steps < 256 {
        steps += 1;
        let Some(atom) = read_atom_header(src, pos, end).await? else {
            break;
        };
        let payload = pos + atom.header_len;
        let atom_end = pos.saturating_add(atom.size).min(end);
        let plen = atom_end.saturating_sub(payload);
        match &atom.typ {
            b"mdhd" => {
                let data = src.read_at(payload, plen.min(40) as usize).await?;
                if data.len() >= 20 {
                    let (timescale, dur) = if data[0] == 1 {
                        if data.len() >= 32 {
                            (be_u32(&data[20..24]), be_u64(&data[24..32]))
                        } else {
                            (0, 0)
                        }
                    } else {
                        (be_u32(&data[12..16]), be_u32(&data[16..20]) as u64)
                    };
                    if timescale > 0 && dur > 0 {
                        duration = Some(dur as f64 / timescale as f64);
                    }
                }
            }
            b"minf" => {
                let found = parse_minf(src, payload, atom_end).await?;
                if width.is_none() && found.0.is_some() {
                    width = found.0;
                    height = found.1;
                }
            }
            _ => {}
        }
        if atom.size == 0 {
            break;
        }
        pos = pos.saturating_add(atom.size);
    }
    Ok((width, height, duration))
}

async fn parse_minf(
    src: &mut ProbeSource,
    start: u64,
    end: u64,
) -> Result<(Option<u32>, Option<u32>), String> {
    let mut pos = start;
    let mut steps = 0usize;
    while pos + 8 <= end && steps < 128 {
        steps += 1;
        let Some(atom) = read_atom_header(src, pos, end).await? else {
            break;
        };
        if &atom.typ == b"stbl" {
            let payload = pos + atom.header_len;
            let atom_end = pos.saturating_add(atom.size).min(end);
            return parse_stbl(src, payload, atom_end).await;
        }
        if atom.size == 0 {
            break;
        }
        pos = pos.saturating_add(atom.size);
    }
    Ok((None, None))
}

async fn parse_stbl(
    src: &mut ProbeSource,
    start: u64,
    end: u64,
) -> Result<(Option<u32>, Option<u32>), String> {
    let mut pos = start;
    let mut steps = 0usize;
    while pos + 8 <= end && steps < 128 {
        steps += 1;
        let Some(atom) = read_atom_header(src, pos, end).await? else {
            break;
        };
        if &atom.typ == b"stsd" {
            let payload = pos + atom.header_len;
            let plen = pos.saturating_add(atom.size).min(end).saturating_sub(payload);
            let data = src.read_at(payload, plen.min(64) as usize).await?;
            if data.len() >= 44 {
                let entry = 8usize;
                let entry_type = &data[entry + 4..entry + 8];
                let skip_types: [&[u8]; 4] = [b"mp4a", b"ac-3", b"ec-3", b"Opus"];
                if !skip_types.iter().any(|t| *t == entry_type) {
                    let w = be_u16(&data[entry + 32..entry + 34]) as u32;
                    let h = be_u16(&data[entry + 34..entry + 36]) as u32;
                    if w > 0 && h > 0 {
                        return Ok((Some(w), Some(h)));
                    }
                }
            }
        }
        if atom.size == 0 {
            break;
        }
        pos = pos.saturating_add(atom.size);
    }
    Ok((None, None))
}

fn read_ebml_id(buf: &[u8], pos: usize) -> Option<(u32, usize)> {
    let first = *buf.get(pos)?;
    if first == 0 {
        return None;
    }
    let mut len = 1usize;
    let mut mask = 0x80u8;
    while len <= 4 && (first & mask) == 0 {
        mask >>= 1;
        len += 1;
    }
    if len > 4 || pos + len > buf.len() {
        return None;
    }
    let mut value = 0u32;
    for i in 0..len {
        value = (value << 8) | buf[pos + i] as u32;
    }
    Some((value, len))
}

fn read_ebml_size(buf: &[u8], pos: usize) -> Option<(u64, usize, bool)> {
    let first = *buf.get(pos)?;
    if first == 0 {
        return None;
    }
    let mut len = 1usize;
    let mut mask = 0x80u8;
    while len <= 8 && (first & mask) == 0 {
        mask >>= 1;
        len += 1;
    }
    if len > 8 || pos + len > buf.len() {
        return None;
    }
    let mut value = (first & (mask - 1)) as u64;
    for i in 1..len {
        value = (value << 8) | buf[pos + i] as u64;
    }
    let all_ones = value == ((1u64 << (7 * len)) - 1);
    Some((value, len, all_ones))
}

fn ebml_uint(data: &[u8]) -> u64 {
    let mut value = 0u64;
    for b in data.iter().take(8) {
        value = (value << 8) | *b as u64;
    }
    value
}

fn ebml_float(data: &[u8]) -> Option<f64> {
    match data.len() {
        4 => Some(f32::from_be_bytes([data[0], data[1], data[2], data[3]]) as f64),
        8 => Some(be_f64(data)),
        _ => None,
    }
}

fn be_f64(b: &[u8]) -> f64 {
    f64::from_be_bytes([b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7]])
}

async fn probe_mkv(src: &mut ProbeSource) -> Result<Option<MediaProbe>, String> {
    let total = src.size().await?;
    let mut pos = 0u64;
    let mut steps = 0usize;
    while pos + 4 <= total && steps < 32 {
        steps += 1;
        let hdr = src.read_at(pos, 32).await?;
        if hdr.len() < 2 {
            break;
        }
        let Some((id, id_len)) = read_ebml_id(&hdr, 0) else {
            break;
        };
        let Some((size, size_len, unknown)) = read_ebml_size(&hdr, id_len) else {
            break;
        };
        let header_len = (id_len + size_len) as u64;
        if id == 0x1853_8067 {
            let seg_start = pos + header_len;
            let seg_end = if unknown {
                total
            } else {
                seg_start.saturating_add(size).min(total)
            };
            return parse_mkv_segment(src, seg_start, seg_end).await;
        }
        if unknown {
            break;
        }
        pos = pos.saturating_add(header_len).saturating_add(size);
    }
    Ok(None)
}

async fn parse_mkv_segment(
    src: &mut ProbeSource,
    start: u64,
    end: u64,
) -> Result<Option<MediaProbe>, String> {
    let mut timecode_scale = 1_000_000u64;
    let mut duration_units: Option<f64> = None;
    let mut width: Option<u32> = None;
    let mut height: Option<u32> = None;
    let mut pos = start;
    let mut steps = 0usize;
    while pos + 2 <= end && steps < 512 {
        steps += 1;
        let hdr = src.read_at(pos, 32).await?;
        if hdr.len() < 2 {
            break;
        }
        let Some((id, id_len)) = read_ebml_id(&hdr, 0) else {
            break;
        };
        let Some((size, size_len, unknown)) = read_ebml_size(&hdr, id_len) else {
            break;
        };
        let header_len = (id_len + size_len) as u64;
        let payload = pos + header_len;
        let elem_end = if unknown {
            end
        } else {
            payload.saturating_add(size).min(end)
        };
        match id {
            0x1549_A966 => {
                let len = elem_end.saturating_sub(payload).min(4 * 1024 * 1024) as usize;
                let data = src.read_at(payload, len).await?;
                parse_mkv_info(&data, &mut timecode_scale, &mut duration_units);
            }
            0x1654_AE6B => {
                let len = elem_end.saturating_sub(payload).min(8 * 1024 * 1024) as usize;
                let data = src.read_at(payload, len).await?;
                let dims = parse_mkv_tracks(&data);
                if dims.0.is_some() {
                    width = dims.0;
                    height = dims.1;
                }
            }
            0x1F43_B675 => {
                if width.is_some() && duration_units.is_some() {
                    break;
                }
            }
            _ => {}
        }
        if width.is_some() && duration_units.is_some() {
            break;
        }
        if unknown {
            break;
        }
        pos = payload.saturating_add(size);
    }
    let duration = duration_units.and_then(|d| {
        if timecode_scale == 0 || !d.is_finite() || d <= 0.0 {
            None
        } else {
            Some(d * timecode_scale as f64 / 1_000_000_000.0)
        }
    });
    if width.is_some() || height.is_some() || duration.is_some() {
        Ok(Some(MediaProbe {
            width,
            height,
            duration,
        }))
    } else {
        Ok(None)
    }
}

fn parse_mkv_info(data: &[u8], timecode_scale: &mut u64, duration_units: &mut Option<f64>) {
    let mut pos = 0usize;
    while pos + 2 <= data.len() {
        let Some((id, id_len)) = read_ebml_id(data, pos) else {
            break;
        };
        let Some((size, size_len, unknown)) = read_ebml_size(data, pos + id_len) else {
            break;
        };
        let payload = pos + id_len + size_len;
        let end = payload.saturating_add(size as usize);
        if unknown || end > data.len() {
            break;
        }
        let body = &data[payload..end];
        match id {
            0x2AD7_B1 => {
                let v = ebml_uint(body);
                if v > 0 {
                    *timecode_scale = v;
                }
            }
            0x4489 => {
                *duration_units = ebml_float(body);
            }
            _ => {}
        }
        pos = end;
    }
}

fn parse_mkv_tracks(data: &[u8]) -> (Option<u32>, Option<u32>) {
    let mut pos = 0usize;
    let mut fallback: (Option<u32>, Option<u32>) = (None, None);
    while pos + 2 <= data.len() {
        let Some((id, id_len)) = read_ebml_id(data, pos) else {
            break;
        };
        let Some((size, size_len, unknown)) = read_ebml_size(data, pos + id_len) else {
            break;
        };
        let payload = pos + id_len + size_len;
        let end = payload.saturating_add(size as usize);
        if unknown || end > data.len() {
            break;
        }
        if id == 0xAE {
            let body = &data[payload..end];
            let (track_type, dims) = parse_mkv_track_entry(body);
            if track_type == Some(1) || (track_type.is_none() && dims.0.is_some()) {
                return dims;
            }
            if fallback.0.is_none() && dims.0.is_some() {
                fallback = dims;
            }
        }
        pos = end;
    }
    fallback
}

fn parse_mkv_track_entry(data: &[u8]) -> (Option<u64>, (Option<u32>, Option<u32>)) {
    let mut pos = 0usize;
    let mut track_type = None;
    let mut pixel: (Option<u32>, Option<u32>) = (None, None);
    let mut display: (Option<u32>, Option<u32>) = (None, None);
    while pos + 2 <= data.len() {
        let Some((id, id_len)) = read_ebml_id(data, pos) else {
            break;
        };
        let Some((size, size_len, unknown)) = read_ebml_size(data, pos + id_len) else {
            break;
        };
        let payload = pos + id_len + size_len;
        let end = payload.saturating_add(size as usize);
        if unknown || end > data.len() {
            break;
        }
        let body = &data[payload..end];
        match id {
            0x83 => track_type = Some(ebml_uint(body)),
            0xE0 => {
                let (p, d) = parse_mkv_video(body);
                if p.0.is_some() {
                    pixel = p;
                }
                if d.0.is_some() {
                    display = d;
                }
            }
            _ => {}
        }
        pos = end;
    }
    let dims = if pixel.0.is_some() {
        pixel
    } else {
        display
    };
    (track_type, dims)
}

fn parse_mkv_video(data: &[u8]) -> ((Option<u32>, Option<u32>), (Option<u32>, Option<u32>)) {
    let mut pos = 0usize;
    let mut pixel: (Option<u32>, Option<u32>) = (None, None);
    let mut display: (Option<u32>, Option<u32>) = (None, None);
    while pos + 2 <= data.len() {
        let Some((id, id_len)) = read_ebml_id(data, pos) else {
            break;
        };
        let Some((size, size_len, unknown)) = read_ebml_size(data, pos + id_len) else {
            break;
        };
        let payload = pos + id_len + size_len;
        let end = payload.saturating_add(size as usize);
        if unknown || end > data.len() {
            break;
        }
        let body = &data[payload..end];
        match id {
            0xB0 => pixel.0 = Some(ebml_uint(body) as u32),
            0xBA => pixel.1 = Some(ebml_uint(body) as u32),
            0x54B0 => display.0 = Some(ebml_uint(body) as u32),
            0x54BA => display.1 = Some(ebml_uint(body) as u32),
            _ => {}
        }
        pos = end;
    }
    (pixel, display)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mp4_box(typ: &[u8; 4], payload: &[u8]) -> Vec<u8> {
        let mut out = Vec::with_capacity(8 + payload.len());
        out.extend_from_slice(&((8 + payload.len()) as u32).to_be_bytes());
        out.extend_from_slice(typ);
        out.extend_from_slice(payload);
        out
    }

    fn ebml_elem(id: &[u8], payload: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(id);
        let len = payload.len();
        if len < 127 {
            out.push(0x80 | len as u8);
        } else {
            out.push(0x40 | ((len >> 8) as u8 & 0x3F));
            out.push((len & 0xFF) as u8);
        }
        out.extend_from_slice(payload);
        out
    }

    fn temp_file(name: &str, bytes: &[u8]) -> std::path::PathBuf {
        let p = std::env::temp_dir().join(format!(
            "arkpush_media_info_{}_{}.bin",
            name,
            std::process::id()
        ));
        std::fs::write(&p, bytes).unwrap();
        p
    }

    #[tokio::test]
    async fn probes_mp4_resolution_and_duration() {
        let mut mvhd = vec![0u8; 24];
        mvhd[12..16].copy_from_slice(&1000u32.to_be_bytes());
        mvhd[16..20].copy_from_slice(&125000u32.to_be_bytes());
        let mut tkhd = vec![0u8; 84];
        tkhd[76..80].copy_from_slice(&(1920u32 * 65536).to_be_bytes());
        tkhd[80..84].copy_from_slice(&(1080u32 * 65536).to_be_bytes());
        let mut moov_payload = mp4_box(b"mvhd", &mvhd);
        moov_payload.extend_from_slice(&mp4_box(b"trak", &mp4_box(b"tkhd", &tkhd)));
        let mut file = mp4_box(b"ftyp", b"isom\0\0\0\0isom");
        file.extend_from_slice(&mp4_box(b"moov", &moov_payload));
        file.extend_from_slice(&mp4_box(b"mdat", &[0u8; 16]));
        let path = temp_file("mp4", &file);
        let probe = probe_local(&path, "movie.mp4").await.unwrap().unwrap();
        assert_eq!(probe.width, Some(1920));
        assert_eq!(probe.height, Some(1080));
        assert!((probe.duration.unwrap() - 125.0).abs() < 0.01);
        assert_eq!(resolution_label(probe.width, probe.height).as_deref(), Some("1080P"));
        assert_eq!(duration_text(probe.duration).as_deref(), Some("2分钟"));
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn formats_resolution_and_duration_labels() {
        assert_eq!(resolution_label(Some(1280), Some(720)).as_deref(), Some("720P"));
        assert_eq!(resolution_label(Some(1920), Some(1080)).as_deref(), Some("1080P"));
        assert_eq!(resolution_label(Some(2560), Some(1440)).as_deref(), Some("2K"));
        assert_eq!(resolution_label(Some(3840), Some(2160)).as_deref(), Some("4K"));
        assert_eq!(resolution_label(Some(1080), Some(1920)).as_deref(), Some("1080P"));
        assert_eq!(resolution_label(Some(0), Some(1080)), None);
        assert_eq!(duration_text(Some(60.0)).as_deref(), Some("1分钟"));
        assert_eq!(duration_text(Some(3600.0)).as_deref(), Some("1小时"));
        assert_eq!(duration_text(Some(5400.0)).as_deref(), Some("1.5小时"));
        assert_eq!(duration_text(Some(45.0)).as_deref(), Some("45秒"));
        assert_eq!(duration_text(Some(0.0)), None);
        assert_eq!(duration_clock(Some(60.0)).as_deref(), Some("01:00"));
        assert_eq!(duration_clock(Some(6951.0)).as_deref(), Some("01:55:51"));
        assert_eq!(duration_clock(Some(29.0 * 60.0 + 51.0)).as_deref(), Some("29:51"));
        assert_eq!(duration_clock(Some(45.0)).as_deref(), Some("00:45"));
        assert_eq!(duration_clock(Some(0.0)), None);
    }

    #[tokio::test]
    async fn probes_mkv_resolution_and_duration() {
        let mut info = ebml_elem(&[0x2A, 0xD7, 0xB1], &[0x0F, 0x42, 0x40]);
        info.extend_from_slice(&ebml_elem(&[0x44, 0x89], &60000.0f64.to_be_bytes()));
        let mut video = ebml_elem(&[0xB0], &1280u16.to_be_bytes());
        video.extend_from_slice(&ebml_elem(&[0xBA], &720u16.to_be_bytes()));
        let mut entry = ebml_elem(&[0x83], &[1]);
        entry.extend_from_slice(&ebml_elem(&[0xE0], &video));
        let tracks = ebml_elem(&[0xAE], &entry);
        let mut segment = ebml_elem(&[0x15, 0x49, 0xA9, 0x66], &info);
        segment.extend_from_slice(&ebml_elem(&[0x16, 0x54, 0xAE, 0x6B], &tracks));
        let mut file = ebml_elem(&[0x1A, 0x45, 0xDF, 0xA3], &[]);
        file.extend_from_slice(&ebml_elem(&[0x18, 0x53, 0x80, 0x67], &segment));
        let path = temp_file("mkv", &file);
        let probe = probe_local(&path, "movie.mkv").await.unwrap().unwrap();
        assert_eq!(probe.width, Some(1280));
        assert_eq!(probe.height, Some(720));
        assert!((probe.duration.unwrap() - 60.0).abs() < 0.01);
        let _ = std::fs::remove_file(path);
    }
}
