use sha1::{Digest, Sha1};

#[derive(Debug, Clone)]
pub struct TorrentFile {
    pub index: usize,
    pub path: String,
    pub size: i64,
}

#[derive(Debug, Clone)]
pub struct ParsedTorrent {
    pub info_hash: String,
    pub name: String,
    pub total_size: i64,
    pub files: Vec<TorrentFile>,
    pub trackers: Vec<String>,
}

#[derive(Debug)]
enum BValue {
    Int(i64),
    Bytes(Vec<u8>),
    List(Vec<BValue>),
    Dict(Vec<(Vec<u8>, BValue)>),
}

impl BValue {
    fn get(&self, key: &str) -> Option<&BValue> {
        match self {
            BValue::Dict(items) => items
                .iter()
                .find(|(k, _)| k.as_slice() == key.as_bytes())
                .map(|(_, v)| v),
            _ => None,
        }
    }

    fn as_str(&self) -> Option<String> {
        match self {
            BValue::Bytes(bytes) => Some(String::from_utf8_lossy(bytes).to_string()),
            _ => None,
        }
    }

    fn as_i64(&self) -> Option<i64> {
        match self {
            BValue::Int(v) => Some(*v),
            _ => None,
        }
    }

    fn as_list(&self) -> Option<&[BValue]> {
        match self {
            BValue::List(items) => Some(items),
            _ => None,
        }
    }
}

fn parse_int_bytes(data: &[u8], pos: &mut usize) -> Result<Vec<u8>, String> {
    if *pos >= data.len() || data[*pos] != b':' {
        return Err("invalid bencode string".into());
    }
    *pos += 1;
    let start = *pos;
    while *pos < data.len() && data[*pos].is_ascii_digit() {
        *pos += 1;
    }
    if start == *pos || *pos >= data.len() || data[*pos] != b':' {
        return Err("invalid bencode string length".into());
    }
    let len: usize = std::str::from_utf8(&data[start..*pos])
        .ok()
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| "invalid bencode length".to_string())?;
    *pos += 1;
    if *pos + len > data.len() {
        return Err("bencode string out of range".into());
    }
    let out = data[*pos..*pos + len].to_vec();
    *pos += len;
    Ok(out)
}

fn parse_bytes_at(data: &[u8], pos: &mut usize) -> Result<Vec<u8>, String> {
    let start = *pos;
    while *pos < data.len() && data[*pos].is_ascii_digit() {
        *pos += 1;
    }
    if start == *pos || *pos >= data.len() || data[*pos] != b':' {
        return Err("invalid bencode string".into());
    }
    let len: usize = std::str::from_utf8(&data[start..*pos])
        .ok()
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| "invalid bencode string length".to_string())?;
    *pos += 1;
    if *pos + len > data.len() {
        return Err("bencode string out of range".into());
    }
    let out = data[*pos..*pos + len].to_vec();
    *pos += len;
    Ok(out)
}

fn parse_at(data: &[u8], pos: &mut usize, depth: usize) -> Result<BValue, String> {
    if depth > 64 {
        return Err("bencode nesting too deep".into());
    }
    if *pos >= data.len() {
        return Err("unexpected end of bencode".into());
    }
    match data[*pos] {
        b'i' => {
            *pos += 1;
            let start = *pos;
            while *pos < data.len() && data[*pos] != b'e' {
                *pos += 1;
            }
            if *pos >= data.len() {
                return Err("unterminated bencode integer".into());
            }
            let text = std::str::from_utf8(&data[start..*pos]).map_err(|_| "invalid integer")?;
            let value: i64 = text.parse().map_err(|_| "invalid bencode integer")?;
            *pos += 1;
            Ok(BValue::Int(value))
        }
        b'l' => {
            *pos += 1;
            let mut items = Vec::new();
            while *pos < data.len() && data[*pos] != b'e' {
                items.push(parse_at(data, pos, depth + 1)?);
            }
            if *pos >= data.len() {
                return Err("unterminated bencode list".into());
            }
            *pos += 1;
            Ok(BValue::List(items))
        }
        b'd' => {
            *pos += 1;
            let mut items = Vec::new();
            while *pos < data.len() && data[*pos] != b'e' {
                let key = parse_bytes_at(data, pos)?;
                let value = parse_at(data, pos, depth + 1)?;
                items.push((key, value));
            }
            if *pos >= data.len() {
                return Err("unterminated bencode dict".into());
            }
            *pos += 1;
            Ok(BValue::Dict(items))
        }
        b'0'..=b'9' => Ok(BValue::Bytes(parse_bytes_at(data, pos)?)),
        _ => Err("unsupported bencode token".into()),
    }
}

fn bytes_to_string(value: Option<&BValue>) -> String {
    value.and_then(BValue::as_str).unwrap_or_default()
}

pub fn parse(data: &[u8]) -> Result<ParsedTorrent, String> {
    if data.len() < 2 {
        return Err("种子文件为空".into());
    }
    let mut pos = 0usize;
    if data[pos] != b'd' {
        return Err("不是有效的 bencode 种子文件".into());
    }
    pos += 1;
    let mut info_span: Option<(usize, usize)> = None;
    let mut info_value: Option<BValue> = None;
    let mut announce = String::new();
    let mut announce_list: Vec<String> = Vec::new();
    while pos < data.len() && data[pos] != b'e' {
        let key = parse_bytes_at(data, &mut pos).map_err(|e| format!("解析种子失败:{e}"))?;
        let start = pos;
        let value = parse_at(data, &mut pos, 0).map_err(|e| format!("解析种子失败:{e}"))?;
        let end = pos;
        match key.as_slice() {
            b"info" => {
                info_span = Some((start, end));
                info_value = Some(value);
            }
            b"announce" => {
                announce = bytes_to_string(Some(&value));
            }
            b"announce-list" => {
                if let Some(rows) = value.as_list() {
                    for row in rows {
                        if let Some(list) = row.as_list() {
                            for item in list {
                                let text = bytes_to_string(Some(item));
                                if !text.is_empty() {
                                    announce_list.push(text);
                                }
                            }
                        } else {
                            let text = bytes_to_string(Some(row));
                            if !text.is_empty() {
                                announce_list.push(text);
                            }
                        }
                    }
                }
            }
            _ => {}
        }
    }
    let (start, end) = info_span.ok_or_else(|| "种子缺少 info 字段".to_string())?;
    let info = info_value.ok_or_else(|| "种子缺少 info 字段".to_string())?;
    let mut hasher = Sha1::new();
    hasher.update(&data[start..end]);
    let info_hash: String = hasher
        .finalize()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    let name = {
        let raw = bytes_to_string(info.get("name"));
        if raw.trim().is_empty() {
            "torrent".to_string()
        } else {
            raw.replace(['\r', '\n'], " ").trim().to_string()
        }
    };
    let mut files = Vec::new();
    let mut total_size: i64 = 0;
    if let Some(rows) = info.get("files").and_then(BValue::as_list) {
        for (idx, row) in rows.iter().enumerate() {
            let size = row.get("length").and_then(BValue::as_i64).unwrap_or(0);
            let path = row
                .get("path")
                .and_then(BValue::as_list)
                .map(|parts| {
                    parts
                        .iter()
                        .map(|p| bytes_to_string(Some(p)))
                        .filter(|s| !s.is_empty())
                        .collect::<Vec<_>>()
                        .join("/")
                })
                .unwrap_or_default();
            let path = if path.is_empty() {
                format!("{}-{}", name, idx + 1)
            } else {
                path
            };
            total_size += size;
            files.push(TorrentFile {
                index: idx,
                path,
                size,
            });
        }
    } else {
        let size = info.get("length").and_then(BValue::as_i64).unwrap_or(0);
        total_size = size;
        files.push(TorrentFile {
            index: 0,
            path: name.clone(),
            size,
        });
    }
    if files.is_empty() {
        return Err("种子里没有可下载的文件".into());
    }
    let mut trackers: Vec<String> = Vec::new();
    if !announce.trim().is_empty() {
        trackers.push(announce.trim().to_string());
    }
    for tr in announce_list {
        if !trackers.iter().any(|x| x == &tr) {
            trackers.push(tr);
        }
    }
    Ok(ParsedTorrent {
        info_hash,
        name,
        total_size,
        files,
        trackers,
    })
}

impl ParsedTorrent {
    pub fn magnet(&self) -> String {
        let mut out = format!(
            "magnet:?xt=urn:btih:{}&dn={}",
            self.info_hash,
            urlencoding::encode(&self.name)
        );
        if self.total_size > 0 {
            out.push_str(&format!("&xl={}", self.total_size));
        }
        for tr in &self.trackers {
            out.push_str("&tr=");
            out.push_str(&urlencoding::encode(tr));
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_single_file_torrent() {
        let mut raw = Vec::new();
        raw.extend_from_slice(b"d8:announce19:http://tracker.test4:infod6:lengthi6e4:name8:test.mp412:piece lengthi16384e6:pieces20:");
        raw.extend_from_slice(&[7u8; 20]);
        raw.extend_from_slice(b"ee");
        let parsed = parse(&raw).expect("parse");
        assert_eq!(parsed.name, "test.mp4");
        assert_eq!(parsed.total_size, 6);
        assert_eq!(parsed.files.len(), 1);
        assert_eq!(parsed.files[0].path, "test.mp4");
        assert_eq!(parsed.info_hash.len(), 40);
        assert!(parsed.magnet().starts_with("magnet:?xt=urn:btih:"));
    }
}
