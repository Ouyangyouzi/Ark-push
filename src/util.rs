use serde_json::Value;
use sha1::{Digest, Sha1};
use std::fs;
use std::io::Write;
use std::path::{Component, Path, PathBuf};
use unicode_normalization::UnicodeNormalization;

pub fn sha1_hex(s: &str) -> String {
    let mut h = Sha1::new();
    h.update(s.as_bytes());
    format!("{:x}", h.finalize())
}

pub fn short_hash(s: &str, n: usize) -> String {
    sha1_hex(s).chars().take(n).collect()
}

pub fn atomic_write(path: &Path, data: &[u8], mode: Option<u32>) -> std::io::Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let pid = std::process::id();
    let tmp = path.with_extension(format!("tmp{pid}"));
    {
        let mut f = fs::File::create(&tmp)?;
        f.write_all(data)?;
        f.flush()?;
        let _ = f.sync_all();
    }
    #[cfg(unix)]
    if let Some(mode) = mode {
        use std::os::unix::fs::PermissionsExt;
        let _ = fs::set_permissions(&tmp, fs::Permissions::from_mode(mode));
    }
    fs::rename(&tmp, path)?;
    Ok(())
}

pub fn write_json(path: &Path, value: &Value) -> std::io::Result<()> {
    let s = serde_json::to_vec(value).map_err(std::io::Error::other)?;
    atomic_write(path, &s, None)
}

pub fn read_json(path: &Path) -> Option<Value> {
    let raw = fs::read(path).ok()?;
    serde_json::from_slice(&raw).ok()
}

pub fn read_json_or_default(path: &Path, default: Value) -> Value {
    read_json(path).unwrap_or(default)
}

pub fn json_str(v: &Value, key: &str) -> String {
    v.get(key).and_then(Value::as_str).unwrap_or("").trim().to_string()
}

pub fn json_i64(v: &Value, key: &str, default: i64) -> i64 {
    v.get(key)
        .and_then(|x| x.as_i64().or_else(|| x.as_str().and_then(|s| s.parse::<i64>().ok())))
        .unwrap_or(default)
}

pub fn json_bool(v: &Value, key: &str, default: bool) -> bool {
    match v.get(key) {
        Some(Value::Bool(b)) => *b,
        Some(Value::Number(n)) => n.as_i64().unwrap_or(0) != 0,
        Some(Value::String(s)) => matches!(s.trim().to_lowercase().as_str(), "1" | "true" | "on" | "yes"),
        _ => default,
    }
}

pub fn html_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&#39;"),
            _ => out.push(c),
        }
    }
    out
}

pub fn nfkc(s: &str) -> String {
    s.nfkc().collect()
}

pub fn norm_actor_name(v: &str) -> String {
    let s = nfkc(v.trim());
    let filtered: String = s
        .chars()
        .filter(|c| {
            !c.is_whitespace()
                && !matches!(
                    c,
                    '-' | '_' | '\u{00b7}' | '\u{2026}' | '\u{3001}' | ',' | '\u{ff0c}' | ':'
                        | '\u{ff1a}' | ';' | '\u{ff1b}' | '\'' | '"' | '\u{201c}' | '\u{201d}'
                        | '\u{2018}' | '\u{2019}' | '(' | ')' | '\u{ff08}' | '\u{ff09}' | '['
                        | ']' | '\u{3010}' | '\u{3011}' | '\u{300c}' | '\u{300d}' | '\u{300e}'
                        | '\u{300f}' | '<' | '>' | '\u{300a}' | '\u{300b}' | '/' | '\\' | '|'
                )
        })
        .collect();
    if filtered.is_empty() || code_like(&filtered) {
        String::new()
    } else {
        filtered
    }
}

fn code_like(s: &str) -> bool {
    let b = s.as_bytes();
    if b.len() < 5 {
        return false;
    }
    let mut i = 0;
    while i < b.len() && b[i].is_ascii_uppercase() {
        i += 1;
    }
    if !(2..=6).contains(&i) || i >= b.len() || b[i] != b'-' {
        return false;
    }
    let d = &b[i + 1..];
    (2..=7).contains(&d.len()) && d.iter().all(u8::is_ascii_digit)
}

/// 演员名匹配用的繁简/异体字折叠：把常见繁体与日文异体写法折成简体，
/// 让「川上优」与「川上優」、「波多野结衣」与「波多野結衣」这类同一演员
/// 的不同写法能直接相等。只用于演员名匹配，不改写展示或存储内容。
pub fn fold_actor_variants(s: &str) -> String {
    s.chars()
        .map(|c| match c {
            '優' => '优', '橋' => '桥', '緒' => '绪', '澤' | '沢' => '泽',
            '邊' | '辺' => '边', '國' => '国', '學' => '学', '會' => '会',
            '實' => '实', '島' | '嶋' | '嶌' => '岛', '廣' | '広' => '广',
            '應' | '応' => '应', '慶' => '庆', '繪' => '绘', '羅' => '罗',
            '蘭' => '兰', '麗' => '丽', '鳳' => '凤', '華' => '华',
            '葉' => '叶', '蓮' => '莲', '瀨' | '瀬' => '濑', '楓' => '枫',
            '櫻' => '樱', '園' => '园', '圓' => '圆', '愛' => '爱',
            '戀' => '恋', '結' => '结', '純' => '纯', '綾' => '绫',
            '織' => '织', '宮' => '宫', '岡' => '冈', '長' => '长',
            '門' => '门', '間' => '间', '後' => '后', '內' => '内',
            '東' => '东', '瀧' | '滝' => '泷', '龍' | '竜' => '龙',
            '塚' => '冢', '濱' | '浜' => '滨', '橫' => '横', '齋' | '斎' => '斋',
            '齊' => '齐', '塩' | '鹽' => '盐', '嶺' => '岭', '榮' | '栄' => '荣',
            '恵' => '惠', '轉' => '转', '傳' => '传', '藝' => '艺',
            '覺' => '觉', '覽' => '览', '親' => '亲', '觀' => '观',
            '歡' => '欢', '權' => '权', '樹' => '树', '樺' => '桦',
            '場' => '场', '陽' => '阳', '陰' => '阴', '鳥' => '鸟',
            '鳴' => '鸣', '鶴' => '鹤', '鷺' => '鹭', '鷹' => '鹰',
            '魚' => '鱼', '鮎' => '鲇', '鯉' => '鲤', '鯨' => '鲸',
            '貝' => '贝', '賀' => '贺', '賜' => '赐', '讚' => '赞',
            '豊' | '豐' => '丰', '貫' => '贯', '貴' => '贵', '買' => '买',
            '賣' => '卖', '質' => '质', '賢' => '贤', '賞' => '赏',
            '賴' | '頼' => '赖', '贈' => '赠', '趙' => '赵', '車' => '车',
            '軍' => '军', '輪' => '轮', '輔' => '辅', '輝' => '辉',
            '輩' => '辈', '農' => '农', '遠' => '远', '進' => '进',
            '運' => '运', '過' => '过', '達' => '达', '郷' | '鄉' => '乡',
            '醫' => '医', '釋' => '释', '針' => '针', '鈴' => '铃',
            '銀' => '银', '銅' => '铜', '錦' => '锦', '鍵' => '键',
            '鐘' | '鍾' => '钟', '鐵' | '鉄' => '铁', '閉' => '闭', '開' => '开',
            '関' | '關' => '关', '陸' => '陆', '隊' => '队', '階' => '阶',
            '際' => '际', '隨' => '随', '險' => '险', '隱' | '隠' => '隐',
            '雙' => '双', '雑' | '雜' => '杂', '離' => '离', '難' => '难',
            '雲' => '云', '霊' | '靈' => '灵', '靜' => '静', '響' => '响',
            '頂' => '顶', '項' => '项', '順' => '顺', '須' => '须',
            '預' => '预', '領' => '领', '頭' => '头', '題' => '题',
            '顏' | '顔' => '颜', '願' => '愿', '類' => '类', '風' => '风',
            '飛' => '飞', '飯' => '饭', '飲' => '饮', '飾' => '饰',
            '館' => '馆', '馬' => '马', '駐' => '驻', '驗' => '验',
            '駒' => '驹', '駅' => '驿', '髪' => '发', '黃' => '黄',
            '黒' => '黑', '龜' | '亀' => '龟', '遙' => '遥', '夢' => '梦',
            '紗' => '纱', '絢' => '绚', '綺' => '绮', '絹' => '绢',
            '緋' => '绯', '紅' => '红', '綜' => '综', '緑' | '綠' => '绿',
            '縁' | '緣' => '缘', '繭' => '茧', '繼' => '继', '續' => '续',
            '纓' => '缨', '網' => '网', '義' => '义', '聖' => '圣',
            '聡' => '聪', '聴' => '听', '職' => '职', '腦' | '脳' => '脑',
            '臉' => '脸', '齡' | '齢' => '龄', '詩' => '诗', '語' => '语',
            '読' => '读', '書' => '书', '畫' => '画', '聲' => '声',
            '淚' => '泪', '淺' => '浅',
            '熱' => '热', '點' => '点', '無' => '无', '為' => '为',
            '爾' => '尔', '狀' => '状', '現' => '现', '發' => '发',
            '盡' => '尽', '眾' => '众', '萬' => '万', '歲' => '岁',
            '歷' => '历', '歸' => '归', '殘' => '残', '氣' => '气',
            '決' => '决', '沒' => '没', '溝' => '沟', '滿' => '满',
            '漢' => '汉', '潔' => '洁', '濃' => '浓', '濁' => '浊',
            other => other,
        })
        .collect()
}

pub fn actor_from_path(path: &str) -> String {
    let skip = regex::Regex::new(r"(?i)^(?:\u{4e91}\u{4e0b}\u{8f7d}|\u{8bb0}\u{5f55}\u{6587}\u{4ef6}|Zpool|movies|mov(?:-\d+)?|\d+|[A-Z]{2,}-\d+)$").unwrap();
    let normalized = path.replace('\\', "/");
    let parts: Vec<String> = normalized
        .split('/')
        .filter(|p| !p.trim().is_empty())
        .map(|p| p.trim().to_string())
        .collect();
    for s in parts.iter().rev() {
        if s.is_empty() {
            continue;
        }
        // 演员名只能来自目录。平铺整理后文件直接在演员目录下，
        // 不能把 `PFES-119.mp4` 这种文件名当成演员名返回。
        if is_file_name(s) {
            continue;
        }
        if skip.is_match(s) {
            continue;
        }
        return s.clone();
    }
    String::new()
}

fn is_file_name(name: &str) -> bool {
    matches!(
        ext_lower(name).as_str(),
        "mp4" | "mkv" | "avi" | "wmv" | "mov" | "m4v" | "ts" | "flv" | "rmvb" | "webm"
            | "m2ts" | "iso" | "strm" | "nfo" | "jpg" | "jpeg" | "png" | "webp" | "gif" | "bmp"
            | "srt" | "ass" | "ssa" | "sub" | "vtt" | "txt" | "url" | "torrent" | "zip" | "rar"
            | "7z" | "mp3" | "flac" | "aac" | "m4a"
    )
}

pub fn stem(name: &str) -> &str {
    match name.rfind('.') {
        Some(i) if i > 0 => &name[..i],
        _ => name,
    }
}

pub fn ext_lower(name: &str) -> String {
    match name.rfind('.') {
        Some(i) if i + 1 < name.len() => name[i + 1..].to_lowercase(),
        _ => String::new(),
    }
}

pub fn posix_basename(url: &str) -> String {
    let no_q = url.split(['?', '#']).next().unwrap_or(url);
    no_q.rsplit('/').next().unwrap_or(no_q).to_string()
}

pub fn safe_join(root: &Path, rel: &str) -> Option<PathBuf> {
    let rel = rel.replace('\\', "/");
    let mut out = root.to_path_buf();
    for comp in Path::new(&rel).components() {
        match comp {
            Component::Normal(p) => out.push(p),
            Component::CurDir => {}
            _ => return None,
        }
    }
    if out.starts_with(root) { Some(out) } else { None }
}

pub fn env_truthy(key: &str) -> bool {
    std::env::var(key)
        .map(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "on" | "yes" | "y"))
        .unwrap_or(false)
}

pub fn fstype_is_network(fstype: &str) -> bool {
    let f = fstype.trim().to_ascii_lowercase();
    f.starts_with("cifs")
        || f.starts_with("smb")
        || f.starts_with("nfs")
        || (f.starts_with("fuse") && f != "fuseblk")
        || matches!(
            f.as_str(),
            "davfs" | "davfs2" | "sshfs" | "9p" | "ceph" | "glusterfs" | "afs" | "beegfs"
        )
}

fn unescape_mount_path(raw: &str) -> String {
    raw.replace("\\040", " ")
        .replace("\\011", "\t")
        .replace("\\012", "\n")
        .replace("\\134", "\\")
}

fn parse_proc_mounts(raw: &str) -> Vec<(PathBuf, String)> {
    raw.lines()
        .filter_map(|line| {
            let mut parts = line.split_whitespace();
            let _dev = parts.next()?;
            let mount_point = parts.next()?;
            let fstype = parts.next()?.to_ascii_lowercase();
            Some((PathBuf::from(unescape_mount_path(mount_point)), fstype))
        })
        .collect()
}

fn find_network_mount_for_path(
    abs: &Path,
    mounts: &[(PathBuf, String)],
) -> Option<(PathBuf, String)> {
    let mut own: Option<(usize, PathBuf, String)> = None;
    let mut descendant: Option<(PathBuf, String)> = None;
    for (mount_point, fstype) in mounts {
        if !fstype_is_network(fstype) {
            continue;
        }
        let mp = fs::canonicalize(mount_point).unwrap_or_else(|_| mount_point.clone());
        if abs == mp || abs.starts_with(&mp) {
            let len = mp.as_os_str().len();
            if own.as_ref().map_or(true, |(best, _, _)| len > *best) {
                own = Some((len, mp, fstype.clone()));
            }
        } else if mp.starts_with(abs) && descendant.is_none() {
            descendant = Some((mp, fstype.clone()));
        }
    }
    own.map(|(_, p, f)| (p, f)).or(descendant)
}

/// 判断路径自身或路径下的子挂载是否位于 SMB / NFS / FUSE 等网络文件系统。
pub fn network_mount_for_path(path: &Path) -> Option<(PathBuf, String)> {
    let abs = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .unwrap_or_else(|_| PathBuf::from("/"))
            .join(path)
    };
    let abs = fs::canonicalize(&abs).unwrap_or(abs);
    let raw = fs::read_to_string("/proc/self/mounts")
        .or_else(|_| fs::read_to_string("/proc/mounts"))
        .ok()?;
    let mounts = parse_proc_mounts(&raw);
    find_network_mount_for_path(&abs, &mounts)
}

pub fn network_fs_scan_allowed() -> bool {
    env_truthy("ALLOW_NETWORK_FS_SCAN")
}

/// 读取 /proc/self/mounts 的挂载表（挂载点尽量规范化为绝对路径）。
pub fn read_self_mounts() -> Vec<(PathBuf, String)> {
    let raw = fs::read_to_string("/proc/self/mounts")
        .or_else(|_| fs::read_to_string("/proc/mounts"))
        .unwrap_or_default();
    parse_proc_mounts(&raw)
        .into_iter()
        .map(|(mp, fstype)| (fs::canonicalize(&mp).unwrap_or(mp), fstype))
        .collect()
}

/// 伪文件系统（proc/sysfs/cgroup 等）：不参与本地文件夹递归扫描。
pub fn fstype_is_pseudo(fstype: &str) -> bool {
    let f = fstype.trim().to_ascii_lowercase();
    f.starts_with("cgroup")
        || matches!(
            f.as_str(),
            "proc"
                | "sysfs"
                | "devtmpfs"
                | "devpts"
                | "mqueue"
                | "securityfs"
                | "debugfs"
                | "tracefs"
                | "pstore"
                | "bpf"
                | "configfs"
                | "fusectl"
                | "hugetlbfs"
                | "rpc_pipefs"
                | "nsfs"
                | "autofs"
                | "efivarfs"
        )
}

/// 返回覆盖 `abs` 的最长前缀挂载点（包含挂载点自身）。
pub fn enclosing_mount<'a>(
    abs: &Path,
    mounts: &'a [(PathBuf, String)],
) -> Option<&'a (PathBuf, String)> {
    mounts
        .iter()
        .filter(|(mp, _)| abs == mp || abs.starts_with(mp))
        .max_by_key(|(mp, _)| mp.as_os_str().len())
}

pub fn content_type_for(path: &str) -> &'static str {
    match path.rsplit('.').next().unwrap_or("").to_lowercase().as_str() {
        "html" => "text/html; charset=utf-8",
        "js" => "application/javascript; charset=utf-8",
        "css" => "text/css; charset=utf-8",
        "json" => "application/json; charset=utf-8",
        "jpg" | "jpeg" => "image/jpeg",
        "png" => "image/png",
        "svg" => "image/svg+xml",
        "ico" => "image/x-icon",
        _ => "application/octet-stream",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recognizes_network_filesystem_types() {
        for f in ["cifs", "smb3", "nfs", "nfs4", "fuse.sshfs", "davfs", "9p"] {
            assert!(fstype_is_network(f), "{f} should be network fs");
        }
        for f in ["ext4", "xfs", "btrfs", "overlay", "tmpfs", "zfs"] {
            assert!(!fstype_is_network(f), "{f} should be local fs");
        }
    }

    #[test]
    fn detects_network_mount_covering_path_or_child_mount() {
        let mounts = vec![
            (PathBuf::from("/"), "overlay".to_string()),
            (PathBuf::from("/app/strm"), "cifs".to_string()),
            (PathBuf::from("/mnt/nas/media"), "nfs4".to_string()),
        ];
        let own = find_network_mount_for_path(Path::new("/app/strm/actor"), &mounts).unwrap();
        assert_eq!(own.0, PathBuf::from("/app/strm"));
        assert_eq!(own.1, "cifs");
        let child = find_network_mount_for_path(Path::new("/mnt/nas"), &mounts).unwrap();
        assert_eq!(child.0, PathBuf::from("/mnt/nas/media"));
        assert_eq!(child.1, "nfs4");
        assert!(find_network_mount_for_path(Path::new("/srv/local/strm"), &mounts).is_none());
    }

    #[test]
    fn parses_escaped_mount_points() {
        let mounts = parse_proc_mounts("//nas/share /mnt/my\\040nas cifs rw 0 0\n/dev/sda1 / ext4 rw 0 0\n");
        assert_eq!(mounts.len(), 2);
        assert_eq!(mounts[0].0, PathBuf::from("/mnt/my nas"));
        assert_eq!(mounts[0].1, "cifs");
    }

    #[test]
    fn recognizes_pseudo_filesystems() {
        for f in ["proc", "sysfs", "devtmpfs", "devpts", "cgroup", "cgroup2", "mqueue"] {
            assert!(fstype_is_pseudo(f), "{f} should be pseudo fs");
        }
        for f in ["ext4", "overlay", "cifs", "nfs4", "tmpfs"] {
            assert!(!fstype_is_pseudo(f), "{f} should not be pseudo fs");
        }
    }

    #[test]
    fn enclosing_mount_picks_longest_prefix() {
        let mounts = vec![
            (PathBuf::from("/"), "overlay".to_string()),
            (PathBuf::from("/mnt"), "ext4".to_string()),
            (PathBuf::from("/mnt/mswu"), "cifs".to_string()),
            (PathBuf::from("/proc"), "proc".to_string()),
        ];
        let hit = enclosing_mount(Path::new("/mnt/mswu/订阅下载/恋母小王"), &mounts).unwrap();
        assert_eq!(hit.0, PathBuf::from("/mnt/mswu"));
        let local = enclosing_mount(Path::new("/mnt/other"), &mounts).unwrap();
        assert_eq!(local.0, PathBuf::from("/mnt"));
        let root = enclosing_mount(Path::new("/app/strm"), &mounts).unwrap();
        assert_eq!(root.0, PathBuf::from("/"));
        assert!(enclosing_mount(Path::new("/mntx"), &mounts).map(|(mp, _)| mp.as_path()) == Some(Path::new("/")));
        let proc = enclosing_mount(Path::new("/proc/self"), &mounts).unwrap();
        assert!(fstype_is_pseudo(&proc.1));
    }
}
