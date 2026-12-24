use crate::state::StateStore;
use crate::util::atomic_write;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::path::{Path, PathBuf};
use std::time::Duration;

fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct NasMount {
    #[serde(default)]
    pub id: String,
    #[serde(default)]
    pub name: String,
    /// "smb" 或 "nfs"
    #[serde(default)]
    pub protocol: String,
    #[serde(default)]
    pub server: String,
    /// SMB 共享名
    #[serde(default)]
    pub share: String,
    /// SMB 子目录（可选）
    #[serde(default)]
    pub subpath: String,
    /// NFS 导出路径
    #[serde(default)]
    pub export_path: String,
    #[serde(default)]
    pub username: String,
    #[serde(default)]
    pub password: String,
    #[serde(default)]
    pub domain: String,
    #[serde(default)]
    pub version: String,
    #[serde(default)]
    pub read_only: bool,
    #[serde(default)]
    pub mount_path: String,
    #[serde(default = "default_true")]
    pub auto_mount: bool,
    #[serde(default)]
    pub created_at: i64,
    #[serde(default)]
    pub updated_at: i64,
    #[serde(default)]
    pub last_error: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct NasShare {
    pub name: String,
    pub comment: String,
}

impl NasMount {
    pub fn public_json(&self) -> Value {
        let mounted = is_mounted(&self.mount_path);
        json!({
            "id": self.id,
            "name": self.name,
            "protocol": self.protocol,
            "server": self.server,
            "share": self.share,
            "subpath": self.subpath,
            "export_path": self.export_path,
            "username": self.username,
            "has_password": !self.password.is_empty(),
            "domain": self.domain,
            "version": self.version,
            "read_only": self.read_only,
            "mount_path": self.mount_path,
            "auto_mount": self.auto_mount,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
            "mounted": mounted,
            "last_error": self.last_error,
            "source": self.source_display(),
        })
    }

    pub fn source_display(&self) -> String {
        if self.protocol == "nfs" {
            format!("{}:{}", self.server.trim(), self.export_path.trim())
        } else {
            let mut s = format!(
                "//{}/{}",
                self.server.trim().trim_end_matches('/'),
                self.share.trim().trim_matches('/')
            );
            let sub = self.subpath.trim().trim_matches('/');
            if !sub.is_empty() {
                s.push('/');
                s.push_str(sub);
            }
            s
        }
    }

    pub fn validate(&self) -> Result<(), String> {
        if self.protocol != "smb" && self.protocol != "nfs" {
            return Err("NAS 挂载协议仅支持 SMB 或 NFS".into());
        }
        if self.name.trim().is_empty() {
            return Err("请填写 NAS 挂载名称".into());
        }
        if self.server.trim().is_empty() {
            return Err("请填写 NAS 服务器地址".into());
        }
        if self.server.contains('/')
            || self.server.contains(' ')
            || self.server.contains(',')
            || self.server.contains('\n')
            || self.server.contains('\r')
        {
            return Err("NAS 服务器地址不能包含空格、斜杠或逗号".into());
        }
        if self.protocol == "smb" && self.share.trim().is_empty() {
            return Err("请填写或选择 SMB 共享文件夹".into());
        }
        if self.protocol == "nfs" && self.export_path.trim().is_empty() {
            return Err("请填写或选择 NFS 导出目录（例如 /volume1/media）".into());
        }
        if normalize_version(&self.protocol, &self.version).is_err() {
            return Err(format!("不支持的 NAS 协议版本：{}", self.version));
        }
        if self.mount_path.is_empty()
            || !self.mount_path.starts_with("/mnt/")
            || self.mount_path.contains("..")
        {
            return Err("NAS 挂载路径必须是 /mnt/ 下的安全路径".into());
        }
        Ok(())
    }
}

fn now_secs() -> i64 {
    chrono::Utc::now().timestamp()
}

pub fn load_mounts(state: &StateStore) -> Vec<NasMount> {
    let raw = state.get_setting("nas_mounts", Value::Null);
    serde_json::from_value::<Vec<NasMount>>(raw).unwrap_or_default()
}

pub fn save_mounts(state: &StateStore, mounts: &[NasMount]) {
    if let Ok(value) = serde_json::to_value(mounts) {
        state.set_setting("nas_mounts", value);
    }
}

pub fn mount_root() -> String {
    std::env::var("NAS_MOUNT_ROOT")
        .ok()
        .map(|s| s.trim().trim_end_matches('/').to_string())
        .filter(|s| s.starts_with("/mnt/") || s == "/mnt")
        .unwrap_or_else(|| "/mnt/nas".to_string())
}

pub fn default_mount_path(name: &str, id: &str) -> String {
    let mut slug = String::new();
    for ch in name.trim().chars() {
        if ch.is_ascii_alphanumeric() || ch == '-' || ch == '_' {
            slug.push(ch);
        } else if ch.is_whitespace() || ch == '/' || ch == '\\' {
            slug.push('_');
        } else if !ch.is_ascii() {
            slug.push(ch);
        }
    }
    let slug = slug.trim_matches('_').chars().take(40).collect::<String>();
    let short_id: String = id.chars().take(6).collect();
    if slug.is_empty() {
        format!("{}/nas-{short_id}", mount_root())
    } else {
        format!("{}/{slug}-{short_id}", mount_root())
    }
}

pub fn is_mounted(path: &str) -> bool {
    let path = path.trim();
    if path.is_empty() {
        return false;
    }
    let Ok(raw) = std::fs::read_to_string("/proc/mounts") else {
        return false;
    };
    let target = Path::new(path);
    let canonical = std::fs::canonicalize(target).unwrap_or_else(|_| target.to_path_buf());
    raw.lines().any(|line| {
        let mut parts = line.split_whitespace();
        let _dev = parts.next();
        let Some(mount_point) = parts.next() else {
            return false;
        };
        let mount_point = mount_point
            .replace("\\040", " ")
            .replace("\\011", "\t")
            .replace("\\134", "\\");
        mount_point == path || Path::new(&mount_point) == canonical
    })
}

fn find_bin(names: &[&str]) -> Option<PathBuf> {
    let dirs = ["/usr/bin", "/bin", "/usr/sbin", "/sbin"];
    for name in names {
        for dir in dirs {
            let p = Path::new(dir).join(name);
            if p.is_file() {
                return Some(p);
            }
        }
    }
    None
}

pub fn mount_binary() -> Option<PathBuf> {
    find_bin(&["mount"])
}

fn unmount_binary() -> Option<PathBuf> {
    find_bin(&["umount"])
}

fn capability_bits() -> u64 {
    let Ok(status) = std::fs::read_to_string("/proc/self/status") else {
        return 0;
    };
    for line in status.lines() {
        if let Some(rest) = line.strip_prefix("CapEff:") {
            return u64::from_str_radix(rest.trim(), 16).unwrap_or(0);
        }
    }
    0
}

pub fn capability() -> Value {
    let mount_bin = mount_binary();
    let cap_eff = capability_bits();
    let sys_admin = cap_eff & (1u64 << 21) != 0;
    let has_cifs_helper = find_bin(&["mount.cifs"]).is_some();
    let has_nfs_helper = find_bin(&["mount.nfs", "mount.nfs4"]).is_some();
    let has_smbclient = find_bin(&["smbclient"]).is_some();
    let has_showmount = find_bin(&["showmount"]).is_some();
    json!({
        "has_mount_binary": mount_bin.is_some(),
        "sys_admin": sys_admin,
        "can_mount": mount_bin.is_some() && sys_admin,
        "has_cifs_helper": has_cifs_helper,
        "has_nfs_helper": has_nfs_helper,
        "has_smbclient": has_smbclient,
        "has_showmount": has_showmount,
        "can_scan_smb": has_smbclient,
        "can_scan_nfs": has_showmount,
        "hint": if mount_bin.is_none() {
            "容器内缺少 mount 命令"
        } else if !sys_admin {
            "当前容器没有挂载权限，请在 compose 中启用 privileged: true（或添加 CAP_SYS_ADMIN）后再挂载 NAS"
        } else {
            "容器具备 NAS 挂载权限"
        }
    })
}

pub fn clean_server(raw: &str) -> String {
    let mut s = raw.trim();
    for prefix in ["smb://", "cifs://", "nfs://"] {
        if let Some(rest) = s.strip_prefix(prefix) {
            s = rest;
            break;
        }
    }
    let s = s.trim().trim_end_matches('/');
    s.trim_start_matches("//").trim().to_string()
}

pub fn normalize_version(protocol: &str, raw: &str) -> Result<String, String> {
    let v = raw.trim().to_ascii_lowercase();
    if v.is_empty() {
        return Ok("auto".into());
    }
    match protocol {
        "smb" => match v.as_str() {
            "auto" => Ok("auto".into()),
            // SMB 仅支持 2.1 及以上；旧配置中的 1.0 / 2.0 自动升级到最低支持的 2.1
            "1" | "1.0" | "nt1" | "2" | "2.0" | "smb2_02" => Ok("2.1".into()),
            "2.1" | "smb2_10" => Ok("2.1".into()),
            "3" | "3.0" | "smb3_00" => Ok("3.0".into()),
            "3.0.2" | "smb3_02" => Ok("3.0.2".into()),
            "3.1" | "3.1.1" | "smb3_11" => Ok("3.1.1".into()),
            _ => Err(format!("不支持的 SMB 协议版本：{raw}（仅支持 2.1 及以上）")),
        },
        "nfs" => match v.as_str() {
            "auto" => Ok("auto".into()),
            "3" | "3.0" => Ok("3".into()),
            "4" | "4.0" | "nfs4" => Ok("4".into()),
            "4.1" => Ok("4.1".into()),
            "4.2" => Ok("4.2".into()),
            _ => Err(format!("不支持的 NFS 协议版本：{raw}")),
        },
        _ => Err("NAS 挂载协议仅支持 SMB 或 NFS".into()),
    }
}

fn smbclient_protocol(version: &str) -> Option<&'static str> {
    match normalize_version("smb", version).ok().as_deref() {
        Some("2.1") => Some("SMB2_10"),
        Some("3.0") => Some("SMB3_00"),
        Some("3.0.2") => Some("SMB3_02"),
        Some("3.1.1") => Some("SMB3_11"),
        _ => None,
    }
}

fn smb_credentials_file(state: &StateStore, mount: &NasMount) -> Result<PathBuf, String> {
    let dir = state.dir.join("nas_creds");
    std::fs::create_dir_all(&dir).map_err(|e| format!("创建 NAS 凭据目录失败: {e}"))?;
    let path = dir.join(format!("{}.cred", mount.id));
    let mut body = String::new();
    if !mount.username.trim().is_empty() {
        body.push_str(&format!("username={}\n", mount.username.trim()));
    }
    if !mount.password.is_empty() {
        body.push_str(&format!("password={}\n", mount.password));
    }
    if !mount.domain.trim().is_empty() {
        body.push_str(&format!("domain={}\n", mount.domain.trim()));
    }
    if body.is_empty() {
        body.push_str("guest\n");
    }
    atomic_write(&path, body.as_bytes(), Some(0o600))
        .map_err(|e| format!("写入 NAS 凭据文件失败: {e}"))?;
    Ok(path)
}

pub fn remove_credentials_file(state: &StateStore, id: &str) {
    let path = state.dir.join("nas_creds").join(format!("{id}.cred"));
    let _ = std::fs::remove_file(path);
}

async fn run_mount_cmd(program: &Path, args: &[String], timeout_secs: u64) -> Result<(), String> {
    let mut cmd = tokio::process::Command::new(program);
    cmd.args(args)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true);
    let output = tokio::time::timeout(Duration::from_secs(timeout_secs), cmd.output())
        .await
        .map_err(|_| format!("挂载命令超时（{timeout_secs} 秒）"))?
        .map_err(|e| format!("启动挂载命令失败: {e}"))?;
    if output.status.success() {
        return Ok(());
    }
    let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
    let stdout = String::from_utf8_lossy(&output.stdout).trim().to_string();
    let mut msg = if !stderr.is_empty() { stderr } else { stdout };
    if msg.is_empty() {
        msg = format!("挂载命令退出码 {:?}", output.status.code());
    }
    let lower = msg.to_ascii_lowercase();
    if lower.contains("permission denied")
        || lower.contains("operation not permitted")
        || lower.contains("must be superuser")
        || lower.contains("only root")
    {
        msg.push_str("；当前容器缺少挂载权限，请在 compose 中启用 privileged: true 或添加 CAP_SYS_ADMIN");
    } else if lower.contains("not found") || lower.contains("no such file") {
        msg.push_str("；请确认镜像包含 cifs-utils / nfs-common，且服务器地址与共享路径正确");
    }
    Err(msg)
}

struct CmdCapture {
    success: bool,
    code: Option<i32>,
    stdout: String,
    stderr: String,
}

async fn run_capture(
    program: &Path,
    args: &[String],
    envs: &[(&str, &str)],
    timeout_secs: u64,
) -> Result<CmdCapture, String> {
    let mut cmd = tokio::process::Command::new(program);
    cmd.args(args)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true);
    for (key, value) in envs {
        cmd.env(key, value);
    }
    let output = tokio::time::timeout(Duration::from_secs(timeout_secs), cmd.output())
        .await
        .map_err(|_| format!("连接超时（{timeout_secs} 秒）"))?
        .map_err(|e| format!("启动探测命令失败: {e}"))?;
    Ok(CmdCapture {
        success: output.status.success(),
        code: output.status.code(),
        stdout: String::from_utf8_lossy(&output.stdout).into_owned(),
        stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
    })
}

fn capture_message(out: &CmdCapture) -> String {
    let stderr = out.stderr.trim();
    let stdout = out.stdout.trim();
    let raw = if !stderr.is_empty() { stderr } else { stdout };
    let mut msg = raw
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty())
        .take(5)
        .collect::<Vec<_>>()
        .join(" ");
    if msg.chars().count() > 320 {
        msg = msg.chars().take(320).collect::<String>();
    }
    if msg.is_empty() {
        msg = format!("命令退出码 {}", out.code.unwrap_or(-1));
    }
    msg
}

fn push_smb_share(out: &mut Vec<NasShare>, name: &str, comment: &str) {
    let name = name.trim();
    if name.is_empty() || name.ends_with('$') {
        return;
    }
    if out.iter().any(|s| s.name.eq_ignore_ascii_case(name)) {
        return;
    }
    out.push(NasShare {
        name: name.to_string(),
        comment: comment.trim().to_string(),
    });
}

fn parse_smbclient_shares(output: &str) -> Vec<NasShare> {
    let mut shares = Vec::new();
    for line in output.lines() {
        let line = line.trim();
        if let Some(rest) = line.strip_prefix("Disk|") {
            let mut parts = rest.splitn(2, '|');
            let name = parts.next().unwrap_or("");
            let comment = parts.next().unwrap_or("");
            push_smb_share(&mut shares, name, comment);
        }
    }
    if !shares.is_empty() {
        return shares;
    }
    // 兼容不支持 -g 的旧版 smbclient 的输出表格
    let mut in_table = false;
    for line in output.lines() {
        let t = line.trim();
        if t.starts_with("Sharename") && (t.contains("Type") || t.contains("Comment")) {
            in_table = true;
            continue;
        }
        if !in_table {
            continue;
        }
        if t.is_empty() {
            continue;
        }
        if t.starts_with("Server")
            || t.starts_with("Workgroup")
            || t.starts_with("Reconnecting")
            || t.starts_with("Domain")
        {
            break;
        }
        let cols: Vec<&str> = t.split_whitespace().collect();
        if cols.len() >= 2 && cols[1].eq_ignore_ascii_case("Disk") {
            let comment = if cols.len() > 2 {
                cols[2..].join(" ")
            } else {
                String::new()
            };
            push_smb_share(&mut shares, cols[0], &comment);
        }
    }
    shares
}

fn parse_showmount_exports(output: &str) -> Vec<String> {
    let mut exports: Vec<String> = Vec::new();
    for raw in output.lines() {
        let line = raw.trim();
        if line.is_empty() {
            continue;
        }
        let lower = line.to_ascii_lowercase();
        if lower.starts_with("export list for") || lower.starts_with("exports list for") {
            continue;
        }
        let first = line.split_whitespace().next().unwrap_or("");
        if !first.starts_with('/') {
            continue;
        }
        if !exports.iter().any(|p| p == first) {
            exports.push(first.to_string());
        }
    }
    exports
}

fn smb_error_message(out: &CmdCapture) -> String {
    let raw = capture_message(out);
    let lower = raw.to_ascii_lowercase();
    let hint = if lower.contains("protocol negotiation")
        || lower.contains("invalid_network_response")
        || lower.contains("no compatible protocol")
        || lower.contains("negprot")
    {
        "协议协商失败，请尝试切换其他 SMB 协议版本"
    } else if lower.contains("logon_failure")
        || lower.contains("wrong_password")
        || lower.contains("nt_status_account_")
        || lower.contains("authentication")
    {
        "用户名或密码错误，或该账号不允许登录"
    } else if lower.contains("access_denied") {
        "访问被拒绝，请检查账号是否有权列出共享文件夹"
    } else if lower.contains("bad_network_name") {
        "找不到对应的网络资源"
    } else if lower.contains("name or service not known")
        || lower.contains("unknown host")
        || lower.contains("failed to resolve")
    {
        "无法解析服务器地址，请检查 IP 或主机名"
    } else if lower.contains("host_unreachable")
        || lower.contains("connection_refused")
        || lower.contains("connection timed out")
        || lower.contains("connection to")
        || lower.contains("failed to connect")
        || lower.contains("no route to host")
    {
        "无法连接服务器，请检查地址、网络和防火墙（445 端口）"
    } else {
        ""
    };
    if hint.is_empty() {
        format!("SMB 测试连接失败：{raw}")
    } else {
        format!("SMB 测试连接失败：{hint}（{raw}）")
    }
}

fn nfs_error_message(out: &CmdCapture) -> String {
    let raw = capture_message(out);
    let lower = raw.to_ascii_lowercase();
    let hint = if lower.contains("program not registered") {
        "服务器未启用 NFS 服务，或只开放了 NFSv4（showmount 无法列出导出目录）"
    } else if lower.contains("name or service not known")
        || lower.contains("unknown host")
        || lower.contains("failed to resolve")
    {
        "无法解析服务器地址，请检查 IP 或主机名"
    } else if lower.contains("permission denied") || lower.contains("access denied") {
        "服务器拒绝访问，请检查导出目录允许的客户端地址"
    } else if lower.contains("connection refused")
        || lower.contains("unable to receive")
        || lower.contains("port mapper failure")
        || lower.contains("timed out")
        || lower.contains("no route to host")
    {
        "无法连接服务器，请检查地址、NFS 服务和防火墙（111 / 2049 端口）"
    } else {
        ""
    };
    if hint.is_empty() {
        format!("NFS 测试连接失败：{raw}")
    } else {
        format!("NFS 测试连接失败：{hint}（{raw}）")
    }
}

async fn scan_smb(
    server: &str,
    username: &str,
    password: &str,
    domain: &str,
    version: &str,
) -> Result<Value, String> {
    let bin = find_bin(&["smbclient"]).ok_or_else(|| {
        "当前镜像缺少 smbclient，无法扫描 SMB 共享文件夹；请更新到最新镜像".to_string()
    })?;
    let mut args: Vec<String> = vec![
        "-L".into(),
        format!("//{server}"),
        "-g".into(),
        "-t".into(),
        "10".into(),
    ];
    let full_user = if username.trim().is_empty() {
        String::new()
    } else if !domain.trim().is_empty() && !username.contains('\\') && !username.contains('@') {
        format!("{}\\{}", domain.trim(), username.trim())
    } else {
        username.trim().to_string()
    };
    if full_user.is_empty() {
        args.push("-N".into());
    } else {
        args.push("-U".into());
        if password.is_empty() {
            args.push(full_user);
            args.push("-N".into());
        } else {
            args.push(format!("{full_user}%{password}"));
        }
    }
    if let Some(proto) = smbclient_protocol(version) {
        args.push(format!("--option=client min protocol={proto}"));
        args.push(format!("--option=client max protocol={proto}"));
    }
    let out = run_capture(&bin, &args, &[("LC_ALL", "C")], 20)
        .await
        .map_err(|e| format!("SMB 测试连接失败：{e}"))?;
    if !out.success {
        return Err(smb_error_message(&out));
    }
    let mut shares = parse_smbclient_shares(&out.stdout);
    if shares.is_empty() && !out.stderr.trim().is_empty() {
        shares = parse_smbclient_shares(&out.stderr);
    }
    let count = shares.len();
    let shares_json: Vec<Value> = shares
        .iter()
        .map(|s| json!({"name": s.name, "comment": s.comment}))
        .collect();
    let items: Vec<Value> = shares
        .iter()
        .map(|s| json!({"value": s.name, "label": s.name, "comment": s.comment}))
        .collect();
    let message = if count == 0 {
        "连接成功，但未发现可见的 SMB 共享文件夹；可以在下方手动填写共享名".to_string()
    } else {
        format!("连接成功，发现 {count} 个共享文件夹，点击下方即可选择")
    };
    Ok(json!({
        "ok": true,
        "protocol": "smb",
        "server": server,
        "version": version,
        "shares": shares_json,
        "items": items,
        "count": count,
        "message": message,
    }))
}

async fn scan_nfs(server: &str, version: &str) -> Result<Value, String> {
    let bin = find_bin(&["showmount"]).ok_or_else(|| {
        "当前镜像缺少 showmount，无法扫描 NFS 导出目录；请更新到最新镜像".to_string()
    })?;
    let args: Vec<String> = vec!["-e".into(), server.to_string()];
    let out = run_capture(&bin, &args, &[("LC_ALL", "C")], 20)
        .await
        .map_err(|e| format!("NFS 测试连接失败：{e}"))?;
    if !out.success {
        return Err(nfs_error_message(&out));
    }
    let exports = parse_showmount_exports(&out.stdout);
    let count = exports.len();
    let items: Vec<Value> = exports
        .iter()
        .map(|p| json!({"value": p, "label": p, "comment": ""}))
        .collect();
    let message = if count == 0 {
        "连接成功，但未发现可访问的 NFS 导出目录；可以在下方手动填写导出路径".to_string()
    } else {
        format!("连接成功，发现 {count} 个 NFS 导出目录，点击下方即可选择")
    };
    Ok(json!({
        "ok": true,
        "protocol": "nfs",
        "server": server,
        "version": version,
        "exports": exports,
        "items": items,
        "count": count,
        "message": message,
    }))
}

pub async fn scan_nas(state: &StateStore, input: &Value) -> Result<Value, String> {
    let protocol = input
        .get("protocol")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    if protocol != "smb" && protocol != "nfs" {
        return Err("NAS 扫描协议仅支持 SMB 或 NFS".into());
    }
    let server = clean_server(
        input
            .get("server")
            .and_then(Value::as_str)
            .unwrap_or(""),
    );
    if server.is_empty() {
        return Err("请先填写服务器地址".into());
    }
    if server.contains('/')
        || server.contains(' ')
        || server.contains(',')
        || server.contains('\n')
        || server.contains('\r')
    {
        return Err("服务器地址格式不正确，请填写 IP 或主机名（不要带共享路径）".into());
    }
    let version = normalize_version(
        &protocol,
        input
            .get("version")
            .and_then(Value::as_str)
            .unwrap_or("auto"),
    )?;
    if protocol == "nfs" {
        return scan_nfs(&server, &version).await;
    }
    let id = input
        .get("id")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim();
    let existing = if id.is_empty() {
        None
    } else {
        load_mounts(state)
            .into_iter()
            .find(|m| m.id == id && m.protocol == "smb" && clean_server(&m.server) == server)
    };
    let password = match input.get("password").and_then(Value::as_str) {
        Some(p) if !p.is_empty() => p.to_string(),
        _ => existing.map(|m| m.password).unwrap_or_default(),
    };
    let username = input
        .get("username")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim();
    let domain = input
        .get("domain")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim();
    scan_smb(&server, username, &password, domain, &version).await
}

pub async fn mount_one(state: &StateStore, mount: &NasMount) -> Result<(), String> {
    mount.validate()?;
    if is_mounted(&mount.mount_path) {
        return Ok(());
    }
    let mount_bin = mount_binary().ok_or_else(|| {
        "容器内缺少 mount 命令，无法挂载 NAS；请使用最新官方镜像（已包含 cifs-utils / nfs-common）"
            .to_string()
    })?;
    std::fs::create_dir_all(&mount.mount_path)
        .map_err(|e| format!("创建挂载目录失败: {e}"))?;
    let mut args: Vec<String> = Vec::new();
    if mount.protocol == "smb" {
        let cred_path = smb_credentials_file(state, mount)?;
        let mut opts = vec![
            format!("credentials={}", cred_path.to_string_lossy()),
            "iocharset=utf8".to_string(),
            "noperm".to_string(),
            "noserverino".to_string(),
            "file_mode=0777".to_string(),
            "dir_mode=0777".to_string(),
        ];
        let ver = normalize_version("smb", &mount.version)
            .unwrap_or_else(|_| mount.version.trim().to_string());
        if !ver.is_empty() && ver != "auto" {
            opts.push(format!("vers={ver}"));
        }
        opts.push(String::from(if mount.read_only { "ro" } else { "rw" }));
        args.push("-t".into());
        args.push("cifs".into());
        args.push(mount.source_display());
        args.push(mount.mount_path.clone());
        args.push("-o".into());
        args.push(opts.join(","));
    } else {
        let export = mount.export_path.trim();
        let export = if export.starts_with('/') {
            export.to_string()
        } else {
            format!("/{export}")
        };
        let source = format!("{}:{export}", mount.server.trim());
        let ver = normalize_version("nfs", &mount.version)
            .unwrap_or_else(|_| mount.version.trim().to_string());
        let fstype = if ver.starts_with('4') { "nfs4" } else { "nfs" };
        let mut opts = vec![
            "soft".to_string(),
            "timeo=150".to_string(),
            "retrans=2".to_string(),
        ];
        match ver.as_str() {
            "" | "auto" | "3" => opts.push("vers=3".to_string()),
            "4" | "4.1" | "4.2" => opts.push(format!("vers={ver}")),
            other => opts.push(format!("vers={other}")),
        }
        opts.push(String::from(if mount.read_only { "ro" } else { "rw" }));
        args.push("-t".into());
        args.push(fstype.into());
        args.push(source);
        args.push(mount.mount_path.clone());
        args.push("-o".into());
        args.push(opts.join(","));
    }
    run_mount_cmd(&mount_bin, &args, 25).await
}

pub async fn unmount_one(state: &StateStore, mount: &NasMount) -> Result<(), String> {
    if !is_mounted(&mount.mount_path) {
        remove_credentials_file(state, &mount.id);
        return Ok(());
    }
    let bin = unmount_binary().ok_or_else(|| "容器内缺少 umount 命令".to_string())?;
    let args = vec![mount.mount_path.clone()];
    match run_mount_cmd(&bin, &args, 15).await {
        Ok(()) => {
            remove_credentials_file(state, &mount.id);
            Ok(())
        }
        Err(first_err) => {
            let lazy_args = vec!["-l".to_string(), mount.mount_path.clone()];
            run_mount_cmd(&bin, &lazy_args, 15)
                .await
                .map_err(|e| format!("{first_err}；延迟卸载也失败: {e}"))?;
            remove_credentials_file(state, &mount.id);
            Ok(())
        }
    }
}

pub async fn auto_mount_all(state: &StateStore) {
    let mounts = load_mounts(state);
    if mounts.is_empty() {
        return;
    }
    let mut changed = false;
    let mut updated = mounts.clone();
    for mount in &mut updated {
        if !mount.auto_mount {
            continue;
        }
        match mount_one(state, mount).await {
            Ok(()) => {
                if !mount.last_error.is_empty() {
                    mount.last_error.clear();
                    changed = true;
                }
                tracing::info!("NAS mount ready: {} -> {}", mount.name, mount.mount_path);
            }
            Err(err) => {
                tracing::warn!("NAS auto mount failed ({}): {err}", mount.name);
                if mount.last_error != err {
                    mount.last_error = err;
                    changed = true;
                }
            }
        }
    }
    if changed {
        save_mounts(state, &updated);
    }
}

pub fn set_mount_error(state: &StateStore, id: &str, err: &str) {
    let mut mounts = load_mounts(state);
    if let Some(m) = mounts.iter_mut().find(|m| m.id == id) {
        if m.last_error != err {
            m.last_error = err.to_string();
            m.updated_at = now_secs();
            save_mounts(state, &mounts);
        }
    }
}

pub fn needs_remount(old: &NasMount, new: &NasMount) -> bool {
    old.protocol != new.protocol
        || old.server != new.server
        || old.share != new.share
        || old.subpath != new.subpath
        || old.export_path != new.export_path
        || old.username != new.username
        || old.password != new.password
        || old.domain != new.domain
        || old.version != new.version
        || old.read_only != new.read_only
        || old.mount_path != new.mount_path
}

pub fn update_read_only(state: &StateStore, id: &str, read_only: bool) -> Option<NasMount> {
    let mut mounts = load_mounts(state);
    let m = mounts.iter_mut().find(|m| m.id == id)?;
    m.read_only = read_only;
    m.updated_at = now_secs();
    let updated = m.clone();
    save_mounts(state, &mounts);
    Some(updated)
}

pub fn upsert_from_input(
    state: &StateStore,
    input: &Value,
    existing: Option<NasMount>,
) -> Result<NasMount, String> {
    let now = now_secs();
    let existing_id = existing.as_ref().map(|m| m.id.clone()).unwrap_or_default();
    let id = if existing_id.is_empty() {
        let raw = uuid::Uuid::new_v4().simple().to_string();
        raw.chars().take(12).collect::<String>()
    } else {
        existing_id
    };
    let name = input
        .get("name")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_string();
    let protocol = input
        .get("protocol")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    let password = match input.get("password").and_then(Value::as_str) {
        Some(p) if !p.is_empty() => p.to_string(),
        _ => existing
            .as_ref()
            .map(|m| m.password.clone())
            .unwrap_or_default(),
    };
    let mount_path = input
        .get("mount_path")
        .and_then(Value::as_str)
        .map(|s| s.trim().trim_end_matches('/').to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| default_mount_path(&name, &id));
    let auto_mount = input
        .get("auto_mount")
        .map(|v| v.as_bool().unwrap_or(true))
        .unwrap_or(true);
    let read_only = input
        .get("read_only")
        .map(|v| v.as_bool().unwrap_or(false))
        .unwrap_or(false);
    let server = clean_server(
        input
            .get("server")
            .and_then(Value::as_str)
            .unwrap_or(""),
    );
    let version_raw = input
        .get("version")
        .and_then(Value::as_str)
        .unwrap_or("auto");
    let version = normalize_version(&protocol, version_raw)?;
    let m = NasMount {
        id: id.clone(),
        name,
        protocol,
        server,
        share: input
            .get("share")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .trim_matches('/')
            .to_string(),
        subpath: input
            .get("subpath")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .trim_matches('/')
            .to_string(),
        export_path: input
            .get("export_path")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_string(),
        username: input
            .get("username")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_string(),
        password,
        domain: input
            .get("domain")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_string(),
        version,
        read_only,
        mount_path,
        auto_mount,
        created_at: existing.as_ref().map(|m| m.created_at).unwrap_or(now),
        updated_at: now,
        last_error: String::new(),
    };
    m.validate()?;
    let mut mounts = load_mounts(state);
    if let Some(pos) = mounts.iter().position(|x| x.id == m.id) {
        mounts[pos] = m.clone();
    } else {
        mounts.push(m.clone());
    }
    save_mounts(state, &mounts);
    Ok(m)
}

pub fn remove_mount(state: &StateStore, id: &str) -> bool {
    let mut mounts = load_mounts(state);
    let before = mounts.len();
    mounts.retain(|m| m.id != id);
    if mounts.len() != before {
        save_mounts(state, &mounts);
        remove_credentials_file(state, id);
        true
    } else {
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_grepable_smbclient_shares_and_hides_admin_shares() {
        let out = "Domain|WORKGROUP|Workgroup\nDisk|media|家庭影音\nDisk|IPC$|IPC Service\nDisk|backup|Backup share\nDisk|print$|Printer Drivers\nDisk|media|duplicate\n";
        let shares = parse_smbclient_shares(out);
        assert_eq!(shares.len(), 2);
        assert_eq!(shares[0].name, "media");
        assert_eq!(shares[0].comment, "家庭影音");
        assert_eq!(shares[1].name, "backup");
    }

    #[test]
    fn parses_table_smbclient_shares_fallback() {
        let out = "\n\tSharename       Type      Comment\n\t---------       ----      -------\n\tmedia           Disk      家庭影音\n\tIPC$            IPC       IPC Service\n\n\tServer               Comment\n";
        let shares = parse_smbclient_shares(out);
        assert_eq!(shares.len(), 1);
        assert_eq!(shares[0].name, "media");
    }

    #[test]
    fn parses_showmount_exports() {
        let out = "Export list for 192.168.1.10:\n/volume1/media *\n/volume1/video 192.168.1.0/24\n/volume1/media *\n\n";
        let exports = parse_showmount_exports(out);
        assert_eq!(exports, vec!["/volume1/media", "/volume1/video"]);
    }

    #[test]
    fn normalizes_and_validates_versions() {
        assert_eq!(normalize_version("smb", "auto").unwrap(), "auto");
        assert_eq!(normalize_version("smb", "2.1").unwrap(), "2.1");
        assert_eq!(normalize_version("smb", "3.1.1").unwrap(), "3.1.1");
        assert_eq!(normalize_version("smb", "1.0").unwrap(), "2.1");
        assert_eq!(normalize_version("smb", "2.0").unwrap(), "2.1");
        assert!(normalize_version("smb", "4.0").unwrap_err().contains("SMB"));
        assert_eq!(normalize_version("nfs", "4.0").unwrap(), "4");
        assert_eq!(normalize_version("nfs", "4.2").unwrap(), "4.2");
        assert!(normalize_version("nfs", "2").unwrap_err().contains("NFS"));
    }

    #[test]
    fn cleans_server_input() {
        assert_eq!(clean_server(" smb://192.168.1.10/ "), "192.168.1.10");
        assert_eq!(clean_server("//nas.local"), "nas.local");
        assert_eq!(clean_server("nfs://10.0.0.2"), "10.0.0.2");
    }

    #[test]
    fn needs_remount_when_access_mode_or_source_changes() {
        let base = NasMount {
            id: "a".into(),
            name: "test".into(),
            protocol: "smb".into(),
            server: "192.168.1.10".into(),
            share: "media".into(),
            version: "auto".into(),
            read_only: false,
            mount_path: "/mnt/nas/test".into(),
            auto_mount: true,
            ..Default::default()
        };
        let mut same = base.clone();
        same.name = "renamed".into();
        assert!(!needs_remount(&base, &same));
        let mut ro = base.clone();
        ro.read_only = true;
        assert!(needs_remount(&base, &ro));
        let mut other = base.clone();
        other.share = "video".into();
        assert!(needs_remount(&base, &other));
    }
}
