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
        if self.server.contains('/') || self.server.contains(' ') {
            return Err("NAS 服务器地址不能包含空格或斜杠".into());
        }
        if self.protocol == "smb" && self.share.trim().is_empty() {
            return Err("请填写 SMB 共享名称".into());
        }
        if self.protocol == "nfs" && self.export_path.trim().is_empty() {
            return Err("请填写 NFS 导出路径（例如 /volume1/media）".into());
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
    json!({
        "has_mount_binary": mount_bin.is_some(),
        "sys_admin": sys_admin,
        "can_mount": mount_bin.is_some() && sys_admin,
        "has_cifs_helper": has_cifs_helper,
        "has_nfs_helper": has_nfs_helper,
        "hint": if mount_bin.is_none() {
            "容器内缺少 mount 命令"
        } else if !sys_admin {
            "当前容器没有挂载权限，请在 compose 中启用 privileged: true（或添加 CAP_SYS_ADMIN）后再挂载 NAS"
        } else {
            "容器具备 NAS 挂载权限"
        }
    })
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
            format!("credentials={}", cred_path.to_string_lossy().to_string()),
            "iocharset=utf8".to_string(),
            "noperm".to_string(),
            "noserverino".to_string(),
            "file_mode=0777".to_string(),
            "dir_mode=0777".to_string(),
        ];
        let ver = mount.version.trim();
        if !ver.is_empty() && ver != "auto" {
            opts.push(format!("vers={ver}"));
        }
        if mount.read_only {
            opts.push("ro".to_string());
        }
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
        let ver = mount.version.trim();
        let fstype = if ver == "4" || ver == "4.0" || ver == "nfs4" {
            "nfs4"
        } else {
            "nfs"
        };
        let mut opts = vec!["soft".to_string(), "timeo=150".to_string(), "retrans=2".to_string()];
        match ver {
            "" | "auto" => opts.push("vers=3".to_string()),
            "3" => opts.push("vers=3".to_string()),
            "4" | "4.0" | "nfs4" => opts.push("vers=4".to_string()),
            other => opts.push(format!("vers={other}")),
        }
        if mount.read_only {
            opts.push("ro".to_string());
        }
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
    let m = NasMount {
        id: id.clone(),
        name,
        protocol,
        server: input
            .get("server")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_string(),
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
        version: input
            .get("version")
            .and_then(Value::as_str)
            .unwrap_or("auto")
            .trim()
            .to_string(),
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
