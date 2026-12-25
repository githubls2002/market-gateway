use anyhow::{Context, Result, anyhow, ensure};
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    env, fs,
    net::IpAddr,
    path::{Path, PathBuf},
};

// Keep SimNow's 7x24 test system out of the real-time aggregation.
pub const SIMNOW_FRONTS: [&str; 3] = [
    "tcp://182.254.243.31:30011",
    "tcp://182.254.243.31:30012",
    "tcp://182.254.243.31:30013",
];

pub struct Config {
    pub host: IpAddr,
    pub port: u16,
    pub api_key: String,
    pub origins: Vec<String>,
    pub tq_dir: PathBuf,
    pub sim_dir: PathBuf,
    pub ctp_dir: PathBuf,
    pub baocheng_dir: PathBuf,
    pub baocheng: bool,
    pub python: PathBuf,
    pub offline: bool,
    pub tq: Option<Value>,
    pub ctp: Option<Value>,
    pub simnow: bool,
}

fn read_env(path: &Path) -> Result<HashMap<String, String>> {
    let entries = dotenvy::from_path_iter(path)
        .map_err(|_| anyhow!("无法读取配置文件 {}", path.display()))?;
    entries
        .collect::<Result<_, _>>()
        .map_err(|_| anyhow!("配置文件 {} 格式错误", path.display()))
}

fn enabled(value: &str) -> bool {
    matches!(
        value.trim().to_ascii_lowercase().as_str(),
        "1" | "true" | "on" | "yes"
    )
}

impl Config {
    pub fn load(disable_sdk: bool) -> Result<Self> {
        let path = Path::new(".env");
        let local = if path.exists() {
            read_env(path)?
        } else {
            HashMap::new()
        };
        let get = |key: &str, default: &str| {
            env::var(key)
                .ok()
                .or_else(|| local.get(key).cloned())
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| default.to_owned())
        };
        // An external file supplies only SDK credentials, never server or output paths.
        let offline = disable_sdk || enabled(&get("GATEWAY_OFFLINE", "false"));
        let market_env = get("MARKET_ENV_FILE", "");
        let external = if offline || market_env.is_empty() {
            HashMap::new()
        } else {
            read_env(Path::new(&market_env))?
        };
        let credential = |key: &str| get(key, external.get(key).map_or("", String::as_str));
        let root = PathBuf::from(get("GATEWAY_RUNTIME", "runtime"));
        let subdir = |key: &str, folder: &str| {
            let value = get(key, "");
            if value.is_empty() {
                root.join(folder)
            } else {
                PathBuf::from(value)
            }
        };
        let tq_dir = subdir("TQ_RUNTIME_DIR", "tqsdk");
        // Pre-split snapshots and signals may have come from a replay front.
        let sim_dir = root.join("simnow_intraday");
        let ctp_dir = subdir("CTP_FLOW_DIR", "ctp_md");
        let username = credential("TQ_USERNAME");
        let password = credential("TQ_PASSWORD");
        let tq = (!username.is_empty() && !password.is_empty()).then(|| {
            json!({
                "user": username, "password": password, "noProxy": credential("NO_PROXY")
            })
        });
        let front = credential("CTP_MD_FRONT");
        let broker = credential("CTP_BROKER_ID");
        let user = credential("CTP_USER_ID");
        let password = credential("CTP_PASSWORD");
        let ctp = [&front, &broker, &user, &password].iter().all(|v| !v.trim().is_empty())
            .then(|| json!({
                "fronts": [front.trim()], "production": enabled(&get("CTP_PRODUCTION_MODE", "true")),
                "login": {"BrokerID": broker.trim(), "UserID": user.trim(), "Password": password},
                "flow": ctp_dir.join("md")
            }));
        let interpreter = if cfg!(windows) {
            ".venv/Scripts/python.exe"
        } else {
            ".venv/bin/python"
        };
        Ok(Self {
            host: get("GATEWAY_HOST", "127.0.0.1")
                .parse()
                .context("GATEWAY_HOST 必须为 IP 地址")?,
            port: get("GATEWAY_PORT", "8767")
                .parse()
                .context("GATEWAY_PORT 无效")?,
            api_key: get("GATEWAY_API_KEY", ""),
            origins: get("GATEWAY_CORS_ORIGINS", "")
                .split(',')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(String::from)
                .collect(),
            python: get("SDK_PYTHON", interpreter).into(),
            offline,
            simnow: enabled(&get("SIMNOW_ENABLED", "true")),
            baocheng: enabled(&get("BAOCHENG_ENABLED", "true")),
            baocheng_dir: root.join("baocheng"),
            tq,
            ctp,
            tq_dir,
            ctp_dir,
            sim_dir,
        })
    }

    pub fn simnow_config(&self) -> Value {
        json!({"fronts": SIMNOW_FRONTS, "production": true, "login": {"BrokerID":"9999"},
               "flow": self.sim_dir.join("md")})
    }

    pub fn directories(&self) -> [&Path; 4] {
        [
            &self.tq_dir,
            &self.sim_dir,
            &self.ctp_dir,
            &self.baocheng_dir,
        ]
    }

    pub fn prepare_dirs(&self) -> Result<()> {
        let mut paths = std::collections::HashSet::new();
        for path in self.directories() {
            fs::create_dir_all(path).with_context(|| format!("无法创建 {}", path.display()))?;
            ensure!(
                paths.insert(path.canonicalize()?),
                "请为每个行情源指定独立的缓存目录"
            );
        }
        Ok(())
    }
}
