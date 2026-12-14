//! A Peer holds only a weak reference. Dropping the connection future immediately
//! invalidates the route, including on cancellation, without asynchronous cleanup.
use hbb_common::{
    bail,
    bytes::Bytes,
    tokio::sync::{mpsc, Notify, Semaphore},
    ResultType,
};
use ipnetwork::IpNetwork;
use std::{
    collections::HashMap,
    net::{IpAddr, SocketAddr},
    sync::{Arc, Mutex, Weak},
    time::{Duration, Instant},
};

pub(crate) struct Settings {
    pub enabled: bool,
    pub interval: Duration,
    pub timeout: Duration,
    proxies: Vec<IpNetwork>,
    per_ip: usize,
    pub slots: Arc<Semaphore>,
    counts: Mutex<HashMap<IpAddr, usize>>,
}

impl Settings {
    pub fn parse(get: impl Fn(&str) -> String) -> ResultType<Self> {
        let enabled = match get("WS_REGISTER").to_ascii_uppercase().as_str() {
            "Y" => true,
            "" | "N" => false,
            _ => bail!("WS_REGISTER must be Y or N"),
        };
        let number = |name: &str, default: usize, max: usize| -> ResultType<usize> {
            let value = get(name);
            if value.is_empty() {
                return Ok(default);
            }
            match value.parse::<usize>() {
                Ok(n) if (1..=max).contains(&n) => Ok(n),
                _ => bail!("{} must be in 1..={}", name, max),
            }
        };
        let interval = number("WS_KEEPALIVE_SECS", 12, 300)?;
        let timeout = number("WS_HEARTBEAT_TIMEOUT_SECS", 45, 3600)?;
        if timeout < interval * 2 {
            bail!("WS_HEARTBEAT_TIMEOUT_SECS must be at least twice WS_KEEPALIVE_SECS");
        }
        let mut proxies = Vec::new();
        let cidrs = get("TRUSTED_PROXY_CIDRS");
        if !cidrs.is_empty() {
            for cidr in cidrs.split(',') {
                match cidr.trim().parse() {
                    Ok(net) => proxies.push(net),
                    Err(_) => bail!("Invalid TRUSTED_PROXY_CIDRS"),
                }
            }
        }
        Ok(Self {
            enabled,
            interval: Duration::from_secs(interval as _),
            timeout: Duration::from_secs(timeout as _),
            proxies,
            per_ip: number("MAX_WS_CONN_PER_IP", 64, 1_000_000)?,
            slots: Arc::new(Semaphore::new(number("MAX_WS_PEERS", 10000, 1_000_000)?)),
            counts: Mutex::default(),
        })
    }

    pub fn trusted(&self, ip: IpAddr) -> bool {
        self.proxies.iter().any(|net| net.contains(ip))
    }

    pub fn admit(self: &Arc<Self>, ip: IpAddr) -> Option<Permit> {
        let mut counts = self.counts.lock().ok()?;
        let count = counts.entry(ip).or_default();
        if *count >= self.per_ip {
            return None;
        }
        *count += 1;
        Some(Permit(self.clone(), ip))
    }
}

pub(crate) struct Permit(Arc<Settings>, IpAddr);
impl Drop for Permit {
    fn drop(&mut self) {
        if let Ok(mut counts) = self.0.counts.lock() {
            if let Some(count) = counts.get_mut(&self.1) {
                *count -= 1;
                if *count == 0 {
                    counts.remove(&self.1);
                }
            }
        }
    }
}

pub(crate) struct Session {
    pub id: String,
    pub addr: SocketAddr,
    pub replaced: Notify,
    tx: mpsc::Sender<Bytes>,
    last: Mutex<Option<Instant>>,
    timeout: Duration,
}

impl Session {
    pub fn new(
        id: String,
        addr: SocketAddr,
        timeout: Duration,
    ) -> (Arc<Self>, mpsc::Receiver<Bytes>) {
        let (tx, rx) = mpsc::channel(16);
        (
            Arc::new(Self {
                id,
                addr,
                replaced: Notify::new(),
                tx,
                last: Mutex::new(Some(Instant::now())),
                timeout,
            }),
            rx,
        )
    }

    pub fn remaining(&self) -> Duration {
        self.last
            .lock()
            .ok()
            .and_then(|t| *t)
            .map(|t| self.timeout.saturating_sub(t.elapsed()))
            .unwrap_or_default()
    }

    pub fn retire(&self) {
        if let Ok(mut last) = self.last.lock() {
            *last = None;
        }
        self.replaced.notify_one();
    }

    pub fn refresh(&self) -> bool {
        if let Ok(mut last) = self.last.lock() {
            if matches!(*last, Some(t) if t.elapsed() < self.timeout) {
                *last = Some(Instant::now());
                return true;
            }
        }
        false
    }
}

#[derive(Clone)]
pub(crate) enum Route {
    Udp(SocketAddr),
    Ws(Weak<Session>),
}

impl Route {
    pub fn addr(&self) -> Option<SocketAddr> {
        match self {
            Self::Udp(addr) => Some(*addr),
            Self::Ws(w) => w
                .upgrade()
                .filter(|s| !s.remaining().is_zero() && !s.tx.is_closed())
                .map(|s| s.addr),
        }
    }
    pub fn enqueue(w: &Weak<Session>, bytes: Bytes) -> ResultType<()> {
        if let Some(s) = w.upgrade() {
            if let Ok(last) = s.last.lock() {
                if matches!(*last, Some(t) if t.elapsed() < s.timeout)
                    && s.tx.try_send(bytes).is_ok()
                {
                    return Ok(());
                }
            }
        }
        bail!("WS route expired or busy")
    }
}
