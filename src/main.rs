// SPDX-License-Identifier: GPL-3.0-or-later
#![forbid(unsafe_code)]
//! sigmaos-dbus — D-Bus message broker integration for SigmaOS.
//! Debian equivalent: dbus (libdbus-1, dbus-daemon)

use std::collections::HashMap;
use std::env;
use std::fmt;
use std::process::ExitCode;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

static MSG_ID: AtomicU64 = AtomicU64::new(1);
fn next_id() -> u64 {
    MSG_ID.fetch_add(1, Ordering::Relaxed)
}
fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

// ── Message types ─────────────────────────────────────────────────────────────

#[derive(Debug, Clone, PartialEq)]
pub enum MessageKind {
    MethodCall,
    MethodReturn,
    Signal,
    Error,
}

impl fmt::Display for MessageKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MethodCall => write!(f, "method_call"),
            Self::MethodReturn => write!(f, "method_return"),
            Self::Signal => write!(f, "signal"),
            Self::Error => write!(f, "error"),
        }
    }
}

// ── Validation ────────────────────────────────────────────────────────────────

pub fn validate_bus_name(name: &str) -> Result<(), String> {
    if name.is_empty() {
        return Err("bus name cannot be empty".into());
    }
    let parts: Vec<&str> = name.split('.').collect();
    if parts.len() < 2 {
        return Err(format!(
            "bus name needs ≥2 dot-separated components: '{name}'"
        ));
    }
    for p in &parts {
        if p.is_empty() {
            return Err(format!("empty component in bus name '{name}'"));
        }
        if !p
            .chars()
            .next()
            .map(|c| c.is_ascii_alphabetic() || c == '_')
            .unwrap_or(false)
        {
            return Err(format!("component must start with letter or '_': '{name}'"));
        }
    }
    Ok(())
}

pub fn validate_object_path(path: &str) -> Result<(), String> {
    if !path.starts_with('/') {
        return Err(format!("object path must start with '/': '{path}'"));
    }
    if path.len() > 1 && path.ends_with('/') {
        return Err(format!("object path must not end with '/': '{path}'"));
    }
    for seg in path.split('/').filter(|s| !s.is_empty()) {
        if seg.chars().any(|c| !c.is_ascii_alphanumeric() && c != '_') {
            return Err(format!("invalid segment '{seg}' in path '{path}'"));
        }
    }
    Ok(())
}

pub fn validate_interface_name(iface: &str) -> Result<(), String> {
    if iface.is_empty() {
        return Err("interface name cannot be empty".into());
    }
    let parts: Vec<&str> = iface.split('.').collect();
    if parts.len() < 2 {
        return Err(format!("interface needs ≥2 components: '{iface}'"));
    }
    for p in &parts {
        if p.is_empty() {
            return Err(format!("empty component in interface '{iface}'"));
        }
    }
    Ok(())
}

// ── Message ───────────────────────────────────────────────────────────────────

#[derive(Debug, Clone)]
pub struct Message {
    pub id: u64,
    pub kind: MessageKind,
    pub sender: String,
    pub destination: Option<String>,
    pub path: String,
    pub interface: Option<String>,
    pub member: String,
    pub body: Vec<String>,
    pub timestamp_ms: u64,
}

impl Message {
    pub fn method_call(
        sender: &str,
        dest: &str,
        path: &str,
        iface: &str,
        member: &str,
    ) -> Result<Self, String> {
        validate_bus_name(sender)?;
        validate_bus_name(dest)?;
        validate_object_path(path)?;
        validate_interface_name(iface)?;
        if member.is_empty() {
            return Err("member name cannot be empty".into());
        }
        Ok(Self {
            id: next_id(),
            kind: MessageKind::MethodCall,
            sender: sender.into(),
            destination: Some(dest.into()),
            path: path.into(),
            interface: Some(iface.into()),
            member: member.into(),
            body: Vec::new(),
            timestamp_ms: now_ms(),
        })
    }

    pub fn signal(sender: &str, path: &str, iface: &str, member: &str) -> Result<Self, String> {
        validate_bus_name(sender)?;
        validate_object_path(path)?;
        validate_interface_name(iface)?;
        Ok(Self {
            id: next_id(),
            kind: MessageKind::Signal,
            sender: sender.into(),
            destination: None,
            path: path.into(),
            interface: Some(iface.into()),
            member: member.into(),
            body: Vec::new(),
            timestamp_ms: now_ms(),
        })
    }

    pub fn with_body(mut self, body: Vec<String>) -> Self {
        self.body = body;
        self
    }
}

// ── Service registry ──────────────────────────────────────────────────────────

#[derive(Debug, Clone, PartialEq)]
pub enum ServiceState {
    Stopped,
    Starting,
    Running,
}

impl fmt::Display for ServiceState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Stopped => write!(f, "stopped"),
            Self::Starting => write!(f, "starting"),
            Self::Running => write!(f, "running"),
        }
    }
}

#[derive(Debug, Clone)]
pub struct BusService {
    pub name: String,
    pub unique_name: String,
    pub exec: String,
    pub state: ServiceState,
    pub activatable: bool,
}

impl BusService {
    pub fn new(name: &str, exec: &str) -> Result<Self, String> {
        validate_bus_name(name)?;
        static UID: AtomicU64 = AtomicU64::new(1);
        let uid = UID.fetch_add(1, Ordering::Relaxed);
        Ok(Self {
            name: name.into(),
            unique_name: format!(":1.{uid}"),
            exec: exec.into(),
            state: ServiceState::Stopped,
            activatable: true,
        })
    }
}

// ── Message bus ───────────────────────────────────────────────────────────────

#[derive(Debug, Default)]
pub struct MessageBus {
    services: HashMap<String, BusService>,
    log: Vec<Message>,
}

impl MessageBus {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register(&mut self, svc: BusService) -> Result<(), String> {
        if self.services.contains_key(&svc.name) {
            return Err(format!("'{}' is already registered", svc.name));
        }
        self.services.insert(svc.name.clone(), svc);
        Ok(())
    }

    pub fn lookup(&self, name: &str) -> Option<&BusService> {
        self.services.get(name)
    }

    pub fn activate(&mut self, name: &str) -> Result<(), String> {
        let svc = self
            .services
            .get_mut(name)
            .ok_or_else(|| format!("unknown service: '{name}'"))?;
        if !svc.activatable {
            return Err(format!("service '{name}' is not activatable"));
        }
        svc.state = ServiceState::Running;
        Ok(())
    }

    pub fn send(&mut self, msg: Message) -> Result<u64, String> {
        validate_object_path(&msg.path)?;
        if let Some(ref i) = msg.interface {
            validate_interface_name(i)?;
        }
        let id = msg.id;
        self.log.push(msg);
        Ok(id)
    }

    pub fn list_services(&self) -> Vec<&BusService> {
        let mut v: Vec<_> = self.services.values().collect();
        v.sort_by_key(|s| &s.name);
        v
    }

    pub fn message_count(&self) -> usize {
        self.log.len()
    }
    pub fn recent(&self, n: usize) -> Vec<&Message> {
        let s = self.log.len().saturating_sub(n);
        self.log[s..].iter().collect()
    }
}

pub fn default_bus() -> MessageBus {
    let mut bus = MessageBus::new();
    for (name, exec) in [
        ("org.sigmaos.Network", "/usr/bin/sigmaos-networkd"),
        ("org.sigmaos.Audio", "/usr/bin/sigmaos-audiod"),
        ("org.sigmaos.Power", "/usr/bin/sigmaos-powerd"),
        ("org.sigmaos.Login", "/usr/bin/sigmaos-logind"),
        ("org.sigmaos.Settings", "/usr/bin/sigmaos-settingsd"),
    ] {
        if let Ok(svc) = BusService::new(name, exec) {
            bus.register(svc).ok();
        }
    }
    bus
}

const USAGE: &str = "sigmaos-dbus — D-Bus broker\n\nUsage:\n  \
        sigmaos-dbus list-services\n  \
        sigmaos-dbus activate <name>\n  \
        sigmaos-dbus send <dest> <path> <iface> <member>\n  \
        sigmaos-dbus monitor";

fn usage() -> ! {
    eprintln!("{USAGE}");
    std::process::exit(2);
}

fn help() -> ! {
    println!("{USAGE}");
    std::process::exit(0);
}

fn fail(msg: &str) -> ExitCode {
    eprintln!("sigmaos-dbus: {msg}");
    ExitCode::FAILURE
}

fn main() -> ExitCode {
    let args: Vec<String> = env::args().skip(1).collect();
    if args.is_empty() || args.iter().any(|a| a == "-h" || a == "--help") {
        help();
    }

    let mut bus = default_bus();

    let result: Result<(), String> = (|| -> Result<(), String> {
        match args[0].as_str() {
            "list-services" => {
                println!("{:<35} {:<10} UNIQUE", "SERVICE", "STATE");
                for s in bus.list_services() {
                    println!("{:<35} {:<10} {}", s.name, s.state, s.unique_name);
                }
                Ok(())
            }
            "activate" => {
                let n = args.get(1).ok_or("activate requires <name>")?;
                bus.activate(n)?;
                println!("activated: {n}");
                Ok(())
            }
            "send" => {
                let dest = args.get(1).ok_or("send requires <dest>")?;
                let path = args.get(2).ok_or("send requires <path>")?;
                let iface = args.get(3).ok_or("send requires <iface>")?;
                let member = args.get(4).ok_or("send requires <member>")?;
                let msg = Message::method_call("sigmaos-dbus", dest, path, iface, member)?;
                let id = bus.send(msg)?;
                println!("sent message id={id}");
                Ok(())
            }
            "monitor" => {
                println!("sigmaos-dbus: monitoring (Ctrl+C to stop)");
                Ok(())
            }
            other => Err(format!("unknown command: '{other}'")),
        }
    })();

    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => fail(&e),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bus() -> MessageBus {
        let mut b = MessageBus::new();
        b.register(BusService::new("org.sigmaos.Test", "/bin/test").unwrap())
            .unwrap();
        b
    }

    // ── Validation ────────────────────────────────────────────────────────────

    #[test]
    fn bus_name_valid() {
        assert!(validate_bus_name("org.sigmaos.Net").is_ok());
    }
    #[test]
    fn bus_name_no_dots_fails() {
        assert!(validate_bus_name("nodots").is_err());
    }
    #[test]
    fn bus_name_empty_fails() {
        assert!(validate_bus_name("").is_err());
    }
    #[test]
    fn bus_name_empty_part() {
        assert!(validate_bus_name("org..empty").is_err());
    }

    #[test]
    fn path_valid() {
        assert!(validate_object_path("/org/sigmaos/Net").is_ok());
    }
    #[test]
    fn path_root_valid() {
        assert!(validate_object_path("/").is_ok());
    }
    #[test]
    fn path_no_leading_slash() {
        assert!(validate_object_path("no_slash").is_err());
    }
    #[test]
    fn path_trailing_slash() {
        assert!(validate_object_path("/trailing/").is_err());
    }

    #[test]
    fn iface_valid() {
        assert!(validate_interface_name("org.sigmaos.Net").is_ok());
    }
    #[test]
    fn iface_one_component() {
        assert!(validate_interface_name("single").is_err());
    }

    // ── MessageBus ────────────────────────────────────────────────────────────

    #[test]
    fn register_valid_service_succeeds() {
        let mut b = MessageBus::new();
        assert!(b
            .register(BusService::new("org.sigmaos.A", "/bin/a").unwrap())
            .is_ok());
    }

    #[test]
    fn register_duplicate_fails() {
        let mut b = bus();
        let r = b.register(BusService::new("org.sigmaos.Test", "/bin/x").unwrap());
        assert!(r.is_err());
        assert!(r.unwrap_err().contains("already registered"));
    }

    #[test]
    fn lookup_existing_returns_some() {
        let b = bus();
        assert!(b.lookup("org.sigmaos.Test").is_some());
    }

    #[test]
    fn lookup_missing_returns_none() {
        let b = bus();
        assert!(b.lookup("org.sigmaos.Ghost").is_none());
    }

    #[test]
    fn activate_transitions_to_running() {
        let mut b = bus();
        b.activate("org.sigmaos.Test").unwrap();
        assert_eq!(
            b.lookup("org.sigmaos.Test").unwrap().state,
            ServiceState::Running
        );
    }

    #[test]
    fn activate_unknown_fails() {
        let mut b = bus();
        assert!(b.activate("org.sigmaos.Ghost").is_err());
    }

    #[test]
    fn send_valid_message_returns_id() {
        let mut b = bus();
        let msg = Message::method_call(
            "org.sigmaos.Test",
            "org.sigmaos.Test",
            "/org/sigmaos/Test",
            "org.sigmaos.Test",
            "Method",
        )
        .unwrap();
        assert!(b.send(msg).is_ok());
    }

    #[test]
    fn send_invalid_path_fails() {
        let mut b = bus();
        let mut msg = Message::method_call(
            "org.sigmaos.A",
            "org.sigmaos.B",
            "/valid",
            "org.sigmaos.I",
            "M",
        )
        .unwrap();
        msg.path = "no_slash".into();
        assert!(b.send(msg).is_err());
    }

    #[test]
    fn message_count_increments() {
        let mut b = bus();
        assert_eq!(b.message_count(), 0);
        let msg = Message::method_call(
            "org.sigmaos.Test",
            "org.sigmaos.Test",
            "/org/sigmaos/Test",
            "org.sigmaos.Test",
            "M",
        )
        .unwrap();
        b.send(msg.clone()).unwrap();
        assert_eq!(b.message_count(), 1);
    }

    #[test]
    fn message_ids_are_unique() {
        let m1 = Message::method_call("org.a", "org.b", "/p", "org.i", "M").unwrap();
        let m2 = Message::method_call("org.a", "org.b", "/p", "org.i", "M").unwrap();
        assert_ne!(m1.id, m2.id);
    }

    #[test]
    fn default_bus_has_expected_services() {
        let b = default_bus();
        for name in [
            "org.sigmaos.Network",
            "org.sigmaos.Audio",
            "org.sigmaos.Power",
        ] {
            assert!(b.lookup(name).is_some(), "missing: {name}");
        }
    }
}
