//! Standbys: a warm snapshot restored ahead of the create that takes it.
//!
//! A warm create spends most of its time on work that does not depend on
//! who is creating: an address block and the tap named after it, the jail
//! with the snapshot linked and its disk cloned into it, the VMM spawned
//! into its cgroup and the snapshot loaded, and the firewall rules that hold
//! whatever the policy. A standby is all of that done behind the previous
//! create, with the guest left paused before it has run an instruction. The
//! create that takes it renames the jail to its own sandbox's, gives the VM
//! its policy's limits, rules and key, and resumes it.
//!
//! Nothing of one sandbox reaches another. A standby is made for no one and
//! carries no policy: its rules drop, return, translate or count, so its tap
//! has every packet dropped until the create that takes it binds its own. It
//! is taken once, and one never taken is torn down whole, its rules, address
//! block and uid going back like any sandbox's.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

use burrow_net::ipam::Lease;
use burrow_vmm::Vm;

/// How long a standby waits to be taken before it is torn down, giving
/// back the memory its VMM holds.
pub const IDLE: Duration = Duration::from_secs(600);

/// How long after the create it follows a standby is made.
pub const SETTLE: Duration = Duration::from_secs(1);

/// The most standbys a node keeps, across every warm snapshot.
/// `BURROWD_STANDBY_MAX` overrides it.
pub const MAX: usize = 4;

/// The most standbys one warm snapshot keeps ready.
/// `BURROWD_STANDBY_DEPTH` overrides it.
pub const DEPTH: usize = 1;

fn env_usize(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|value| value.trim().parse().ok())
        .unwrap_or(default)
}

/// [`MAX`], or what the environment sets it to.
pub fn max() -> usize {
    static SET: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *SET.get_or_init(|| env_usize("BURROWD_STANDBY_MAX", MAX))
}

/// The CPU a standby charges the node while it waits, paused. 0, the
/// default, charges its vCPUs whole, as a sandbox with no reservation.
/// `BURROWD_STANDBY_RESERVED_CPUS` sets it.
pub fn reserved_cpus() -> f64 {
    static SET: std::sync::OnceLock<f64> = std::sync::OnceLock::new();
    *SET.get_or_init(|| {
        std::env::var("BURROWD_STANDBY_RESERVED_CPUS")
            .ok()
            .and_then(|value| value.trim().parse().ok())
            .filter(|cpus: &f64| *cpus >= 0.0)
            .unwrap_or(0.0)
    })
}

/// [`DEPTH`], or what the environment sets it to.
pub fn depth() -> usize {
    static SET: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *SET.get_or_init(|| env_usize("BURROWD_STANDBY_DEPTH", DEPTH).max(1))
}

/// Memory a node keeps available beside its standbys, in MiB. A node with
/// less tears its standbys down, and one that would have less makes none.
pub const MEMORY_FLOOR_MIB: u64 = 1024;

/// The prefix of a standby's id, which no sandbox's has.
pub const PREFIX: &str = "standby-";

/// A warm snapshot restored and paused, waiting for a create.
pub struct Standby {
    pub id: String,
    pub lease: Lease,
    pub tap: String,
    pub workdir: PathBuf,
    pub vm: Vm,
    /// The inode of the snapshot's memory file it restored, which the
    /// snapshot must still have for a create of it to take this.
    pub memory: u64,
    /// Whether it records its first moments for the snapshot's plan.
    pub is_learning: bool,
    /// Its slot under the node's caps and its CPU charge, given back with it.
    pub _slot: crate::slots::Slot,
    pub _cpu: crate::sandbox::CpuAdmitted,
}

/// The standbys a node keeps, by the warm snapshot directory each restored.
#[derive(Default)]
pub struct Standbys {
    ready: std::sync::Mutex<HashMap<PathBuf, Vec<Standby>>>,
    making: std::sync::Mutex<HashMap<PathBuf, usize>>,
}

impl Standbys {
    /// Claims the making of a standby of the snapshot in `dir`, when it has
    /// fewer than [`depth`] ready or on the way and the node has room.
    pub fn claim(&self, dir: &Path) -> bool {
        let ready = self.ready.lock().unwrap();
        let mut making = self.making.lock().unwrap();
        let here = ready.get(dir).map_or(0, Vec::len) + making.get(dir).copied().unwrap_or(0);
        let total = ready.values().map(Vec::len).sum::<usize>() + making.values().sum::<usize>();
        if here >= depth() || total >= max() {
            return false;
        }
        *making.entry(dir.to_path_buf()).or_default() += 1;
        true
    }

    /// Ends a claim, keeping `made` when there is one.
    pub fn made(&self, dir: &Path, made: Option<Standby>) {
        let mut ready = self.ready.lock().unwrap();
        {
            let mut making = self.making.lock().unwrap();
            if let Some(count) = making.get_mut(dir) {
                *count = count.saturating_sub(1);
                if *count == 0 {
                    making.remove(dir);
                }
            }
        }
        if let Some(standby) = made {
            ready.entry(dir.to_path_buf()).or_default().push(standby);
        }
    }

    /// Takes the oldest standby of the snapshot in `dir`.
    pub fn take(&self, dir: &Path) -> Option<Standby> {
        let mut ready = self.ready.lock().unwrap();
        let queue = ready.get_mut(dir)?;
        let standby = (!queue.is_empty()).then(|| queue.remove(0));
        if queue.is_empty() {
            ready.remove(dir);
        }
        standby
    }

    /// Takes the standby `id` if it is still waiting.
    pub fn expire(&self, id: &str) -> Option<Standby> {
        let mut ready = self.ready.lock().unwrap();
        let (dir, at) = ready.iter().find_map(|(dir, queue)| {
            queue
                .iter()
                .position(|standby| standby.id == id)
                .map(|at| (dir.clone(), at))
        })?;
        let queue = ready.get_mut(&dir)?;
        let standby = queue.remove(at);
        if queue.is_empty() {
            ready.remove(&dir);
        }
        Some(standby)
    }

    /// Takes every standby, for a node stopping.
    pub fn drain(&self) -> Vec<Standby> {
        self.ready
            .lock()
            .unwrap()
            .drain()
            .flat_map(|(_, queue)| queue)
            .collect()
    }
}
