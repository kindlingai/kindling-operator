//! Host facts the agent reads itself, with no external command and no extra privilege: the store
//! filesystem, NIC link speeds and RDMA device ports (`/proc`, `/sys`, `/dev`).

use serde_json::{Value, json};
use std::fs;
use std::path::Path;

/// `{path, totalBytes, fsType?}` of the filesystem holding `path`; `None` when `statvfs` fails.
/// Free space is `live.diskFreeBytes`; it moves, this does not.
pub fn disk(path: &Path) -> Option<Value> {
    let st = nix::sys::statvfs::statvfs(path).ok()?;
    let total = (st.fragment_size() as u128 * st.blocks() as u128).min(u64::MAX as u128) as u64;
    let mut d = json!({"path": path.to_string_lossy(), "totalBytes": total});
    let fs = fs::read_to_string("/proc/self/mountinfo")
        .ok()
        .and_then(|m| fs_type(&m, path));
    if let Some(t) = fs {
        d["fsType"] = t.into();
    }
    Some(d)
}

/// Filesystem type of the deepest mount point that is a prefix of `path`, from
/// `/proc/self/mountinfo` text. Of stacked mounts on one point the last one is visible.
fn fs_type(mountinfo: &str, path: &Path) -> Option<String> {
    let mut best: Option<(usize, &str)> = None;
    for line in mountinfo.lines() {
        let Some((head, tail)) = line.split_once(" - ") else {
            continue;
        };
        let (Some(mount), Some(fs)) = (head.split(' ').nth(4), tail.split(' ').next()) else {
            continue;
        };
        let mount = unescape(mount);
        let mount = Path::new(&mount);
        if path.starts_with(mount) {
            let depth = mount.components().count();
            if best.is_none_or(|(d, _)| depth >= d) {
                best = Some((depth, fs));
            }
        }
    }
    best.map(|(_, fs)| fs.to_owned())
}

/// mountinfo escapes space, tab, newline and backslash as `\NNN` octal.
fn unescape(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        let octal = (b[i] == b'\\' && i + 4 <= b.len())
            .then(|| std::str::from_utf8(&b[i + 1..i + 4]).ok())
            .flatten()
            .filter(|o| o.bytes().all(|c| (b'0'..=b'7').contains(&c)))
            .and_then(|o| u8::from_str_radix(o, 8).ok());
        match octal {
            Some(c) => {
                out.push(c);
                i += 4;
            }
            None => {
                out.push(b[i]);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Link speed from `<sys>/class/net/<iface>/speed`; `None` for virtual or down links
/// (the kernel reports -1 or refuses the read).
pub fn speed_mbps(sys: &Path, iface: &str) -> Option<u64> {
    let raw = fs::read_to_string(sys.join("class/net").join(iface).join("speed")).ok()?;
    raw.trim()
        .parse::<i64>()
        .ok()
        .filter(|s| *s > 0)
        .map(|s| s as u64)
}

fn read(p: &Path) -> Option<String> {
    fs::read_to_string(p).ok().map(|s| s.trim().to_owned())
}

/// Every `<sys>/class/infiniband` device with its ports: `{name, ports: [{port, state?,
/// linkLayer?, rateMbps?}]}`, sorted by name and port. `state` is the kernel word (`ACTIVE`,
/// `DOWN`, ...), so a device that is present but not usable shows up as such.
pub fn rdma_devices(sys: &Path) -> Vec<Value> {
    let Ok(dir) = fs::read_dir(sys.join("class/infiniband")) else {
        return Vec::new();
    };
    let mut names: Vec<String> = dir
        .flatten()
        .filter_map(|e| e.file_name().into_string().ok())
        .collect();
    names.sort_unstable();
    names
        .into_iter()
        .map(|name| {
            let ports = rdma_ports(&sys.join("class/infiniband").join(&name).join("ports"));
            json!({"name": name, "ports": ports})
        })
        .collect()
}

fn rdma_ports(dir: &Path) -> Vec<Value> {
    let Ok(entries) = fs::read_dir(dir) else {
        return Vec::new();
    };
    let mut nums: Vec<u32> = entries
        .flatten()
        .filter_map(|e| e.file_name().to_str()?.parse().ok())
        .collect();
    nums.sort_unstable();
    nums.into_iter()
        .map(|n| {
            let p = dir.join(n.to_string());
            let mut v = json!({"port": n});
            // "4: ACTIVE"
            if let Some(s) = read(&p.join("state")) {
                v["state"] = s
                    .split_once(':')
                    .map_or(s.as_str(), |(_, w)| w)
                    .trim()
                    .into();
            }
            if let Some(l) = read(&p.join("link_layer")) {
                v["linkLayer"] = l.into();
            }
            // "100 Gb/sec (4X EDR)"
            let rate = read(&p.join("rate"))
                .and_then(|r| r.split_whitespace().next()?.parse::<f64>().ok())
                .filter(|g| *g > 0.0);
            if let Some(g) = rate {
                v["rateMbps"] = ((g * 1000.0).round() as u64).into();
            }
            v
        })
        .collect()
}

/// Whether the RDMA userspace verbs device nodes (`<dev>/infiniband/uverbs*`) are visible.
pub fn rdma_uverbs(dev: &Path) -> bool {
    fs::read_dir(dev.join("infiniband")).is_ok_and(|d| {
        d.flatten()
            .any(|e| e.file_name().to_string_lossy().starts_with("uverbs"))
    })
}

#[cfg(test)]
pub mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// Fresh empty directory under the system temp dir.
    pub fn temp(label: &str) -> std::path::PathBuf {
        static N: AtomicUsize = AtomicUsize::new(0);
        let d = std::env::temp_dir().join(format!(
            "kindling-agent-{label}-{}-{}",
            std::process::id(),
            N.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&d);
        fs::create_dir_all(&d).unwrap();
        d
    }

    pub fn put(root: &Path, rel: &str, body: &str) {
        let p = root.join(rel);
        fs::create_dir_all(p.parent().unwrap()).unwrap();
        fs::write(p, body).unwrap();
    }

    const MOUNTINFO: &str = "\
22 1 8:1 / / rw,relatime shared:1 - ext4 /dev/sda1 rw
40 22 0:35 / /store rw,relatime shared:5 - xfs /dev/nvme0n1p2 rw
41 40 0:36 / /store/hot rw - tmpfs tmpfs rw
42 22 0:37 / /mnt/my\\040disk rw - btrfs /dev/sdb rw
43 22 0:38 / /store2 rw - zfs tank rw
garbage line
";

    #[test]
    fn fs_type_picks_the_deepest_mount_by_component() {
        let t = |p: &str| fs_type(MOUNTINFO, Path::new(p));
        assert_eq!(t("/store/models/x").as_deref(), Some("xfs"));
        assert_eq!(t("/store").as_deref(), Some("xfs"));
        assert_eq!(t("/store/hot/a").as_deref(), Some("tmpfs"));
        // `/store2` is not under `/store`.
        assert_eq!(t("/store2/a").as_deref(), Some("zfs"));
        assert_eq!(t("/var/lib").as_deref(), Some("ext4"));
        assert_eq!(t("/mnt/my disk/x").as_deref(), Some("btrfs"));
        assert_eq!(fs_type("", Path::new("/store")), None);
    }

    #[test]
    fn disk_reports_total_and_path() {
        let d = temp("disk");
        let v = disk(&d).unwrap();
        assert!(v["totalBytes"].as_u64().unwrap() > 0);
        assert_eq!(v["path"].as_str().unwrap(), d.to_string_lossy());
        assert!(disk(&d.join("missing")).is_none());
    }

    #[test]
    fn speed_is_absent_for_unknown_links() {
        let sys = temp("speed");
        put(&sys, "class/net/eth0/speed", "25000\n");
        put(&sys, "class/net/eth1/speed", "-1\n");
        put(&sys, "class/net/eth2/speed", "garbage");
        assert_eq!(speed_mbps(&sys, "eth0"), Some(25000));
        assert_eq!(speed_mbps(&sys, "eth1"), None);
        assert_eq!(speed_mbps(&sys, "eth2"), None);
        assert_eq!(speed_mbps(&sys, "lo"), None);
    }

    #[test]
    fn rdma_ports_report_state_layer_and_rate() {
        let sys = temp("rdma");
        assert!(rdma_devices(&sys).is_empty());
        put(&sys, "class/infiniband/mlx5_1/ports/1/state", "1: DOWN\n");
        put(&sys, "class/infiniband/mlx5_0/ports/2/state", "4: ACTIVE\n");
        put(
            &sys,
            "class/infiniband/mlx5_0/ports/2/link_layer",
            "Ethernet\n",
        );
        put(
            &sys,
            "class/infiniband/mlx5_0/ports/2/rate",
            "100 Gb/sec (4X EDR)\n",
        );
        put(
            &sys,
            "class/infiniband/mlx5_0/ports/10/rate",
            "2.5 Gb/sec (1X SDR)\n",
        );
        assert_eq!(
            rdma_devices(&sys),
            vec![
                json!({"name": "mlx5_0", "ports": [
                    {"port": 2, "state": "ACTIVE", "linkLayer": "Ethernet", "rateMbps": 100000},
                    {"port": 10, "rateMbps": 2500},
                ]}),
                json!({"name": "mlx5_1", "ports": [{"port": 1, "state": "DOWN"}]}),
            ]
        );
    }

    #[test]
    fn uverbs_needs_a_verbs_node() {
        let dev = temp("uverbs");
        assert!(!rdma_uverbs(&dev));
        put(&dev, "infiniband/rdma_cm", "");
        assert!(!rdma_uverbs(&dev));
        put(&dev, "infiniband/uverbs0", "");
        assert!(rdma_uverbs(&dev));
    }
}
