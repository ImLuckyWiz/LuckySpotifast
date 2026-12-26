//! Linux-only lock-free shared-memory PCM ring and lease-based ephemeral mute
//! for external consumers (e.g. GTA VI custom radio mod).
//!
//! Captures post-EQ, pre-volume 44.1 kHz stereo `f32` audio from `AudioTap`.
//! Writing into the ring is allocation-free, lock-free, and syscall-free so
//! it is safe to invoke on PipeWire's realtime callback thread.

use std::fs::{File, OpenOptions};
use std::io;
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use memmap2::MmapMut;

pub const MAGIC: [u8; 8] = *b"LSFPCM01";
pub const VERSION: u32 = 1;
pub const SAMPLE_RATE: u32 = 44_100;
pub const CHANNELS: u32 = 2;
pub const CAPACITY_FRAMES: usize = 32_768; // ~743 ms at 44.1 kHz, power of 2
pub const HEADER_SIZE: usize = 64;
pub const TOTAL_SIZE: usize = HEADER_SIZE + CAPACITY_FRAMES * (CHANNELS as usize) * 4;

const OFF_MAGIC: usize = 0x00;
const OFF_VERSION: usize = 0x08;
const OFF_SAMPLE_RATE: usize = 0x0C;
const OFF_CHANNELS: usize = 0x10;
const OFF_CAPACITY_FRAMES: usize = 0x14;
const OFF_PID: usize = 0x18;
const OFF_RESERVED: usize = 0x1C;
const OFF_WRITE_FRAME: usize = 0x20;
const OFF_GENERATION: usize = 0x28;

struct MuteLease {
    until_ms: AtomicU64,
}

impl MuteLease {
    const fn new() -> Self {
        Self {
            until_ms: AtomicU64::new(0),
        }
    }

    fn set(&self, muted: bool, lease_ms: u64) {
        if muted {
            let lease = lease_ms.clamp(500, 10_000);
            self.until_ms
                .store(now_mono_ms().saturating_add(lease), Ordering::Release);
        } else {
            self.until_ms.store(0, Ordering::Release);
        }
    }

    fn clear(&self) {
        self.until_ms.store(0, Ordering::Release);
    }

    fn is_muted(&self) -> bool {
        let until = self.until_ms.load(Ordering::Acquire);
        until != 0 && now_mono_ms() < until
    }
}

static MONO_EPOCH: OnceLock<Instant> = OnceLock::new();
static MUTE_LEASE: MuteLease = MuteLease::new();

fn now_mono_ms() -> u64 {
    // +1 so 0 is strictly reserved for "unmuted".
    MONO_EPOCH.get_or_init(Instant::now).elapsed().as_millis() as u64 + 1
}

/// Sets or refreshes the ephemeral local speaker mute lease (clamped to 500..=10_000 ms),
/// or clears it immediately when `muted` is false.
pub fn set_mute_lease(muted: bool, lease_ms: u64) {
    MUTE_LEASE.set(muted, lease_ms);
}

/// Immediately clears any active speaker mute lease.
pub fn clear_mute() {
    MUTE_LEASE.clear();
}

/// Returns true while a valid speaker mute lease is active.
pub fn is_muted() -> bool {
    MUTE_LEASE.is_muted()
}

/// Default path for the shared-memory ring (`$XDG_RUNTIME_DIR/luckyspotifast-pcm.shm`
/// or `/tmp/luckyspotifast-pcm-<uid>.shm`).
pub fn default_path() -> PathBuf {
    if let Ok(dir) = std::env::var("XDG_RUNTIME_DIR")
        && !dir.is_empty()
    {
        return PathBuf::from(dir).join("luckyspotifast-pcm.shm");
    }
    let uid = unsafe { libc::geteuid() };
    PathBuf::from(format!("/tmp/luckyspotifast-pcm-{uid}.shm"))
}

/// Single-producer, single-consumer lock-free shared-memory stereo `f32` ring.
pub struct Ring {
    map: MmapMut,
    _file: File,
    path: PathBuf,
}

// SAFETY: Header counters (`write_frame`, `generation`) are atomic and frames tolerate
// single-producer / best-effort consumer reads across threads and processes.
unsafe impl Send for Ring {}
unsafe impl Sync for Ring {}

impl Ring {
    /// Creates (or truncates) the backing SHM file at `path` with mode `0600` and maps it.
    pub fn create(path: PathBuf) -> io::Result<Self> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .mode(0o600)
            .open(&path)?;
        file.set_len(TOTAL_SIZE as u64)?;
        // SAFETY: `file` was just created/sized by this process to `TOTAL_SIZE`.
        let mut map = unsafe { MmapMut::map_mut(&file)? };
        map[..HEADER_SIZE].fill(0);
        map[OFF_MAGIC..OFF_MAGIC + 8].copy_from_slice(&MAGIC);
        map[OFF_VERSION..OFF_VERSION + 4].copy_from_slice(&VERSION.to_le_bytes());
        map[OFF_SAMPLE_RATE..OFF_SAMPLE_RATE + 4].copy_from_slice(&SAMPLE_RATE.to_le_bytes());
        map[OFF_CHANNELS..OFF_CHANNELS + 4].copy_from_slice(&CHANNELS.to_le_bytes());
        map[OFF_CAPACITY_FRAMES..OFF_CAPACITY_FRAMES + 4]
            .copy_from_slice(&(CAPACITY_FRAMES as u32).to_le_bytes());
        map[OFF_PID..OFF_PID + 4].copy_from_slice(&std::process::id().to_le_bytes());
        map[OFF_RESERVED..OFF_RESERVED + 4].copy_from_slice(&0u32.to_le_bytes());

        let ring = Self {
            map,
            _file: file,
            path,
        };
        ring.write_frame().store(0, Ordering::Release);
        ring.generation().store(0, Ordering::Release);
        Ok(ring)
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    fn write_frame(&self) -> &AtomicU64 {
        // SAFETY: `map` is page-aligned and `OFF_WRITE_FRAME` (0x20) is 8-byte aligned.
        unsafe { &*(self.map.as_ptr().add(OFF_WRITE_FRAME) as *const AtomicU64) }
    }

    fn generation(&self) -> &AtomicU64 {
        // SAFETY: `map` is page-aligned and `OFF_GENERATION` (0x28) is 8-byte aligned.
        unsafe { &*(self.map.as_ptr().add(OFF_GENERATION) as *const AtomicU64) }
    }

    fn floats_mut(&self) -> *mut f32 {
        // SAFETY: `HEADER_SIZE` (64) is 4-byte aligned and mapping holds `CAPACITY_FRAMES * 2` floats.
        unsafe { self.map.as_ptr().add(HEADER_SIZE) as *mut f32 }
    }

    /// Pushes interleaved stereo `f64` samples scaled by `gain` into the SHM ring.
    /// Zero heap allocations, zero locks, zero syscalls.
    pub fn push_f64(&self, interleaved: &[f64], gain: f32) {
        let (frames, _) = interleaved.as_chunks::<2>();
        if frames.is_empty() {
            return;
        }
        let base = self.floats_mut();
        let mut total = self.write_frame().load(Ordering::Relaxed);
        let mask = CAPACITY_FRAMES - 1;
        for frame in frames {
            let slot = ((total as usize) & mask) * 2;
            // SAFETY: `slot` and `slot + 1` are inside the `CAPACITY_FRAMES * 2` float region.
            unsafe {
                *base.add(slot) = frame[0] as f32 * gain;
                *base.add(slot + 1) = frame[1] as f32 * gain;
            }
            total = total.wrapping_add(1);
        }
        self.write_frame().store(total, Ordering::Release);
    }

    /// Increments the generation counter so readers flush buffered audio on seek or track reset.
    pub fn bump_generation(&self) {
        self.generation().fetch_add(1, Ordering::Release);
    }
}

impl Drop for Ring {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn header_layout_push_wraparound_generation_and_drop_unlink() {
        let path = std::env::temp_dir().join(format!("lsf-radio-pcm-test-{}.shm", std::process::id()));
        let _ = std::fs::remove_file(&path);
        {
            let ring = Ring::create(path.clone()).unwrap();
            assert!(path.exists());
            let bytes = std::fs::read(&path).unwrap();
            assert_eq!(bytes.len(), TOTAL_SIZE);
            assert_eq!(&bytes[OFF_MAGIC..OFF_MAGIC + 8], &MAGIC);
            assert_eq!(
                u32::from_le_bytes(bytes[OFF_VERSION..OFF_VERSION + 4].try_into().unwrap()),
                VERSION
            );
            assert_eq!(
                u32::from_le_bytes(
                    bytes[OFF_SAMPLE_RATE..OFF_SAMPLE_RATE + 4]
                        .try_into()
                        .unwrap()
                ),
                SAMPLE_RATE
            );
            assert_eq!(
                u32::from_le_bytes(bytes[OFF_CHANNELS..OFF_CHANNELS + 4].try_into().unwrap()),
                CHANNELS
            );
            assert_eq!(
                u32::from_le_bytes(
                    bytes[OFF_CAPACITY_FRAMES..OFF_CAPACITY_FRAMES + 4]
                        .try_into()
                        .unwrap()
                ),
                CAPACITY_FRAMES as u32
            );
            assert_eq!(
                u32::from_le_bytes(bytes[OFF_PID..OFF_PID + 4].try_into().unwrap()),
                std::process::id()
            );

            ring.push_f64(&[0.25, -0.25, 0.5, -0.5], 2.0);
            assert_eq!(ring.write_frame().load(Ordering::Acquire), 2);
            let floats = ring.floats_mut();
            unsafe {
                assert_eq!(*floats.add(0), 0.5);
                assert_eq!(*floats.add(1), -0.5);
                assert_eq!(*floats.add(2), 1.0);
                assert_eq!(*floats.add(3), -1.0);
            }

            ring.bump_generation();
            assert_eq!(ring.generation().load(Ordering::Acquire), 1);

            // Push past capacity to exercise wraparound masking cleanly.
            let extra = vec![0.125f64; (CAPACITY_FRAMES + 5) * 2];
            ring.push_f64(&extra, 1.0);
            assert_eq!(
                ring.write_frame().load(Ordering::Acquire),
                (2 + CAPACITY_FRAMES + 5) as u64
            );
        }
        assert!(!path.exists(), "Drop must unlink SHM backing file");
    }

    #[test]
    fn mute_lease_sets_clears_and_expires() {
        let lease = MuteLease::new();
        assert!(!lease.is_muted());

        lease.set(true, 1000);
        assert!(lease.is_muted());

        lease.set(false, 5000);
        assert!(!lease.is_muted());

        // Minimum clamp is 500 ms.
        lease.set(true, 1);
        assert!(lease.is_muted());
        std::thread::sleep(Duration::from_millis(550));
        assert!(!lease.is_muted());
        lease.clear();
    }
}
