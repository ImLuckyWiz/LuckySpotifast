#![cfg(target_os = "linux")]

use std::sync::Arc;
use std::time::Duration;

use spotifast::radio_pcm::{
    CAPACITY_FRAMES, CHANNELS, MAGIC, Ring, SAMPLE_RATE, TOTAL_SIZE, VERSION, clear_mute,
    is_muted, set_mute_lease,
};
use spotifast::vis::AudioTap;

fn u32_le(bytes: &[u8], off: usize) -> u32 {
    u32::from_le_bytes(bytes[off..off + 4].try_into().unwrap())
}

fn u64_le(bytes: &[u8], off: usize) -> u64 {
    u64::from_le_bytes(bytes[off..off + 8].try_into().unwrap())
}

fn f32_le(bytes: &[u8], off: usize) -> f32 {
    f32::from_le_bytes(bytes[off..off + 4].try_into().unwrap())
}

#[test]
fn shm_ring_tap_and_generation_work_end_to_end() {
    let path = std::env::temp_dir().join(format!("lsf-it-pcm-{}.shm", std::process::id()));
    let _ = std::fs::remove_file(&path);
    {
        let ring = Arc::new(Ring::create(path.clone()).unwrap());
        let tap = AudioTap::new();
        tap.set_radio_shm(Some(Arc::clone(&ring)));

        tap.push(&[0.25, -0.25], 2.0);
        tap.try_push(&[0.5, -0.5], 1.0);
        tap.try_clear();
        tap.clear();

        let bytes = std::fs::read(&path).unwrap();
        assert_eq!(bytes.len(), TOTAL_SIZE);
        assert_eq!(&bytes[0..8], &MAGIC);
        assert_eq!(u32_le(&bytes, 0x08), VERSION);
        assert_eq!(u32_le(&bytes, 0x0C), SAMPLE_RATE);
        assert_eq!(u32_le(&bytes, 0x10), CHANNELS);
        assert_eq!(u32_le(&bytes, 0x14), CAPACITY_FRAMES as u32);
        assert_eq!(u32_le(&bytes, 0x18), std::process::id());
        assert_eq!(u64_le(&bytes, 0x20), 2);
        assert_eq!(u64_le(&bytes, 0x28), 2);
        assert_eq!(f32_le(&bytes, 0x40), 0.5);
        assert_eq!(f32_le(&bytes, 0x44), -0.5);
        assert_eq!(f32_le(&bytes, 0x48), 0.5);
        assert_eq!(f32_le(&bytes, 0x4C), -0.5);

        // Exercise wraparound across CAPACITY_FRAMES boundary.
        let extra = vec![0.125f64; (CAPACITY_FRAMES + 4) * 2];
        ring.push_f64(&extra, 1.0);
        let after = std::fs::read(&path).unwrap();
        assert_eq!(u64_le(&after, 0x20), (2 + CAPACITY_FRAMES + 4) as u64);

        tap.set_radio_shm(None);
    }
    assert!(!path.exists(), "Drop must unlink SHM file");
}

#[test]
fn mute_lease_sets_clears_and_auto_expires() {
    clear_mute();
    assert!(!is_muted());

    set_mute_lease(true, 1000);
    assert!(is_muted());

    set_mute_lease(false, 5000);
    assert!(!is_muted());

    // Minimum clamp is 500 ms.
    set_mute_lease(true, 1);
    assert!(is_muted());
    std::thread::sleep(Duration::from_millis(550));
    assert!(!is_muted());
    clear_mute();
}
