use monsterxt::Program;
use std::{fs, path::Path, process::Command};
use wasmtime::Result;

fn compile_reactor() -> Result<Vec<u8>> {
    let dir = tempfile::tempdir()?;
    let wasm = dir.path().join("step.wasm");
    let build = Path::new(env!("CARGO_MANIFEST_DIR")).join("../wasm/build.sh");
    let status = Command::new(build).arg(&wasm).status()?;
    assert!(status.success(), "failed to build the C reactor");
    Ok(fs::read(wasm)?)
}

#[test]
fn replicas_agree_and_a_fresh_target_resumes_from_donor_memory() -> Result<()> {
    let wasm = compile_reactor()?;
    let program = Program::compile(&wasm)?;
    let mut donor = program.instantiate(None)?;
    let mut peer = program.instantiate(None)?;
    let initial_hash = donor.memory_hash();
    assert_eq!(peer.memory_hash(), initial_hash);

    // Cross a full turn of the ring and exercise unsigned wraparound.
    let inputs = [
        u64::MAX,
        10,
        7,
        (1u64 << 53) + 3,
        21,
        28,
        35,
        42,
        49,
        56,
        63,
        70,
        77,
        (1u64 << 54) + 5,
        91,
        98,
        105,
        112,
        119,
        126,
        133,
        140,
    ];
    let expected = |i: usize| {
        inputs[i.saturating_sub(7)..=i]
            .iter()
            .copied()
            .fold(0u64, u64::wrapping_add)
            .to_le_bytes()
    };
    let split = 11;
    for (i, &sample) in inputs[..split].iter().enumerate() {
        assert_eq!(
            donor.step(&sample.to_le_bytes(), i as u64 + 1, 0)?,
            expected(i)
        );
        assert_eq!(
            peer.step(&sample.to_le_bytes(), i as u64 + 1, 0)?,
            expected(i)
        );
        assert_eq!(donor.memory_hash(), peer.memory_hash());
    }

    let image = donor.snapshot();
    assert_eq!(image.memory.len(), 2 * 65536);
    assert_ne!(donor.memory_hash(), initial_hash);
    // Compile the recipient separately. Only the artifact and snapshot are shared.
    let target_program = Program::compile(&wasm)?;
    let mut target = target_program.instantiate(Some(&image))?;
    assert_eq!(target.memory_hash(), donor.memory_hash());
    let mut unseeded = target_program.instantiate(None)?;
    assert_ne!(
        unseeded.step(&inputs[split].to_le_bytes(), 1, 0)?,
        expected(split)
    );

    for (i, &sample) in inputs.iter().enumerate().skip(split) {
        for replica in [&mut donor, &mut peer, &mut target] {
            assert_eq!(
                replica.step(&sample.to_le_bytes(), i as u64 + 1, 0)?,
                expected(i)
            );
        }
        assert_eq!(peer.memory_hash(), donor.memory_hash());
        assert_eq!(target.memory_hash(), donor.memory_hash());
    }
    Ok(())
}

#[test]
fn results_preserve_uint64_values_and_own_their_bytes() -> Result<()> {
    let program = Program::compile(&compile_reactor()?)?;
    let mut reactor = program.instantiate(None)?;
    let first = reactor.step(&(u64::MAX - 1).to_le_bytes(), 1, 0)?;
    assert_eq!(first, (u64::MAX - 1).to_le_bytes());
    assert_eq!(reactor.step(&5u64.to_le_bytes(), 1, 1)?, 3u64.to_le_bytes());
    assert_eq!(first, (u64::MAX - 1).to_le_bytes());
    assert_eq!(reactor.step(&[], (1_u64 << 53) + 1, 0)?, 3u64.to_le_bytes());
    assert_eq!(reactor.step(&[], 1, 0)?, 0u64.to_le_bytes());
    assert!(reactor.step(&[0; 9], 3, 0).is_err());
    Ok(())
}

#[test]
fn restore_requires_the_same_module_and_a_complete_image() -> Result<()> {
    let program = Program::compile(&compile_reactor()?)?;
    let fresh = program.instantiate(None)?;
    let mut image = fresh.snapshot();
    // Even an unused byte at the far end of RAM is copied and hashed.
    *image.memory.last_mut().unwrap() ^= 1;
    let restored = program.instantiate(Some(&image))?;
    assert_eq!(restored.snapshot().memory, image.memory);
    assert_ne!(restored.memory_hash(), fresh.memory_hash());

    image.module_hash[0] ^= 1;
    assert!(program.instantiate(Some(&image)).is_err());
    image.module_hash[0] ^= 1;
    image.memory.pop();
    assert!(program.instantiate(Some(&image)).is_err());
    image.memory.extend([0, 0]);
    assert!(program.instantiate(Some(&image)).is_err());
    Ok(())
}

#[test]
fn checkpoint_hashes_use_canonical_xxh3_128_bytes() -> Result<()> {
    let wasm = compile_reactor()?;
    let program = Program::compile(&wasm)?;
    let mut image = program.instantiate(None)?.snapshot();
    assert_eq!(
        image.module_hash,
        xxhash_rust::xxh3::xxh3_128(&wasm).to_be_bytes()
    );

    // The Node xxhash-addon digest of 128 KiB of zeros ending in 0x01.
    image.memory.fill(0);
    *image.memory.last_mut().unwrap() = 1;
    let restored = program.instantiate(Some(&image))?;
    assert_eq!(
        restored.memory_hash(),
        0x3157_b021_be55_7679_1fd7_8a49_012a_511b_u128.to_be_bytes()
    );
    Ok(())
}
