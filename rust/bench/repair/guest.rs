//! Minimal pure-Rust WASM 1.0 guest emitter with configurable fixed linear memory size.
//!
//! Exports `memory` (fixed `ram_mib` MiB), `_initialize`, `input_buffer`, `output_buffer`,
//! and `step(ptr, len, seq, idx)`. On `seq == 1 && idx == 0`, touches every 4 KiB page
//! across linear memory so the OS faults in all pages before repair benchmarks run.

fn push_u32(out: &mut Vec<u8>, mut value: u32) {
    loop {
        let mut byte = (value & 0x7f) as u8;
        value >>= 7;
        if value != 0 {
            byte |= 0x80;
        }
        out.push(byte);
        if value == 0 {
            break;
        }
    }
}

fn push_i32(out: &mut Vec<u8>, mut value: i32) {
    loop {
        let byte = (value & 0x7f) as u8;
        value >>= 7;
        let done = (value == 0 && (byte & 0x40) == 0) || (value == -1 && (byte & 0x40) != 0);
        out.push(if done { byte } else { byte | 0x80 });
        if done {
            break;
        }
    }
}

fn push_i64(out: &mut Vec<u8>, mut value: i64) {
    loop {
        let byte = (value & 0x7f) as u8;
        value >>= 7;
        let done = (value == 0 && (byte & 0x40) == 0) || (value == -1 && (byte & 0x40) != 0);
        out.push(if done { byte } else { byte | 0x80 });
        if done {
            break;
        }
    }
}

fn push_section(out: &mut Vec<u8>, id: u8, body: &[u8]) {
    out.push(id);
    push_u32(out, body.len() as u32);
    out.extend_from_slice(body);
}

fn push_name(out: &mut Vec<u8>, name: &str) {
    push_u32(out, name.len() as u32);
    out.extend_from_slice(name.as_bytes());
}

fn push_body(out: &mut Vec<u8>, locals: &[(u32, u8)], code: &[u8]) {
    let mut body = Vec::new();
    push_u32(&mut body, locals.len() as u32);
    for &(count, ty) in locals {
        push_u32(&mut body, count);
        body.push(ty);
    }
    body.extend_from_slice(code);
    body.push(0x0b); // end
    push_u32(out, body.len() as u32);
    out.extend_from_slice(&body);
}

pub fn build_guest_wasm(ram_mib: usize) -> Vec<u8> {
    assert!((1..=1024).contains(&ram_mib), "ram_mib must be in 1..=1024");
    let pages: u32 = (ram_mib * 16) as u32; // 64 KiB per WASM page
    let mem_bytes: i32 = (ram_mib * 1024 * 1024) as i32;
    let slot_count: i32 = (mem_bytes - 4096) / 8;

    let mut wasm = Vec::new();
    wasm.extend_from_slice(b"\0asm\x01\x00\x00\x00");

    // Type section (id = 1): 4 function signatures.
    let mut types = Vec::new();
    push_u32(&mut types, 4);
    // 0: () -> ()
    types.extend_from_slice(&[0x60, 0x00, 0x00]);
    // 1: (i32) -> (i32)
    types.extend_from_slice(&[0x60, 0x01, 0x7f, 0x01, 0x7f]);
    // 2: () -> (i32)
    types.extend_from_slice(&[0x60, 0x00, 0x01, 0x7f]);
    // 3: (i32, i32, i64, i32) -> (i32)
    types.extend_from_slice(&[0x60, 0x04, 0x7f, 0x7f, 0x7e, 0x7f, 0x01, 0x7f]);
    push_section(&mut wasm, 1, &types);

    // Function section (id = 3): map 4 funcs to types 0, 1, 2, 3.
    let funcs = [0x04, 0x00, 0x01, 0x02, 0x03];
    push_section(&mut wasm, 3, &funcs);

    // Memory section (id = 5): 1 fixed-size memory (flags = 0x01 => min and max).
    let mut mem = Vec::new();
    push_u32(&mut mem, 1);
    mem.push(0x01);
    push_u32(&mut mem, pages);
    push_u32(&mut mem, pages);
    push_section(&mut wasm, 5, &mem);

    // Export section (id = 7): memory + 4 functions.
    let mut exports = Vec::new();
    push_u32(&mut exports, 5);
    push_name(&mut exports, "memory");
    exports.extend_from_slice(&[0x02, 0x00]);
    push_name(&mut exports, "_initialize");
    exports.extend_from_slice(&[0x00, 0x00]);
    push_name(&mut exports, "input_buffer");
    exports.extend_from_slice(&[0x00, 0x01]);
    push_name(&mut exports, "output_buffer");
    exports.extend_from_slice(&[0x00, 0x02]);
    push_name(&mut exports, "step");
    exports.extend_from_slice(&[0x00, 0x03]);
    push_section(&mut wasm, 7, &exports);

    // Code section (id = 10): 4 bodies.
    let mut code = Vec::new();
    push_u32(&mut code, 4);

    // Func 0: _initialize() -> ()
    push_body(&mut code, &[], &[]);

    // Func 1: input_buffer(len: i32) -> i32
    let mut f1 = Vec::new();
    f1.extend_from_slice(&[0x20, 0x00]); // local.get 0 (len)
    f1.push(0x41);
    push_i32(&mut f1, 256);
    f1.push(0x4d); // i32.le_u
    f1.extend_from_slice(&[0x04, 0x7f]); // if (result i32)
    f1.push(0x41);
    push_i32(&mut f1, 16);
    f1.push(0x05); // else
    f1.push(0x41);
    push_i32(&mut f1, 0);
    f1.push(0x0b); // end
    push_body(&mut code, &[], &f1);

    // Func 2: output_buffer() -> i32
    let mut f2 = Vec::new();
    f2.push(0x41);
    push_i32(&mut f2, 272);
    push_body(&mut code, &[], &f2);

    // Func 3: step(ptr: i32 [0], len: i32 [1], seq: i64 [2], idx: i32 [3]) -> i32
    // Locals: 4: i32 (p), 5: i64 (sample)
    let mut f3 = Vec::new();
    // If seq == 1 && idx == 0, touch every 4 KiB page in [4096, mem_bytes).
    f3.extend_from_slice(&[0x20, 0x02]); // local.get 2 (seq)
    f3.push(0x42);
    push_i64(&mut f3, 1);
    f3.push(0x51); // i64.eq
    f3.extend_from_slice(&[0x20, 0x03]); // local.get 3 (idx)
    f3.push(0x45); // i32.eqz
    f3.push(0x71); // i32.and
    f3.extend_from_slice(&[0x04, 0x40]); // if void
    f3.push(0x41);
    push_i32(&mut f3, 4096);
    f3.extend_from_slice(&[0x21, 0x04]); // local.set 4 (p)
    f3.extend_from_slice(&[0x03, 0x40]); // loop void
    f3.extend_from_slice(&[0x20, 0x04, 0x20, 0x04]); // local.get 4; local.get 4
    f3.extend_from_slice(&[0x36, 0x02, 0x00]); // i32.store align=2 offset=0
    f3.extend_from_slice(&[0x20, 0x04]); // local.get 4
    f3.push(0x41);
    push_i32(&mut f3, 4096);
    f3.push(0x6a); // i32.add
    f3.extend_from_slice(&[0x22, 0x04]); // local.tee 4
    f3.push(0x41);
    push_i32(&mut f3, mem_bytes);
    f3.push(0x49); // i32.lt_u
    f3.extend_from_slice(&[0x0d, 0x00]); // br_if 0
    f3.push(0x0b); // end loop
    f3.push(0x0b); // end if

    // If len >= 8, read sample u64 from ptr, add to running sum at mem[0], and write into linear memory.
    f3.extend_from_slice(&[0x20, 0x01]); // local.get 1 (len)
    f3.push(0x41);
    push_i32(&mut f3, 8);
    f3.push(0x4f); // i32.ge_u
    f3.extend_from_slice(&[0x04, 0x40]); // if void
    // sample = i64.load(ptr)
    f3.extend_from_slice(&[0x20, 0x00, 0x29, 0x00, 0x00]); // local.get 0; i64.load align=0 offset=0
    f3.extend_from_slice(&[0x21, 0x05]); // local.set 5 (sample)
    // mem[0] = mem[0] + sample
    f3.extend_from_slice(&[0x41, 0x00]); // addr 0
    f3.extend_from_slice(&[0x41, 0x00, 0x29, 0x03, 0x00]); // i64.load(0)
    f3.extend_from_slice(&[0x20, 0x05]); // local.get 5 (sample)
    f3.push(0x7c); // i64.add
    f3.extend_from_slice(&[0x37, 0x03, 0x00]); // i64.store(0)
    // slot_addr = 4096 + ((((i32.wrap_i64(seq) * 100) + idx) % slot_count) * 8)
    f3.push(0x41);
    push_i32(&mut f3, 4096);
    f3.extend_from_slice(&[0x20, 0x02, 0xa7]); // local.get 2 (seq); i32.wrap_i64
    f3.push(0x41);
    push_i32(&mut f3, 100);
    f3.push(0x6c); // i32.mul
    f3.extend_from_slice(&[0x20, 0x03]); // local.get 3 (idx)
    f3.push(0x6a); // i32.add
    f3.push(0x41);
    push_i32(&mut f3, slot_count);
    f3.push(0x70); // i32.rem_u
    f3.push(0x41);
    push_i32(&mut f3, 3);
    f3.push(0x74); // i32.shl (* 8)
    f3.push(0x6a); // i32.add (+ 4096)
    f3.extend_from_slice(&[0x20, 0x05]); // local.get 5 (sample)
    f3.extend_from_slice(&[0x37, 0x03, 0x00]); // i64.store align=3 offset=0
    f3.push(0x0b); // end if

    // Copy mem[0..8] -> mem[272..280] and return 8.
    f3.push(0x41);
    push_i32(&mut f3, 272);
    f3.extend_from_slice(&[0x41, 0x00, 0x29, 0x03, 0x00]); // i64.load(0)
    f3.extend_from_slice(&[0x37, 0x03, 0x00]); // i64.store(272)
    f3.push(0x41);
    push_i32(&mut f3, 8);
    push_body(&mut code, &[(1, 0x7f), (1, 0x7e)], &f3);

    push_section(&mut wasm, 10, &code);
    wasm
}
