//! Bit-exact sample codecs (`GorillaDoD` timestamps, `GorillaXor` values) and LEB128 varints.

use crate::error::{corrupt, Result};
use crate::format::{CODEC_GORILLA, CODEC_VM_DECIMAL};
use crate::model::{ExpBuckets, EXP_SCALE_MAX, EXP_SCALE_MIN};

/// MSB-first bit writer.
#[derive(Default)]
pub struct BitWriter {
    buf: Vec<u8>,
    acc: u128,
    acc_len: u32,
}

impl BitWriter {
    /// Write the low `n` (<= 64) bits of `v`, most significant first.
    pub fn write_bits(&mut self, v: u64, n: u32) {
        debug_assert!(n <= 64);
        if n == 0 {
            return;
        }
        let v = if n == 64 { v } else { v & ((1u64 << n) - 1) };
        self.acc = (self.acc << n) | v as u128;
        self.acc_len += n;
        while self.acc_len >= 8 {
            self.acc_len -= 8;
            self.buf.push((self.acc >> self.acc_len) as u8);
        }
        self.acc &= (1u128 << self.acc_len) - 1;
    }

    pub fn write_bit(&mut self, b: bool) {
        self.write_bits(b as u64, 1);
    }

    pub fn finish(mut self) -> Vec<u8> {
        if self.acc_len > 0 {
            self.buf.push((self.acc << (8 - self.acc_len)) as u8);
        }
        self.buf
    }
}

/// MSB-first bit reader.
pub struct BitReader<'a> {
    data: &'a [u8],
    pos: usize,
}

impl<'a> BitReader<'a> {
    pub fn new(data: &'a [u8]) -> Self {
        Self { data, pos: 0 }
    }

    pub fn read_bits(&mut self, n: u32) -> Result<u64> {
        let mut v = 0u64;
        let mut left = n;
        while left > 0 {
            let Some(&byte) = self.data.get(self.pos / 8) else {
                return corrupt("bitstream truncated");
            };
            let avail = 8 - (self.pos % 8) as u32;
            let take = avail.min(left);
            let bits = (byte as u64 >> (avail - take)) & ((1 << take) - 1);
            v = (v << take) | bits;
            self.pos += take as usize;
            left -= take;
        }
        Ok(v)
    }

    pub fn read_bit(&mut self) -> Result<bool> {
        Ok(self.read_bits(1)? == 1)
    }
}

fn sign_extend(v: u64, bits: u32) -> i128 {
    let shift = 64 - bits;
    (((v << shift) as i64) >> shift) as i128
}

/// Nanosecond-aware delta-of-delta timestamp encoding.
pub fn encode_timestamps(ts: &[i64]) -> Vec<u8> {
    let mut w = BitWriter::default();
    let Some(&first) = ts.first() else {
        return Vec::new();
    };
    w.write_bits(first as u64, 64);
    if ts.len() < 2 {
        return w.finish();
    }
    w.write_bits(ts[1] as u64, 64);
    let mut prev_delta = ts[1] as i128 - ts[0] as i128;
    let mut prev_ts = ts[1];
    for &t in &ts[2..] {
        let delta = t as i128 - prev_ts as i128;
        let dod = delta - prev_delta;
        match dod {
            0 => w.write_bits(0b0, 1),
            -128..=127 => {
                w.write_bits(0b10, 2);
                w.write_bits((dod as i8) as u8 as u64, 8);
            }
            -2_097_152..=2_097_151 => {
                w.write_bits(0b110, 3);
                w.write_bits(dod as i64 as u64, 22);
            }
            -8_589_934_592..=8_589_934_591 => {
                w.write_bits(0b1110, 4);
                w.write_bits(dod as i64 as u64, 34);
            }
            _ => {
                w.write_bits(0b1111, 4);
                w.write_bits(t as u64, 64);
            }
        }
        prev_delta = delta;
        prev_ts = t;
    }
    w.finish()
}

pub fn decode_timestamps(data: &[u8], n: usize) -> Result<Vec<i64>> {
    let mut out = Vec::with_capacity(n);
    decode_timestamps_into(data, n, &mut out)?;
    Ok(out)
}

/// [`decode_timestamps`] into a caller-owned buffer, so a chunk loop reuses one allocation.
pub fn decode_timestamps_into(data: &[u8], n: usize, out: &mut Vec<i64>) -> Result<()> {
    out.clear();
    out.reserve(n);
    if n == 0 {
        return Ok(());
    }
    let mut r = BitReader::new(data);
    let t0 = r.read_bits(64)? as i64;
    out.push(t0);
    if n == 1 {
        return Ok(());
    }
    let t1 = r.read_bits(64)? as i64;
    out.push(t1);
    let mut prev_delta = t1 as i128 - t0 as i128;
    let mut prev_ts = t1;
    for _ in 2..n {
        let t = if !r.read_bit()? {
            (prev_ts as i128 + prev_delta) as i64
        } else if !r.read_bit()? {
            (prev_ts as i128 + prev_delta + sign_extend(r.read_bits(8)?, 8)) as i64
        } else if !r.read_bit()? {
            (prev_ts as i128 + prev_delta + sign_extend(r.read_bits(22)?, 22)) as i64
        } else if !r.read_bit()? {
            (prev_ts as i128 + prev_delta + sign_extend(r.read_bits(34)?, 34)) as i64
        } else {
            r.read_bits(64)? as i64
        };
        prev_delta = t as i128 - prev_ts as i128;
        prev_ts = t;
        out.push(t);
    }
    Ok(())
}

/// Gorilla XOR value encoding on raw IEEE-754 bits (lossless for NaN, -0.0, ±inf).
pub fn encode_values(values: &[f64]) -> Vec<u8> {
    let mut w = BitWriter::default();
    let Some(first) = values.first() else {
        return Vec::new();
    };
    let mut prev_val = first.to_bits();
    w.write_bits(prev_val, 64);
    let (mut prev_leading, mut prev_trailing) = (u8::MAX, 0u8);
    for v in &values[1..] {
        let bits = v.to_bits();
        let xor = bits ^ prev_val;
        if xor == 0 {
            w.write_bit(false);
        } else {
            w.write_bit(true);
            let leading = (xor.leading_zeros() as u8).min(31);
            let trailing = xor.trailing_zeros() as u8;
            if prev_leading != u8::MAX && leading >= prev_leading && trailing >= prev_trailing {
                w.write_bit(false);
                let sig = 64 - prev_leading as u32 - prev_trailing as u32;
                w.write_bits(xor >> prev_trailing, sig);
            } else {
                w.write_bit(true);
                w.write_bits(leading as u64, 5);
                let sig = 64 - leading as u32 - trailing as u32;
                w.write_bits(sig as u64 - 1, 6);
                w.write_bits(xor >> trailing, sig);
                prev_leading = leading;
                prev_trailing = trailing;
            }
        }
        prev_val = bits;
    }
    w.finish()
}

pub fn decode_values(data: &[u8], n: usize) -> Result<Vec<f64>> {
    let mut out = Vec::with_capacity(n);
    decode_values_into(data, n, &mut out)?;
    Ok(out)
}

/// [`decode_values`] into a caller-owned buffer, so a chunk loop reuses one allocation.
pub fn decode_values_into(data: &[u8], n: usize, out: &mut Vec<f64>) -> Result<()> {
    out.clear();
    out.reserve(n);
    if n == 0 {
        return Ok(());
    }
    let mut r = BitReader::new(data);
    let mut prev = r.read_bits(64)?;
    out.push(f64::from_bits(prev));
    let (mut lead, mut trail) = (0u32, 0u32);
    for _ in 1..n {
        if r.read_bit()? {
            if r.read_bit()? {
                lead = r.read_bits(5)? as u32;
                let sig = r.read_bits(6)? as u32 + 1;
                if lead + sig > 64 {
                    return corrupt("xor window overflow");
                }
                trail = 64 - lead - sig;
            }
            let sig = 64 - lead - trail;
            prev ^= r.read_bits(sig)? << trail;
        }
        out.push(f64::from_bits(prev));
    }
    Ok(())
}

/// Decimal scale `10^e` for `e` in `0..=6`.
const POW10: [f64; 7] = [1.0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6];

const TS_MODE_CONST: u8 = 0;
const TS_MODE_DELTA_CONST: u8 = 1;
const TS_MODE_GORILLA_DOD: u8 = 2;

const VAL_MODE_CONST: u8 = 0;
const VAL_MODE_DELTA_CONST: u8 = 1;
const VAL_MODE_DELTA: u8 = 2;
const VAL_MODE_DELTA2: u8 = 3;
const VAL_MODE_GORILLA_XOR: u8 = 4;

/// Largest integer an `f64` represents exactly.
const MAX_EXACT_INT: f64 = (1u64 << 53) as f64;

/// `ints[i] / 10^e`: the exact division the decoder performs, so the encoder can verify it
/// bit for bit before trusting a scale.
fn decode_scaled(n: i64, e: u8) -> f64 {
    n as f64 / POW10[e as usize]
}

/// First-order deltas, `None` when one does not fit `i64` (`i128` guard: never wraps).
fn deltas(vals: &[i64]) -> Option<Vec<i64>> {
    vals.windows(2).map(|w| i64::try_from(w[1] as i128 - w[0] as i128).ok()).collect()
}

/// The common difference of `vals`, or `None` when they are not an arithmetic progression.
fn const_delta(vals: &[i64]) -> Option<i64> {
    let d = i64::try_from(*vals.get(1)? as i128 - *vals.first()? as i128).ok()?;
    vals.windows(2).all(|w| w[1] as i128 - w[0] as i128 == d as i128).then_some(d)
}

/// Decimal `(scale, ints)` reproducing every value bit for bit, or `None`.
///
/// `-0.0`, `NaN` and `±Inf` have no decimal form, so they bail out up front instead of silently
/// changing bit pattern. Every candidate scale is accepted only if `decode_scaled(n, e)` returns
/// the original `to_bits()`, and only while `n` stays inside the `f64` exact-integer range.
fn try_scale_to_i64(values: &[f64]) -> Option<(u8, Vec<i64>)> {
    if values.iter().any(|v| !v.is_finite() || v.to_bits() == (-0.0f64).to_bits()) {
        return None;
    }
    'scales: for e in 0..=6u8 {
        let scale = POW10[e as usize];
        let mut ints = Vec::with_capacity(values.len());
        for &v in values {
            let scaled = (v * scale).round();
            if scaled.abs() > MAX_EXACT_INT {
                continue 'scales;
            }
            let n = scaled as i64;
            if decode_scaled(n, e).to_bits() != v.to_bits() {
                continue 'scales;
            }
            ints.push(n);
        }
        return Some((e, ints));
    }
    None
}

/// `[ts_len][GorillaDoD(ts)]`: the timestamp stream of a `0x11` chunk, and the `0x21` fallback.
fn encode_dod_sub(ts: &[i64]) -> Vec<u8> {
    let dod = encode_timestamps(ts);
    let mut b = Vec::with_capacity(4 + dod.len());
    b.extend_from_slice(&(dod.len() as u32).to_le_bytes());
    b.extend_from_slice(&dod);
    b
}

/// `(mode, payload)` of the timestamp sub-stream of a `CODEC_VM_DECIMAL` chunk.
fn encode_ts_sub(ts: &[i64]) -> (u8, Vec<u8>) {
    let first = ts[0];
    if ts.iter().all(|&t| t == first) {
        return (TS_MODE_CONST, first.to_le_bytes().to_vec());
    }
    if let Some(d) = const_delta(ts) {
        let mut b = first.to_le_bytes().to_vec();
        b.extend_from_slice(&d.to_le_bytes());
        return (TS_MODE_DELTA_CONST, b);
    }
    (TS_MODE_GORILLA_DOD, encode_dod_sub(ts))
}

/// `(mode, payload)` of the value sub-stream of a `CODEC_VM_DECIMAL` chunk.
fn encode_val_sub(vals: &[f64]) -> (u8, Vec<u8>) {
    let bits = vals[0].to_bits();
    // Bit comparison: keeps `-0.0`, `±Inf` and identical `NaN` payloads exactly as written.
    if vals.iter().all(|v| v.to_bits() == bits) {
        return (VAL_MODE_CONST, bits.to_le_bytes().to_vec());
    }
    let Some((e, ints)) = try_scale_to_i64(vals) else {
        return (VAL_MODE_GORILLA_XOR, encode_values(vals));
    };
    // `(mode, payload)` where the payload starts at the scale byte (the assembler adds the mode).
    let head = || {
        let mut b = Vec::with_capacity(9 + ints.len() * 2);
        b.push(e);
        b.extend_from_slice(&ints[0].to_le_bytes());
        b
    };
    if let Some(d) = const_delta(&ints) {
        let mut b = head();
        put_varint64(&mut b, zigzag64(d));
        return (VAL_MODE_DELTA_CONST, b);
    }
    let Some(d1) = deltas(&ints) else {
        // Unreachable for scaled values (|n| <= 2^53), but never panic on it.
        return (VAL_MODE_GORILLA_XOR, encode_values(vals));
    };
    let mut first_order = head();
    for d in &d1 {
        put_varint64(&mut first_order, zigzag64(*d));
    }
    let mut second_order = head();
    put_varint64(&mut second_order, zigzag64(d1[0]));
    for d in deltas(&d1).unwrap_or_default() {
        put_varint64(&mut second_order, zigzag64(d));
    }
    if second_order.len() < first_order.len() {
        (VAL_MODE_DELTA2, second_order)
    } else {
        (VAL_MODE_DELTA, first_order)
    }
}

/// Candidate univariate chunk encodings as `(codec, raw payload)`; the writer keeps the smaller.
///
/// A `GorillaXor` value stream is byte-identical in both layouts, so only the timestamp header can
/// differ and the decimal one (9 B `Const` / 17 B `DeltaConst` vs 20 B+ `GorillaDoD`) always wins.
/// A decimal value stream can lose to `GorillaXor`, so both encodings are offered there.
pub fn encode_univariate_candidates(ts: &[i64], vals: &[f64]) -> Vec<(u8, Vec<u8>)> {
    let (ts_mode, ts_body) = encode_ts_sub(ts);
    let (val_mode, val_body) = encode_val_sub(vals);
    let gorilla_ts = ts_mode == TS_MODE_GORILLA_DOD;
    let gorilla_vals = val_mode == VAL_MODE_GORILLA_XOR;
    let mut out = Vec::with_capacity(2);
    if gorilla_ts && gorilla_vals {
        // `0x11` is this exact payload without the two mode bytes.
        let mut b = ts_body;
        b.extend_from_slice(&val_body);
        out.push((CODEC_GORILLA, b));
        return out;
    }
    let mut decimal = Vec::with_capacity(2 + ts_body.len() + val_body.len());
    decimal.push(ts_mode);
    decimal.extend_from_slice(&ts_body);
    decimal.push(val_mode);
    decimal.extend_from_slice(&val_body);
    out.push((CODEC_VM_DECIMAL, decimal));
    if !gorilla_vals {
        let mut b = if gorilla_ts { ts_body } else { encode_dod_sub(ts) };
        b.extend_from_slice(&encode_values(vals));
        out.push((CODEC_GORILLA, b));
    }
    out
}

fn checked_add(a: i64, b: i64) -> Result<i64> {
    a.checked_add(b).ok_or_else(|| crate::error::TmbError::Corrupt("decimal chunk integer overflow".into()))
}

/// Inverse of the `CODEC_VM_DECIMAL` payload of [`encode_univariate_candidates`].
pub fn decode_vm_decimal(data: &[u8], n: usize) -> Result<(Vec<i64>, Vec<f64>)> {
    let (mut ts, mut vals, mut ints) = (Vec::with_capacity(n), Vec::with_capacity(n), Vec::new());
    decode_vm_decimal_into(data, n, &mut ts, &mut vals, &mut ints)?;
    Ok((ts, vals))
}

/// [`decode_vm_decimal`] into caller-owned buffers, so a chunk loop reuses three allocations.
pub fn decode_vm_decimal_into(
    data: &[u8],
    n: usize,
    ts_out: &mut Vec<i64>,
    val_out: &mut Vec<f64>,
    int_scratch: &mut Vec<i64>,
) -> Result<()> {
    let mut pos = 0usize;
    let le_i64 =
        |pos: &mut usize| -> Result<i64> { Ok(i64::from_le_bytes(take_slice(data, pos, 8)?.try_into().unwrap())) };
    match take_slice(data, &mut pos, 1)?[0] {
        TS_MODE_CONST => {
            ts_out.clear();
            ts_out.resize(n, le_i64(&mut pos)?);
        }
        TS_MODE_DELTA_CONST => {
            let (first, d) = (le_i64(&mut pos)?, le_i64(&mut pos)?);
            ts_out.clear();
            ts_out.reserve(n);
            for i in 0..n {
                ts_out.push(
                    i64::try_from(first as i128 + i as i128 * d as i128)
                        .or_else(|_| corrupt("decimal chunk timestamp overflow"))?,
                );
            }
        }
        TS_MODE_GORILLA_DOD => {
            let len = u32::from_le_bytes(take_slice(data, &mut pos, 4)?.try_into().unwrap()) as usize;
            decode_timestamps_into(take_slice(data, &mut pos, len)?, n, ts_out)?;
        }
        m => return corrupt(format!("bad decimal chunk timestamp mode {m}")),
    }
    match take_slice(data, &mut pos, 1)?[0] {
        VAL_MODE_CONST => {
            let bits = u64::from_le_bytes(take_slice(data, &mut pos, 8)?.try_into().unwrap());
            val_out.clear();
            val_out.resize(n, f64::from_bits(bits));
        }
        mode @ (VAL_MODE_DELTA_CONST | VAL_MODE_DELTA | VAL_MODE_DELTA2) => {
            let e = take_slice(data, &mut pos, 1)?[0];
            if e as usize >= POW10.len() {
                return corrupt(format!("bad decimal scale {e}"));
            }
            let mut ints = std::mem::take(int_scratch);
            ints.clear();
            ints.reserve(n);
            ints.push(le_i64(&mut pos)?);
            match mode {
                VAL_MODE_DELTA_CONST => {
                    let d = unzigzag64(get_varint64(data, &mut pos)?);
                    for i in 1..n {
                        ints.push(checked_add(ints[i - 1], d)?);
                    }
                }
                VAL_MODE_DELTA => {
                    for i in 1..n {
                        let d = unzigzag64(get_varint64(data, &mut pos)?);
                        ints.push(checked_add(ints[i - 1], d)?);
                    }
                }
                _ => {
                    let mut d = unzigzag64(get_varint64(data, &mut pos)?);
                    for i in 1..n {
                        ints.push(checked_add(ints[i - 1], d)?);
                        if i + 1 < n {
                            d = checked_add(d, unzigzag64(get_varint64(data, &mut pos)?))?;
                        }
                    }
                }
            }
            val_out.clear();
            val_out.extend(ints.iter().map(|x| decode_scaled(*x, e)));
            *int_scratch = ints;
        }
        VAL_MODE_GORILLA_XOR => {
            decode_values_into(&data[pos..], n, val_out)?;
            pos = data.len();
        }
        m => return corrupt(format!("bad decimal chunk value mode {m}")),
    }
    if pos != data.len() {
        return corrupt("trailing bytes in decimal chunk");
    }
    Ok(())
}

pub fn put_varint(buf: &mut Vec<u8>, mut v: u32) {
    while v >= 0x80 {
        buf.push(v as u8 | 0x80);
        v >>= 7;
    }
    buf.push(v as u8);
}

/// Decode one LEB128 `u32` at `*pos`, advancing it.
pub fn get_varint(buf: &[u8], pos: &mut usize) -> Result<u32> {
    let mut v = 0u64;
    for shift in (0..35).step_by(7) {
        let Some(&b) = buf.get(*pos) else {
            return corrupt("varint truncated");
        };
        *pos += 1;
        v |= ((b & 0x7f) as u64) << shift;
        if b & 0x80 == 0 {
            return u32::try_from(v).or_else(|_| corrupt("varint overflow"));
        }
    }
    corrupt("varint too long")
}

pub fn put_varint64(buf: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        buf.push(v as u8 | 0x80);
        v >>= 7;
    }
    buf.push(v as u8);
}

/// Decode one LEB128 `u64` at `*pos`, advancing it.
pub fn get_varint64(buf: &[u8], pos: &mut usize) -> Result<u64> {
    let mut v = 0u64;
    for shift in (0..70).step_by(7) {
        let Some(&b) = buf.get(*pos) else {
            return corrupt("varint truncated");
        };
        *pos += 1;
        v |= ((b & 0x7f) as u64) << shift;
        if b & 0x80 == 0 {
            return Ok(v);
        }
    }
    corrupt("varint too long")
}

fn zigzag64(v: i64) -> u64 {
    ((v << 1) ^ (v >> 63)) as u64
}

fn unzigzag64(v: u64) -> i64 {
    ((v >> 1) as i64) ^ -((v & 1) as i64)
}

fn zigzag32(v: i32) -> u64 {
    (((v << 1) ^ (v >> 31)) as u32) as u64
}

fn unzigzag32(v: u64) -> Result<i32> {
    let u = unzigzag64(v);
    i32::try_from(u).or_else(|_| corrupt("zigzag i32 overflow"))
}

/// Zigzag-delta LEB128 stream: value 0 zigzagged, then per-element delta vs its predecessor.
pub fn put_zigzag_delta(buf: &mut Vec<u8>, vals: &[i64]) {
    let mut prev = 0i64;
    for &v in vals {
        put_varint64(buf, zigzag64(v.wrapping_sub(prev)));
        prev = v;
    }
}

/// Inverse of [`put_zigzag_delta`].
pub fn get_zigzag_delta(buf: &[u8], pos: &mut usize, n: usize) -> Result<Vec<i64>> {
    let mut out = Vec::with_capacity(n);
    let mut prev = 0i64;
    for _ in 0..n {
        let v = unzigzag64(get_varint64(buf, pos)?);
        prev = prev.wrapping_add(v);
        out.push(prev);
    }
    Ok(out)
}

/// Zigzag-delta LEB128 stream of `i32` values (e.g. exp-histogram scales/offsets).
pub fn put_zigzag_delta_i32(buf: &mut Vec<u8>, vals: &[i32]) {
    let mut prev = 0i32;
    for &v in vals {
        put_varint64(buf, zigzag32(v.wrapping_sub(prev)));
        prev = v;
    }
}

/// Inverse of [`put_zigzag_delta_i32`].
pub fn get_zigzag_delta_i32(buf: &[u8], pos: &mut usize, n: usize) -> Result<Vec<i32>> {
    let mut out = Vec::with_capacity(n);
    let mut prev = 0i32;
    for _ in 0..n {
        let v = unzigzag32(get_varint64(buf, pos)?)?;
        prev = prev.wrapping_add(v);
        out.push(prev);
    }
    Ok(out)
}

/// `ceil(n/8)` LSB-first validity bytes: bit `t` set iff `present[t].is_some()`.
fn validity_bitmap<T>(present: &[Option<T>]) -> Vec<u8> {
    let mut bmp = vec![0u8; present.len().div_ceil(8)];
    for (i, p) in present.iter().enumerate() {
        if p.is_some() {
            bmp[i / 8] |= 1 << (i % 8);
        }
    }
    bmp
}

fn read_validity(buf: &[u8], pos: &mut usize, n: usize) -> Result<Vec<bool>> {
    let bmp = take_slice(buf, pos, n.div_ceil(8))?;
    Ok((0..n).map(|i| bmp[i / 8] & (1 << (i % 8)) != 0).collect())
}

/// Bounds-checked slice advance (corrupt chunks must error, not panic).
fn take_slice<'a>(buf: &'a [u8], pos: &mut usize, n: usize) -> Result<&'a [u8]> {
    let end = *pos + n;
    let Some(s) = buf.get(*pos..end) else {
        return corrupt("truncated histogram chunk");
    };
    *pos = end;
    Ok(s)
}

/// Prometheus/OTel explicit-bucket histogram quantile with linear interpolation.
///
/// `bounds` are the `B` strictly increasing finite upper bounds and `counts` the `B + 1`
/// non-cumulative per-bucket counts (last bucket = `(bounds[B-1], +inf)`). Returns `None` for
/// `q` outside `0.0..=1.0` (including NaN) or an all-zero histogram. A rank falling into the
/// `+Inf` bucket resolves to the last finite bound and the lowest finite bucket interpolates
/// from 0 (Prometheus convention; a non-positive first bound clamps to its upper bound).
pub fn histogram_quantile(q: f64, bounds: &[f64], counts: &[u64]) -> Option<f64> {
    if !q.is_finite() || !(0.0..=1.0).contains(&q) || counts.len() != bounds.len() + 1 {
        return None;
    }
    let total: u64 = counts.iter().sum();
    if total == 0 {
        return None;
    }
    let rank = q * total as f64;
    let b = bounds.len();
    let mut cum: u64 = 0;
    for i in 0..=b {
        let prev = cum;
        cum = cum.saturating_add(counts[i]);
        if counts[i] == 0 || (cum as f64) < rank {
            continue;
        }
        // First non-empty bucket whose cumulative count reaches `rank`.
        if i == b {
            // `+Inf` bucket: clamp to the last finite upper bound.
            return bounds.last().copied().or(Some(f64::INFINITY));
        }
        if i == 0 && bounds[0] <= 0.0 {
            // Prometheus convention: no interpolation below a non-positive first bound.
            return Some(bounds[0]);
        }
        // Prometheus convention: the lowest finite bucket interpolates from 0.
        let lo = if i == 0 { 0.0 } else { bounds[i - 1] };
        let hi = bounds[i];
        let frac = (rank - prev as f64) / (cum - prev) as f64;
        return Some(lo + (hi - lo) * frac);
    }
    None
}

/// Bucket boundary `base^k` with `base = 2^(2^-scale)`.
fn exp_bucket_bound(scale: i32, k: i32) -> f64 {
    // 2^(k / 2^scale); huge |k| saturates to ±inf/0 rather than panicking.
    f64::exp2(k as f64 * f64::exp2(-(scale as f64)))
}

/// OTel native exponential histogram quantile.
///
/// `pos`/`neg` hold the bucket counts at indices `offset..offset + counts.len()`; the zero bucket
/// covers `[-zero_threshold, zero_threshold]`. Linear interpolation between the base-`2^(2^-scale)`
/// bucket boundaries; the zero bucket resolves to `0.0`, exhausted tails clamp to the last bucket
/// boundary. Returns `None` for `q` outside `0.0..=1.0`, an all-zero histogram, or `scale`
/// outside `-10..=20`.
pub fn exp_histogram_quantile(
    q: f64,
    scale: i32,
    zero_count: u64,
    zero_threshold: f64,
    pos: &ExpBuckets,
    neg: &ExpBuckets,
) -> Option<f64> {
    if !q.is_finite() || !(0.0..=1.0).contains(&q) || !(EXP_SCALE_MIN..=EXP_SCALE_MAX).contains(&scale) {
        return None;
    }
    let pos_total: u64 = pos.counts.iter().sum();
    let neg_total: u64 = neg.counts.iter().sum();
    let total = zero_count.saturating_add(pos_total).saturating_add(neg_total);
    if total == 0 {
        return None;
    }
    let rank = q * total as f64;

    // Negative side: bucket index `k` covers `[-base^k, -base^(k-1))`, so larger `k` is more
    // negative: walk descending indices (most negative -> toward zero), matching cumulative
    // order from -inf. The zero bucket's lower edge `-zero_threshold` clamps buckets it reaches.
    let mut cum = 0u64;
    for (i, &c) in neg.counts.iter().enumerate().rev() {
        if c == 0 {
            continue;
        }
        let k = neg.offset.saturating_add(i as i32);
        let hi = (-exp_bucket_bound(scale, k - 1)).min(-zero_threshold); // closer to zero
        let lo = (-exp_bucket_bound(scale, k)).min(hi);
        let prev = cum;
        cum += c;
        if cum as f64 >= rank {
            let frac = (rank - prev as f64) / c as f64;
            return Some(lo + (hi - lo) * frac);
        }
    }
    if cum.saturating_add(zero_count) as f64 >= rank {
        return Some(0.0);
    }
    cum += zero_count;
    // Positive side: bucket index `k` covers `(base^(k-1), base^k]`; the zero threshold clamps
    // the lower boundary (and, if it swallows a whole bucket, the upper one too).
    for (i, &c) in pos.counts.iter().enumerate() {
        if c == 0 {
            continue;
        }
        let k = pos.offset.saturating_add(i as i32);
        let lo = exp_bucket_bound(scale, k - 1).max(zero_threshold);
        let hi = exp_bucket_bound(scale, k).max(lo);
        let prev = cum;
        cum += c;
        if cum as f64 >= rank {
            let frac = (rank - prev as f64) / c as f64;
            return Some(lo + (hi - lo) * frac);
        }
    }
    // Rank beyond the last bucket: clamp to the outermost boundary.
    let last = pos.counts.iter().rposition(|&c| c > 0).map(|i| pos.offset.saturating_add(i as i32));
    match last {
        Some(k) => Some(exp_bucket_bound(scale, k)),
        // Everything is in the zero bucket (rank can only be 0 here -> handled above) or the
        // histogram has no buckets at all despite a non-zero count: degenerate, resolve to 0.
        None => Some(0.0),
    }
}

/// Per-t flag stream used by the exponential bucket codecs: bit `t` is set iff `t > 0` and
/// `same(t, t-1)` (caller supplies the per-index sameness), enabling count deltas.
fn delta_bitmap(n: usize, same: impl Fn(usize) -> bool) -> Vec<u8> {
    let mut bmp = vec![0u8; n.div_ceil(8)];
    for t in 1..n {
        if same(t) {
            bmp[t / 8] |= 1 << (t % 8);
        }
    }
    bmp
}

/// Explicit-bucket histogram chunk payload (before zstd). See design spec 11.2.
#[allow(clippy::too_many_arguments)]
pub fn encode_histogram_chunk(
    start_ts: &[i64],
    ts: &[i64],
    counts: &[u64],
    sum: &[Option<f64>],
    min: &[Option<f64>],
    max: &[Option<f64>],
    bounds_per_sample: &[&[f64]],
    counts_per_sample: &[&[u64]],
) -> Vec<u8> {
    let mut b = Vec::new();
    let s = encode_timestamps(start_ts);
    b.extend_from_slice(&(s.len() as u32).to_le_bytes());
    b.extend_from_slice(&s);
    let t = encode_timestamps(ts);
    b.extend_from_slice(&(t.len() as u32).to_le_bytes());
    b.extend_from_slice(&t);
    put_zigzag_delta(&mut b, &counts.iter().map(|c| *c as i64).collect::<Vec<_>>());
    let mut opt_flags = 0u8;
    for (bit, col) in [(0, sum), (1, min), (2, max)] {
        if col.iter().any(|x| x.is_some()) {
            opt_flags |= 1 << bit;
        }
    }
    b.push(opt_flags);
    for col in [sum, min, max] {
        if !col.iter().any(|x| x.is_some()) {
            continue;
        }
        b.extend_from_slice(&validity_bitmap(col));
        let vals: Vec<f64> = col.iter().filter_map(|x| *x).collect();
        let enc = encode_values(&vals);
        b.extend_from_slice(&(enc.len() as u32).to_le_bytes());
        b.extend_from_slice(&enc);
    }
    if bounds_per_sample.windows(2).all(|w| w[0] == w[1]) {
        // Shared bounds (the common case) + one transposed zigzag-delta stream per bucket.
        b.push(0u8);
        let bounds = bounds_per_sample[0];
        b.extend_from_slice(&(bounds.len() as u32).to_le_bytes());
        for x in bounds {
            b.extend_from_slice(&x.to_le_bytes());
        }
        for bucket in 0..=bounds.len() {
            let stream: Vec<i64> = counts_per_sample.iter().map(|c| c[bucket] as i64).collect();
            put_zigzag_delta(&mut b, &stream);
        }
    } else {
        // Variable bounds: each sample self-describing.
        b.push(1u8);
        for (bounds, counts) in bounds_per_sample.iter().zip(counts_per_sample) {
            b.extend_from_slice(&(bounds.len() as u32).to_le_bytes());
            for x in *bounds {
                b.extend_from_slice(&x.to_le_bytes());
            }
            for &c in *counts {
                put_varint64(&mut b, c);
            }
        }
    }
    b
}

/// Inverse of [`encode_histogram_chunk`], returning
/// `(start_ts, ts, counts, sum, min, max, bounds, bucket_counts)`.
#[allow(clippy::type_complexity, clippy::too_many_arguments)]
pub fn decode_histogram_chunk(
    data: &[u8],
    n: usize,
) -> Result<(
    Vec<i64>,
    Vec<i64>,
    Vec<u64>,
    Vec<Option<f64>>,
    Vec<Option<f64>>,
    Vec<Option<f64>>,
    Vec<Vec<f64>>,
    Vec<Vec<u64>>,
)> {
    let mut pos = 0usize;
    let read_ts_stream = |pos: &mut usize| -> Result<Vec<i64>> {
        let len = u32::from_le_bytes(take_slice(data, pos, 4)?.try_into().unwrap()) as usize;
        decode_timestamps(take_slice(data, pos, len)?, n)
    };
    let start_ts = read_ts_stream(&mut pos)?;
    let ts = read_ts_stream(&mut pos)?;
    let counts: Vec<u64> = get_zigzag_delta(data, &mut pos, n)?
        .into_iter()
        .map(|v| u64::try_from(v).or_else(|_| corrupt("negative histogram count")))
        .collect::<Result<_>>()?;
    let mut opt: [Option<Vec<Option<f64>>>; 3] = [None, None, None];
    let flags = take_slice(data, &mut pos, 1)?[0];
    for (bit, slot) in [(0usize, 0usize), (1, 1), (2, 2)] {
        if flags & (1 << bit) == 0 {
            continue;
        }
        let present = read_validity(data, &mut pos, n)?;
        let len = u32::from_le_bytes(take_slice(data, &mut pos, 4)?.try_into().unwrap()) as usize;
        let vals = decode_values(take_slice(data, &mut pos, len)?, present.iter().filter(|&&p| p).count())?;
        let mut it = vals.into_iter();
        opt[slot] = Some(present.into_iter().map(|p| if p { it.next() } else { None }).collect::<Vec<_>>());
    }
    let mode = take_slice(data, &mut pos, 1)?[0];
    let (bounds, bucket_counts) = if mode == 0 {
        let nb = u32::from_le_bytes(take_slice(data, &mut pos, 4)?.try_into().unwrap()) as usize;
        let bounds_bytes = take_slice(data, &mut pos, nb * 8)?;
        let bounds: Vec<f64> = bounds_bytes.as_chunks::<8>().0.iter().map(|c| f64::from_le_bytes(*c)).collect();
        let mut streams = Vec::with_capacity(nb + 1);
        for _ in 0..=nb {
            let stream: Vec<u64> = get_zigzag_delta(data, &mut pos, n)?
                .into_iter()
                .map(|v| u64::try_from(v).or_else(|_| corrupt("negative bucket count")))
                .collect::<Result<_>>()?;
            streams.push(stream);
        }
        let bc: Vec<Vec<u64>> = (0..n).map(|t| streams.iter().map(|s| s[t]).collect()).collect();
        (vec![bounds; n], bc)
    } else {
        let mut bounds = Vec::with_capacity(n);
        let mut bc = Vec::with_capacity(n);
        for _ in 0..n {
            let nb = u32::from_le_bytes(take_slice(data, &mut pos, 4)?.try_into().unwrap()) as usize;
            let bnd: Vec<f64> =
                take_slice(data, &mut pos, nb * 8)?.as_chunks::<8>().0.iter().map(|c| f64::from_le_bytes(*c)).collect();
            let mut cnt = Vec::with_capacity(nb + 1);
            for _ in 0..=nb {
                cnt.push(get_varint64(data, &mut pos)?);
            }
            bounds.push(bnd);
            bc.push(cnt);
        }
        (bounds, bc)
    };
    if pos != data.len() {
        return corrupt("trailing bytes in histogram chunk");
    }
    Ok((
        start_ts,
        ts,
        counts,
        opt[0].take().unwrap_or_default(),
        opt[1].take().unwrap_or_default(),
        opt[2].take().unwrap_or_default(),
        bounds,
        bucket_counts,
    ))
}

#[allow(clippy::too_many_arguments)]
pub fn encode_exp_histogram_chunk(
    start_ts: &[i64],
    ts: &[i64],
    counts: &[u64],
    zero_counts: &[u64],
    zero_thresholds: &[f64],
    scales: &[i32],
    sum: &[Option<f64>],
    min: &[Option<f64>],
    max: &[Option<f64>],
    pos: &[ExpBuckets],
    neg: &[ExpBuckets],
) -> Vec<u8> {
    let n = ts.len();
    let mut b = Vec::new();
    let s = encode_timestamps(start_ts);
    b.extend_from_slice(&(s.len() as u32).to_le_bytes());
    b.extend_from_slice(&s);
    let t = encode_timestamps(ts);
    b.extend_from_slice(&(t.len() as u32).to_le_bytes());
    b.extend_from_slice(&t);
    put_zigzag_delta(&mut b, &counts.iter().map(|c| *c as i64).collect::<Vec<_>>());
    put_zigzag_delta(&mut b, &zero_counts.iter().map(|c| *c as i64).collect::<Vec<_>>());
    let enc = encode_values(zero_thresholds);
    b.extend_from_slice(&(enc.len() as u32).to_le_bytes());
    b.extend_from_slice(&enc);
    put_zigzag_delta_i32(&mut b, scales);
    let mut opt_flags = 0u8;
    for (bit, col) in [(0, sum), (1, min), (2, max)] {
        if col.iter().any(|x| x.is_some()) {
            opt_flags |= 1 << bit;
        }
    }
    b.push(opt_flags);
    for col in [sum, min, max] {
        if !col.iter().any(|x| x.is_some()) {
            continue;
        }
        b.extend_from_slice(&validity_bitmap(col));
        let vals: Vec<f64> = col.iter().filter_map(|x| *x).collect();
        let enc = encode_values(&vals);
        b.extend_from_slice(&(enc.len() as u32).to_le_bytes());
        b.extend_from_slice(&enc);
    }
    for side in [pos, neg] {
        put_zigzag_delta_i32(&mut b, &side.iter().map(|x| x.offset).collect::<Vec<_>>());
        for x in side {
            put_varint64(&mut b, x.counts.len() as u64);
        }
        b.extend_from_slice(&delta_bitmap(n, |t| {
            t > 0
                && scales[t] == scales[t - 1]
                && side[t].offset == side[t - 1].offset
                && side[t].counts.len() == side[t - 1].counts.len()
        }));
        for t in 0..n {
            let same = t > 0
                && scales[t] == scales[t - 1]
                && side[t].offset == side[t - 1].offset
                && side[t].counts.len() == side[t - 1].counts.len();
            if same {
                for bb in 0..side[t].counts.len() {
                    // Wrapping delta: any u64 -> u64 count change survives the i64 round trip.
                    let d = (side[t].counts[bb] as i64).wrapping_sub(side[t - 1].counts[bb] as i64);
                    put_varint64(&mut b, zigzag64(d));
                }
            } else {
                for &c in &side[t].counts {
                    put_varint64(&mut b, c);
                }
            }
        }
    }
    b
}

/// Inverse of [`encode_exp_histogram_chunk`].
#[allow(clippy::type_complexity, clippy::too_many_arguments)]
pub fn decode_exp_histogram_chunk(
    data: &[u8],
    n: usize,
) -> Result<(
    Vec<i64>,
    Vec<i64>,
    Vec<u64>,
    Vec<u64>,
    Vec<f64>,
    Vec<i32>,
    Vec<Option<f64>>,
    Vec<Option<f64>>,
    Vec<Option<f64>>,
    Vec<ExpBuckets>,
    Vec<ExpBuckets>,
)> {
    let mut pos = 0usize;
    let read_ts_stream = |pos: &mut usize| -> Result<Vec<i64>> {
        let len = u32::from_le_bytes(take_slice(data, pos, 4)?.try_into().unwrap()) as usize;
        decode_timestamps(take_slice(data, pos, len)?, n)
    };
    let start_ts = read_ts_stream(&mut pos)?;
    let ts = read_ts_stream(&mut pos)?;
    let counts: Vec<u64> = get_zigzag_delta(data, &mut pos, n)?
        .into_iter()
        .map(|v| u64::try_from(v).or_else(|_| corrupt("negative histogram count")))
        .collect::<Result<_>>()?;
    let zero_counts: Vec<u64> = get_zigzag_delta(data, &mut pos, n)?
        .into_iter()
        .map(|v| u64::try_from(v).or_else(|_| corrupt("negative zero count")))
        .collect::<Result<_>>()?;
    let len = u32::from_le_bytes(take_slice(data, &mut pos, 4)?.try_into().unwrap()) as usize;
    let zero_thresholds = decode_values(take_slice(data, &mut pos, len)?, n)?;
    let scales = get_zigzag_delta_i32(data, &mut pos, n)?;
    let mut opt: [Option<Vec<Option<f64>>>; 3] = [None, None, None];
    let flags = take_slice(data, &mut pos, 1)?[0];
    for (bit, slot) in [(0usize, 0usize), (1, 1), (2, 2)] {
        if flags & (1 << bit) == 0 {
            continue;
        }
        let present = read_validity(data, &mut pos, n)?;
        let len = u32::from_le_bytes(take_slice(data, &mut pos, 4)?.try_into().unwrap()) as usize;
        let vals = decode_values(take_slice(data, &mut pos, len)?, present.iter().filter(|&&p| p).count())?;
        let mut it = vals.into_iter();
        opt[slot] = Some(present.into_iter().map(|p| if p { it.next() } else { None }).collect::<Vec<_>>());
    }
    let mut sides = Vec::with_capacity(2);
    for _ in 0..2 {
        let offsets = get_zigzag_delta_i32(data, &mut pos, n)?;
        let mut lengths = Vec::with_capacity(n);
        for _ in 0..n {
            lengths.push(get_varint64(data, &mut pos)? as usize);
        }
        let bmp = take_slice(data, &mut pos, n.div_ceil(8))?.to_vec();
        let mut out: Vec<ExpBuckets> = Vec::with_capacity(n);
        for t in 0..n {
            // Bit `t` (t > 0) marks a delta against sample `t - 1`, valid only when the
            // previous sample has the same bucket count.
            let same = t > 0 && bmp[t / 8] & (1 << (t % 8)) != 0;
            if same && out[t - 1].counts.len() != lengths[t] {
                return corrupt("delta-coded buckets with mismatched length");
            }
            let mut counts = Vec::with_capacity(lengths[t]);
            if same {
                for c in out[t - 1].counts.iter().take(lengths[t]) {
                    let d = unzigzag64(get_varint64(data, &mut pos)?);
                    let v = *c as i128 + d as i128;
                    counts.push(u64::try_from(v).or_else(|_| corrupt("bucket count out of 0..=u64::MAX"))?);
                }
            } else {
                for _ in 0..lengths[t] {
                    counts.push(get_varint64(data, &mut pos)?);
                }
            }
            out.push(ExpBuckets { offset: offsets[t], counts });
        }
        sides.push(out);
    }
    if pos != data.len() {
        return corrupt("trailing bytes in exp histogram chunk");
    }
    let neg = sides.pop().unwrap();
    let pos = sides.pop().unwrap();
    Ok((
        start_ts,
        ts,
        counts,
        zero_counts,
        zero_thresholds,
        scales,
        opt[0].take().unwrap_or_default(),
        opt[1].take().unwrap_or_default(),
        opt[2].take().unwrap_or_default(),
        pos,
        neg,
    ))
}
#[cfg(test)]
mod tests {
    use super::*;

    fn rt_ts(ts: &[i64]) {
        let enc = encode_timestamps(ts);
        assert_eq!(decode_timestamps(&enc, ts.len()).unwrap(), ts);
    }

    fn rt_vals(vals: &[f64]) {
        let enc = encode_values(vals);
        let dec = decode_values(&enc, vals.len()).unwrap();
        let bits = |v: &[f64]| v.iter().map(|x| x.to_bits()).collect::<Vec<_>>();
        assert_eq!(bits(&dec), bits(vals));
    }

    /// The `*_into` decoders must be bit-identical to the allocating ones, and must clear the
    /// buffer they are handed so a chunk loop can reuse it.
    #[test]
    fn decode_into_reuses_buffers_bit_exactly() {
        let ts: Vec<i64> = (0..300).map(|i| T0 + i * STEP + (i % 7) * 1_000_000).collect();
        let vals: Vec<f64> = (0..300).map(|i| i as f64 * 0.37 - 5.0).collect();
        let enc_ts = encode_timestamps(&ts);
        let enc_vals = encode_values(&vals);
        let mut ts_out = vec![42i64; 5];
        let mut val_out = vec![42.0f64; 5];
        decode_timestamps_into(&enc_ts, ts.len(), &mut ts_out).unwrap();
        decode_values_into(&enc_vals, vals.len(), &mut val_out).unwrap();
        assert_eq!(ts_out, ts);
        assert_eq!(
            val_out.iter().map(|v| v.to_bits()).collect::<Vec<_>>(),
            vals.iter().map(|v| v.to_bits()).collect::<Vec<_>>()
        );
        // Shorter stream into the same buffers: cleared, not appended.
        decode_timestamps_into(&encode_timestamps(&ts[..4]), 4, &mut ts_out).unwrap();
        decode_values_into(&encode_values(&vals[..4]), 4, &mut val_out).unwrap();
        assert_eq!(ts_out, &ts[..4]);
        assert_eq!(val_out, &vals[..4]);
    }

    #[test]
    fn decode_vm_decimal_into_matches_the_allocating_decoder() {
        let ts: Vec<i64> = (0..300).map(|i| T0 + i * STEP).collect();
        // Constant, arithmetic, random-walk and NaN/`-0.0` (GorillaXor fallback) value streams.
        let cases: Vec<Vec<f64>> = vec![
            vec![7.5; 300],
            (0..300).map(|i| 10.0 + i as f64 * 0.25).collect(),
            (0..300).map(|i| ((i * 37) % 91) as f64 / 4.0).collect(),
            (0..300).map(|i| if i % 9 == 0 { f64::NAN } else { i as f64 * -0.0 }).collect(),
        ];
        let (mut ts_out, mut val_out, mut ints) = (Vec::new(), Vec::new(), Vec::new());
        for vals in cases {
            for (codec, raw) in encode_univariate_candidates(&ts, &vals) {
                if codec != CODEC_VM_DECIMAL {
                    continue;
                }
                let (want_ts, want_vals) = decode_vm_decimal(&raw, ts.len()).unwrap();
                decode_vm_decimal_into(&raw, ts.len(), &mut ts_out, &mut val_out, &mut ints).unwrap();
                assert_eq!(ts_out, want_ts);
                let bits = |v: &[f64]| v.iter().map(|x| x.to_bits()).collect::<Vec<_>>();
                assert_eq!(bits(&val_out), bits(&want_vals));
            }
        }
    }

    #[test]
    fn bitwriter_msb_first() {
        let mut w = BitWriter::default();
        w.write_bits(0b101, 3);
        w.write_bits(u64::MAX, 64);
        let b = w.finish();
        assert_eq!(b.len(), 9);
        assert_eq!(b[0], 0b1011_1111);
        assert_eq!(b[8], 0b1110_0000);
        let mut r = BitReader::new(&b);
        assert_eq!(r.read_bits(3).unwrap(), 0b101);
        assert_eq!(r.read_bits(64).unwrap(), u64::MAX);
    }

    #[test]
    fn dod_bit_exact_layout() {
        // t0, t1 raw; dod=0 -> '0'; dod=1 -> '10'+0x01.
        let enc = encode_timestamps(&[0, 10, 20, 31]);
        assert_eq!(enc.len(), 8 + 8 + 2);
        assert_eq!(&enc[0..8], &[0; 8]);
        assert_eq!(&enc[8..16], &10u64.to_be_bytes());
        // bits: 0 | 10 | 00000001 -> 0100_0000 0010_0000
        assert_eq!(&enc[16..], &[0b0100_0000, 0b0010_0000]);
    }

    #[test]
    fn dod_all_buckets_and_extremes() {
        rt_ts(&[]);
        rt_ts(&[i64::MIN]);
        rt_ts(&[i64::MAX, i64::MIN]);
        rt_ts(&[i64::MIN, i64::MAX, i64::MIN, i64::MAX, 0, -1]);
        let base = 1_700_000_000_000_000_000i64;
        let step = 15_000_000_000i64;
        let jitter = [
            0,
            1,
            -128,
            127,
            1_000_000,
            -1_000_000,
            2_097_151,
            -2_097_152,
            8_589_934_591,
            -8_589_934_592,
            9_000_000_000,
            -9_000_000_000,
        ];
        let ts: Vec<i64> =
            (0..jitter.len() as i64 * 2).map(|i| base + i * step + jitter[(i as usize) % jitter.len()]).collect();
        rt_ts(&ts);
        rt_ts(&(0..1024).map(|i| base + i * step).collect::<Vec<_>>());
        // non-monotonic, duplicates
        rt_ts(&[5, 5, 5, 3, 100, -7, -7]);
    }

    #[test]
    fn xor_special_values() {
        rt_vals(&[]);
        rt_vals(&[f64::NAN]);
        rt_vals(&[
            0.0,
            -0.0,
            f64::INFINITY,
            f64::NEG_INFINITY,
            f64::NAN,
            -f64::NAN,
            f64::MIN_POSITIVE,
            f64::MAX,
            f64::MIN,
            1.0,
            1.0,
            1.5,
        ]);
        rt_vals(&[
            f64::from_bits(0x7ff8_0000_0000_0001),
            f64::from_bits(1),
            f64::from_bits(u64::MAX),
            f64::from_bits(0),
        ]);
        // xor with sig_bits == 64 (leading 0, trailing 0)
        rt_vals(&[f64::from_bits(0), f64::from_bits(0x8000_0000_0000_0001)]);
        // >31 leading zeros must clamp
        rt_vals(&[f64::from_bits(1 << 10), f64::from_bits(1 << 11), f64::from_bits(1 << 12), f64::from_bits(3)]);
        let walk: Vec<f64> = (0..2000).map(|i| (i as f64 * 0.37).sin() * 100.0 + i as f64).collect();
        rt_vals(&walk);
    }

    #[test]
    fn xor_bit_exact_layout() {
        // 1.0 -> 1.0 ('0'), then 1.5: xor = 0x0008_0000_0000_0000 (leading 12, trailing 51)
        let enc = encode_values(&[1.0, 1.0, 1.5]);
        let mut r = BitReader::new(&enc);
        assert_eq!(r.read_bits(64).unwrap(), 1.0f64.to_bits());
        assert!(!r.read_bit().unwrap());
        assert!(r.read_bit().unwrap());
        assert!(r.read_bit().unwrap());
        assert_eq!(r.read_bits(5).unwrap(), 12);
        assert_eq!(r.read_bits(6).unwrap(), 0); // sig_bits - 1
        assert_eq!(r.read_bits(1).unwrap(), 1);
    }

    #[test]
    fn varint_round_trip() {
        let vals = [0u32, 1, 127, 128, 16_383, 16_384, u32::MAX];
        let mut buf = Vec::new();
        for v in vals {
            put_varint(&mut buf, v);
        }
        assert_eq!(&buf[..3], &[0, 1, 127]);
        assert_eq!(&buf[3..5], &[0x80, 0x01]);
        let mut pos = 0;
        for v in vals {
            assert_eq!(get_varint(&buf, &mut pos).unwrap(), v);
        }
        assert_eq!(pos, buf.len());
        assert!(get_varint(&[0x80], &mut 0).is_err());
        assert!(get_varint(&[0xff, 0xff, 0xff, 0xff, 0x7f], &mut 0).is_err());
    }

    #[test]
    fn varint64_and_zigzag_delta_round_trip() {
        let mut buf = Vec::new();
        put_varint64(&mut buf, u64::MAX);
        let mut pos = 0;
        assert_eq!(get_varint64(&buf, &mut pos).unwrap(), u64::MAX);

        let vals = [0i64, 1, -1, i64::MIN, i64::MAX, 123, -123, 1 << 40, -(1 << 40)];
        let mut buf = Vec::new();
        put_zigzag_delta(&mut buf, &vals);
        let mut pos = 0;
        assert_eq!(get_zigzag_delta(&buf, &mut pos, vals.len()).unwrap(), vals);
        assert_eq!(pos, buf.len());

        let vals = [0i32, 1, -1, i32::MIN, i32::MAX, 7, -7];
        let mut buf = Vec::new();
        put_zigzag_delta_i32(&mut buf, &vals);
        let mut pos = 0;
        assert_eq!(get_zigzag_delta_i32(&buf, &mut pos, vals.len()).unwrap(), vals);
        // zigzag of i32::MIN/MAX must not wrap through i64 misinterpretation
        assert!(get_zigzag_delta_i32(&buf, &mut pos, 1).is_err());
    }

    #[allow(clippy::type_complexity)]
    fn hist_rows(
        n: usize,
        shared: bool,
        with_sum_min_max: bool,
    ) -> (
        Vec<i64>,
        Vec<i64>,
        Vec<u64>,
        Vec<Option<f64>>,
        Vec<Option<f64>>,
        Vec<Option<f64>>,
        Vec<Vec<f64>>,
        Vec<Vec<u64>>,
    ) {
        let bounds: Vec<f64> = if shared { vec![1.0, 2.5, 5.0, 10.0] } else { vec![] };
        let (start, ts, counts, sum, min, max, bnds, bcs) = (0..n)
            .map(|i| {
                let b: Vec<f64> =
                    if shared { bounds.clone() } else { vec![1.0 + i as f64, 2.5 + i as f64, 5.0 + i as f64] };
                let nb = b.len();
                let bc: Vec<u64> = (0..=nb).map(|k| ((i * 7 + k * 3) % 11) as u64).collect();
                let opt = |x: f64| if with_sum_min_max { Some(x) } else { None };
                (
                    (i as i64 - 5) * 1_000_000_000,
                    T0 + i as i64 * STEP,
                    (i % 13) as u64 + 1,
                    opt(i as f64 * 0.5),
                    if i % 3 == 0 { opt(-(i as f64)) } else { None },
                    opt(i as f64),
                    b,
                    bc,
                )
            })
            .fold(
                (Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new()),
                |mut acc, r| {
                    acc.0.push(r.0);
                    acc.1.push(r.1);
                    acc.2.push(r.2);
                    acc.3.push(r.3);
                    acc.4.push(r.4);
                    acc.5.push(r.5);
                    acc.6.push(r.6);
                    acc.7.push(r.7);
                    acc
                },
            );
        (start, ts, counts, sum, min, max, bnds, bcs)
    }

    const T0: i64 = 1_700_000_000_000_000_000;
    const STEP: i64 = 15_000_000_000;

    fn rt_explicit(n: usize, shared: bool, opts: bool) {
        let (start, ts, counts, sum, min, max, bnds, bcs) = hist_rows(n, shared, opts);
        let refs: Vec<&[f64]> = bnds.iter().map(|b| b.as_slice()).collect();
        let refs_c: Vec<&[u64]> = bcs.iter().map(|c| c.as_slice()).collect();
        let raw = encode_histogram_chunk(&start, &ts, &counts, &sum, &min, &max, &refs, &refs_c);
        let (s2, t2, c2, sum2, min2, max2, b2, bc2) = decode_histogram_chunk(&raw, n).unwrap();
        assert_eq!((s2, t2, c2), (start, ts, counts));
        // Columns the encoder omitted (no values at all) decode back as empty.
        let norm = |v: &[Option<f64>]| if v.iter().all(|x| x.is_none()) { Vec::new() } else { v.to_vec() };
        for (a, b) in [(norm(&sum), sum2), (norm(&min), min2), (norm(&max), max2)] {
            assert_eq!(a, b, "optional column");
        }
        assert_eq!(b2, bnds);
        assert_eq!(bc2, bcs);
    }

    #[test]
    fn explicit_hist_chunk_round_trip_all_shapes() {
        rt_explicit(1, true, true);
        rt_explicit(7, true, false);
        rt_explicit(7, false, true);
        rt_explicit(256, true, true);
        rt_explicit(256, false, false);
        // mixed: some samples carry sum/min/max, others none
        rt_explicit(33, true, true);
    }

    #[test]
    fn explicit_hist_chunk_rejects_corruption() {
        let (start, ts, counts, sum, min, max, bnds, bcs) = hist_rows(4, true, true);
        let refs: Vec<&[f64]> = bnds.iter().map(|b| b.as_slice()).collect();
        let refs_c: Vec<&[u64]> = bcs.iter().map(|c| c.as_slice()).collect();
        let raw = encode_histogram_chunk(&start, &ts, &counts, &sum, &min, &max, &refs, &refs_c);
        assert!(decode_histogram_chunk(&raw[..raw.len() - 1], 4).is_err(), "truncation");
        let mut bad = raw.clone();
        let last = bad.len() - 1;
        bad[last] ^= 0xff; // mode/garbage tail
        assert!(decode_histogram_chunk(&bad, 4).is_err());
    }

    #[test]
    fn exp_hist_chunk_round_trip() {
        // Same scale/offset/len runs exercise the delta path; shifting offsets/scales exercise raw.
        for (n, scale_shift) in [(1usize, false), (9, false), (9, true), (256, false), (256, true)] {
            let (start, ts): (Vec<i64>, Vec<i64>) =
                (0..n).map(|i| ((i as i64 - 3) * 1_000, T0 + i as i64 * STEP)).unzip();
            let counts: Vec<u64> = (0..n).map(|i| (i % 17) as u64 + 1).collect();
            let zero_counts: Vec<u64> = (0..n).map(|i| (i % 5) as u64).collect();
            let zero_thresholds: Vec<f64> = (0..n).map(|i| i as f64 * 0.25).collect();
            let scales: Vec<i32> = (0..n).map(|i| if scale_shift { (i % 4) as i32 - 1 } else { 3 }).collect();
            let side = |i: usize, sign: i32| {
                let len = (i % 5) + 1;
                let offset = if scale_shift { (i as i32) * sign } else { -2 * sign };
                ExpBuckets { offset, counts: (0..len).map(|k| ((i * 3 + k) % 7) as u64).collect() }
            };
            let pos: Vec<ExpBuckets> = (0..n).map(|i| side(i, 1)).collect();
            let neg: Vec<ExpBuckets> = (0..n).map(|i| side(i, -1)).collect();
            type OptCol = Vec<Option<f64>>;
            let (sum, min, max): (OptCol, OptCol, OptCol) = (
                (0..n).map(|i| Some(i as f64)).collect(),
                (0..n).map(|i| if i % 2 == 0 { Some(-(i as f64)) } else { None }).collect(),
                (0..n).map(|_| Some(9.5)).collect(),
            );
            let raw = encode_exp_histogram_chunk(
                &start,
                &ts,
                &counts,
                &zero_counts,
                &zero_thresholds,
                &scales,
                &sum,
                &min,
                &max,
                &pos,
                &neg,
            );
            let (s2, t2, c2, z2, zt2, sc2, sum2, min2, max2, p2, n2) = decode_exp_histogram_chunk(&raw, n).unwrap();
            assert_eq!((s2, t2, c2, z2, zt2, sc2), (start, ts, counts, zero_counts, zero_thresholds, scales));
            assert_eq!((sum2, min2, max2), (sum, min, max));
            assert_eq!(p2, pos);
            assert_eq!(n2, neg);
        }
    }

    /// Fixed scale/offset/len across samples: the delta-bitmap path. Increasing (cumulative)
    /// and decreasing counts must reconstruct absolute values, not raw deltas — both directions
    /// of a dropped/misapplied delta would fail these exact-value assertions.
    #[test]
    fn exp_hist_chunk_delta_path_fixed_shape() {
        let n = 7usize;
        let start: Vec<i64> = (0..n as i64).map(|i| i * 1_000).collect();
        let ts: Vec<i64> = (0..n as i64).map(|i| T0 + i * STEP).collect();
        let counts: Vec<u64> = (0..n as u64).collect();
        let zero_counts = vec![0u64; n];
        let zero_thresholds = vec![0.0; n];
        let scales = vec![3i32; n];
        // cumulative up, then down again: every consecutive pair is delta-coded
        let seqs: Vec<Vec<u64>> = vec![
            vec![1_000_010, 2_000_020, 3_000_030],
            vec![1_000_015, 2_000_025, 3_000_035],
            vec![1_000_015, 2_000_026, 3_000_040],
            vec![1_000_014, 2_000_020, 3_000_040],
            vec![1_000_005, 2_000_005, 3_000_005],
            vec![1_000_001, 2_000_002, 3_000_003],
            vec![1_000_001, 2_000_002, 3_000_004],
        ];
        let mk = |seqs: &[Vec<u64>]| -> Vec<ExpBuckets> {
            seqs.iter().map(|c| ExpBuckets { offset: -2, counts: c.clone() }).collect()
        };
        let pos = mk(&seqs);
        let neg = mk(&seqs);
        let (sum, min, max): (Vec<_>, Vec<_>, Vec<_>) =
            ((0..n).map(|i| Some(i as f64)).collect(), vec![None; n], vec![None; n]);
        let raw = encode_exp_histogram_chunk(
            &start,
            &ts,
            &counts,
            &zero_counts,
            &zero_thresholds,
            &scales,
            &sum,
            &min,
            &max,
            &pos,
            &neg,
        );
        let (s2, t2, c2, z2, zt2, sc2, sum2, min2, max2, p2, n2) = decode_exp_histogram_chunk(&raw, n).unwrap();
        assert_eq!(
            (s2, t2, c2, z2, zt2, sc2),
            (start.clone(), ts.clone(), counts.clone(), zero_counts.clone(), zero_thresholds.clone(), scales.clone())
        );
        // min/max have no values at all, so the encoder omits them (empty on decode).
        assert_eq!((sum2, min2, max2), (sum.clone(), Vec::new(), Vec::new()));
        assert_eq!(p2, pos, "positive delta reconstruction");
        assert_eq!(n2, neg, "negative delta reconstruction");

        // Deltas must actually be used: a run of identical shapes encodes smaller than the
        // same counts with a shifting offset (which forces the raw path).
        let mut shifted = pos.clone();
        for (i, b) in shifted.iter_mut().enumerate() {
            b.offset += i as i32;
        }
        let raw_shifted = encode_exp_histogram_chunk(
            &start,
            &ts,
            &counts,
            &zero_counts,
            &zero_thresholds,
            &scales,
            &sum,
            &min,
            &max,
            &shifted,
            &neg,
        );
        assert!(raw.len() < raw_shifted.len(), "delta path must compress: {} vs {}", raw.len(), raw_shifted.len());
    }

    #[test]
    fn quantile_edge_cases() {
        use crate::model::ExpBuckets as EB;
        let bounds = [1.0, 2.0, 3.0];
        let counts = [3u64, 5, 2, 10]; // +Inf bucket holds 10
        assert_eq!(histogram_quantile(-0.1, &bounds, &counts), None);
        assert_eq!(histogram_quantile(1.1, &bounds, &counts), None);
        assert_eq!(histogram_quantile(f64::NAN, &bounds, &counts), None);
        assert_eq!(histogram_quantile(0.5, &bounds, &[0, 0, 0, 0]), None);
        assert_eq!(histogram_quantile(0.5, &bounds, &[3, 0, 0, 0]), Some(0.5)); // lowest bucket interpolates from 0
        assert_eq!(histogram_quantile(0.5, &bounds, &[0, 0, 0, 10]), Some(3.0)); // +Inf bucket -> last finite bound
                                                                                 // 20 total, rank 10 = exactly at the bounds[0] boundary -> bucket 1 (counts 3+5=8 < 10)
        assert_eq!(histogram_quantile(0.5, &bounds, &counts), Some(3.0)); // rank 10 lands at the top of (2, 3]
        assert_eq!(histogram_quantile(1.0, &bounds, &counts), Some(3.0));
        // empty bounds: only the +Inf bucket
        assert_eq!(histogram_quantile(0.9, &[] as &[f64], &[4u64]), Some(f64::INFINITY));

        // Exponential: scale 0 -> base 2; buckets at 1,2,4,8; offset 0.
        let pos = EB { offset: 0, counts: vec![4, 4, 8, 4] };
        let neg = EB { offset: 0, counts: vec![10] };
        // total = 10 (neg) + 0 (zero) + 20 (pos) = 30; median rank 15 -> first pos bucket cum 20 >= 15
        // bucket k=0 covers (0.5, 1]; lo clamped to max(0.5, 0) = 0.5; frac (15-10)/4 = 1.25 -> clamp? no: 0.5+0.5*1.25=1.125
        assert_eq!(exp_histogram_quantile(0.5, 0, 0, 0.0, &pos, &neg), Some(1.25));
        assert_eq!(exp_histogram_quantile(-0.1, 0, 0, 0.0, &pos, &neg), None);
        assert_eq!(exp_histogram_quantile(0.5, -11, 0, 0.0, &pos, &neg), None);
        assert_eq!(exp_histogram_quantile(0.5, 21, 0, 0.0, &pos, &neg), None);
        assert_eq!(exp_histogram_quantile(0.5, 3, 0, 0.0, &EB::default(), &EB::default()), None);
        // median inside the zero bucket -> 0
        assert_eq!(
            exp_histogram_quantile(0.5, 0, 30, 1.0, &EB { offset: 0, counts: vec![] }, &EB::default()),
            Some(0.0)
        );
        // low quantile in the negative side: bucket k=0 covers [-1, -0.5); rank 5 -> frac 0.5 -> -0.75
        assert_eq!(exp_histogram_quantile(0.5, 0, 0, 0.0, &EB::default(), &neg), Some(-0.75));
        // Multi-bucket negative histogram, scale 0 (base 2), offset 0, 3x10 observations:
        // k=2 [-4,-2), k=1 [-2,-1), k=0 [-1,-0.5); total 30, walked most-negative first.
        let neg3 = EB { offset: 0, counts: vec![10, 10, 10] };
        let p10 = exp_histogram_quantile(0.1, 0, 0, 0.0, &EB::default(), &neg3).unwrap();
        let p50 = exp_histogram_quantile(0.5, 0, 0, 0.0, &EB::default(), &neg3).unwrap();
        let p90 = exp_histogram_quantile(0.9, 0, 0, 0.0, &EB::default(), &neg3).unwrap();
        assert!(p10 < p50 && p50 < p90, "monotonic quantiles: {p10} {p50} {p90}");
        assert_eq!(p10, -3.4); // rank 3 in [-4, -2): -4 + 2*0.3
        assert_eq!(p50, -1.5); // rank 15 in [-2, -1): -2 + 1*0.5
        assert_eq!(p90, -0.65); // rank 27 in [-1, -0.5): -1 + 0.5*0.7
                                // A huge zero threshold swallows the negative side: clamp to its lower edge.
        assert_eq!(exp_histogram_quantile(0.5, 0, 30, 100.0, &EB::default(), &neg3), Some(-100.0));
        // quantile beyond all buckets clamps to the last positive boundary
        assert_eq!(exp_histogram_quantile(1.0, 0, 0, 0.0, &pos, &EB::default()), Some(8.0));
    }

    // ---- `.tmb` v4 decimal-scaled univariate codec --------------------------------

    fn bits(v: &[f64]) -> Vec<u64> {
        v.iter().map(|x| x.to_bits()).collect()
    }

    /// The v3 `0x11` chunk for the same samples, as a size reference.
    fn gorilla_len(ts: &[i64], vals: &[f64]) -> usize {
        4 + encode_timestamps(ts).len() + encode_values(vals).len()
    }

    /// Stored bytes of the smallest candidate, exactly as the writer picks it.
    fn stored_v4(ts: &[i64], vals: &[f64]) -> usize {
        encode_univariate_candidates(ts, vals).iter().map(|(_, raw)| stored_len(raw)).min().unwrap()
    }

    /// Stored bytes v3 wrote for the same samples (`0x11` + optional zstd).
    fn stored_v3(ts: &[i64], vals: &[f64]) -> usize {
        let mut raw = (encode_timestamps(ts).len() as u32).to_le_bytes().to_vec();
        raw.extend_from_slice(&encode_timestamps(ts));
        raw.extend_from_slice(&encode_values(vals));
        stored_len(&raw)
    }

    fn stored_len(raw: &[u8]) -> usize {
        let z = zstd::bulk::compress(raw, crate::format::ZSTD_LEVEL).unwrap();
        if z.len() + 16 < raw.len() {
            z.len()
        } else {
            raw.len()
        }
    }

    fn decode_uni(codec: u8, raw: &[u8], n: usize) -> (Vec<i64>, Vec<f64>) {
        if codec == CODEC_VM_DECIMAL {
            return decode_vm_decimal(raw, n).unwrap();
        }
        let len = u32::from_le_bytes(raw[..4].try_into().unwrap()) as usize;
        (decode_timestamps(&raw[4..4 + len], n).unwrap(), decode_values(&raw[4 + len..], n).unwrap())
    }

    /// `(timestamp mode, value mode)` of a `0x21` payload.
    fn vm_modes(raw: &[u8]) -> (u8, u8) {
        let ts_body = match raw[0] {
            TS_MODE_CONST => 8,
            TS_MODE_DELTA_CONST => 16,
            TS_MODE_GORILLA_DOD => 4 + u32::from_le_bytes(raw[1..5].try_into().unwrap()) as usize,
            m => panic!("timestamp mode {m}"),
        };
        (raw[0], raw[1 + ts_body])
    }

    /// Every candidate round-trips bit for bit; returns the preferred one `(codec, raw)`.
    fn rt_uni(ts: &[i64], vals: &[f64]) -> (u8, Vec<u8>) {
        let candidates = encode_univariate_candidates(ts, vals);
        for (codec, raw) in &candidates {
            let (t2, v2) = decode_uni(*codec, raw, ts.len());
            assert_eq!(t2, ts, "timestamps {codec:#x}");
            assert_eq!(bits(&v2), bits(vals), "values {codec:#x}");
        }
        candidates.into_iter().next().unwrap()
    }

    #[test]
    fn vm_decimal_const_and_delta_const() {
        // Constant timestamps + constant values: 9 B + 9 B, the smallest a chunk can be.
        let (codec, raw) = rt_uni(&[T0; 8], &[0.1; 8]);
        assert_eq!(codec, CODEC_VM_DECIMAL);
        assert_eq!(vm_modes(&raw), (TS_MODE_CONST, VAL_MODE_CONST));
        assert_eq!(raw.len(), 18);

        // Constant-stride timestamps + constant values.
        let ts: Vec<i64> = (0..8).map(|i| T0 + i * STEP).collect();
        let (codec, raw) = rt_uni(&ts, &[42.5; 8]);
        assert_eq!(codec, CODEC_VM_DECIMAL);
        assert_eq!(vm_modes(&raw), (TS_MODE_DELTA_CONST, VAL_MODE_CONST));
        assert_eq!(raw.len(), 26);

        // A cumulative counter is an arithmetic progression: one delta for the whole chunk.
        let ts: Vec<i64> = (0..256).map(|i| T0 + i * STEP).collect();
        let vals: Vec<f64> = (0..256).map(|i| 1_000_000.0 + i as f64).collect();
        let (_, raw) = rt_uni(&ts, &vals);
        assert_eq!(vm_modes(&raw).1, VAL_MODE_DELTA_CONST);
    }

    #[test]
    fn vm_decimal_tenths_hundredths_and_micros_are_bit_exact() {
        let ts: Vec<i64> = (0..256).map(|i| T0 + i * STEP).collect();
        // Exactly the division the decoder performs, so every scale must be accepted end to end.
        for scale in [1e1, 1e2, 1e3, 1e6] {
            let vals: Vec<f64> = (0..256).map(|i| (i as f64 * 7.0 - 300.0) / scale).collect();
            let (codec, raw) = rt_uni(&ts, &vals);
            assert_eq!(codec, CODEC_VM_DECIMAL, "scale {scale}");
            assert!(vm_modes(&raw).1 <= VAL_MODE_DELTA2);
            // and the chunk is far smaller than Gorilla XOR on the same data
            assert!(raw.len() < gorilla_len(&ts, &vals));
        }
        // `1.5 + i as f64 * 0.1` is not always the exact decimal the decoder reproduces; the
        // encoder verifies the round trip, so whatever mode it picks must still be lossless.
        for scale in [0.1, 0.01, 1e-6] {
            let vals: Vec<f64> = (0..64).map(|i| 1.5 + i as f64 * scale).collect();
            rt_uni(&ts[..64], &vals);
        }
    }

    #[test]
    fn vm_decimal_delta_and_delta2() {
        let ts: Vec<i64> = (0..256).map(|i| T0 + i * STEP).collect();
        // Hundredths with a random walk: deltas vary, so first- or second-order wins.
        let mut lcg = 7u64;
        let vals: Vec<f64> = (0..256)
            .map(|i| {
                lcg = lcg.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
                let drift = (lcg >> 40) as i64 % 5 - 2;
                ((i as i64 * (1 + i as i64 % 3) + drift) as f64) / 100.0
            })
            .collect();
        let (codec, raw) = rt_uni(&ts, &vals);
        assert_eq!(codec, CODEC_VM_DECIMAL);
        assert!(matches!(vm_modes(&raw).1, VAL_MODE_DELTA | VAL_MODE_DELTA2), "mode {}", vm_modes(&raw).1);
        assert!(raw.len() < gorilla_len(&ts, &vals));

        // Monotonic counter that resets halfway: deltas jump once, second-order stays smooth.
        let reset: Vec<f64> =
            (0..256).map(|i| if i < 128 { 100.0 + i as f64 * 10.0 } else { (i - 128) as f64 * 10.0 }).collect();
        let (codec, raw) = rt_uni(&ts, &reset);
        assert_eq!(codec, CODEC_VM_DECIMAL);
        assert!(raw.len() < gorilla_len(&ts, &reset), "{} vs {}", raw.len(), gorilla_len(&ts, &reset));
    }

    #[test]
    fn vm_decimal_keeps_every_bit_pattern() {
        let ts: Vec<i64> = (0..8).map(|i| T0 + i * STEP).collect();
        let staleness = f64::from_bits(0x7ff0_0000_0000_0002);
        let shapes = [
            vec![0.0; 8],
            vec![-0.0; 8],
            vec![staleness; 8],
            vec![f64::INFINITY; 8],
            vec![f64::NEG_INFINITY, 1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0],
            vec![1.0, 2.0, 3.0, -0.0, 5.0, 6.0, 7.0, 8.0],
            vec![1.0, 1.0, 1.0, 1.0, 1.0, 1.0, 1.0, staleness],
            vec![0.0003083021835007435, 0.5, 0.25, 1.0 / 3.0, 1e300, 1e-300, f64::MIN_POSITIVE, 1.0],
            vec![
                f64::from_bits(0x7ff8_0000_0000_0001),
                f64::from_bits(1),
                f64::from_bits(0),
                staleness,
                2.0,
                3.0,
                4.0,
                5.0,
            ],
        ];
        for vals in shapes {
            rt_uni(&ts, &vals);
        }
        // All-identical bit patterns stay `Const`, including `-0.0` and NaN payloads.
        assert_eq!(vm_modes(&rt_uni(&ts[..4], &[-0.0; 4]).1).1, VAL_MODE_CONST);
        assert_eq!(vm_modes(&rt_uni(&ts[..4], &[staleness; 4]).1).1, VAL_MODE_CONST);
        // `-0.0` has no decimal form: scaling it would silently yield `+0.0`.
        assert_eq!(try_scale_to_i64(&[-0.0]), None);
        assert_eq!(try_scale_to_i64(&[1.0, -0.0]), None);
    }

    #[test]
    fn vm_decimal_decimal_form_is_verified_bit_for_bit() {
        assert_eq!(try_scale_to_i64(&[0.0]), Some((0, vec![0])));
        assert_eq!(try_scale_to_i64(&[0.5]), Some((1, vec![5])));
        assert_eq!(try_scale_to_i64(&[0.25, -0.5]), Some((2, vec![25, -50])));
        assert_eq!(try_scale_to_i64(&[MAX_EXACT_INT]), Some((0, vec![1i64 << 53])));
        // Beyond the exact-integer range, or not decimal at all.
        assert_eq!(try_scale_to_i64(&[MAX_EXACT_INT * 2.0]), None);
        assert_eq!(try_scale_to_i64(&[1e300]), None);
        assert_eq!(try_scale_to_i64(&[1.0 / 3.0]), None);
        assert_eq!(try_scale_to_i64(&[f64::NAN]), None);
        assert_eq!(try_scale_to_i64(&[f64::INFINITY]), None);
    }

    #[test]
    fn vm_decimal_timestamp_edges_never_overflow() {
        // `i64::MIN -> i64::MAX` needs a delta that does not fit `i64`: GorillaDoD instead.
        rt_uni(&[i64::MIN, i64::MAX], &[1.0, 2.0]);
        rt_uni(&[i64::MIN, i64::MAX, i64::MIN, 0, -1], &[1.0, 2.0, 3.0, 4.0, 5.0]);
        rt_uni(&[i64::MAX; 4], &[1.0, 2.0, 3.0, 4.0]);
        // An arithmetic progression from `i64::MIN` still uses `DeltaConst`.
        let ts = [i64::MIN, i64::MIN + 5, i64::MIN + 10];
        assert_eq!(vm_modes(&rt_uni(&ts, &[1.0, 2.0, 3.0]).1).0, TS_MODE_DELTA_CONST);
    }

    #[test]
    fn vm_decimal_rejects_corrupt_payloads() {
        let ts: Vec<i64> = (0..4).map(|i| T0 + i * STEP).collect();
        let (codec, raw) = rt_uni(&ts, &[1.0, 2.5, 3.0, 4.0]);
        assert_eq!(codec, CODEC_VM_DECIMAL);
        assert!(decode_vm_decimal(&raw[..raw.len() - 1], 4).is_err(), "truncated");
        let mut trailing = raw.clone();
        trailing.push(0);
        assert!(decode_vm_decimal(&trailing, 4).is_err(), "trailing byte");

        // Delta-const timestamps that would overflow `i64` on decode.
        let mut bad = vec![TS_MODE_DELTA_CONST];
        bad.extend_from_slice(&i64::MAX.to_le_bytes());
        bad.extend_from_slice(&1i64.to_le_bytes());
        bad.push(VAL_MODE_CONST);
        bad.extend_from_slice(&1.0f64.to_bits().to_le_bytes());
        assert!(decode_vm_decimal(&bad, 3).is_err(), "timestamp overflow");

        // A value delta that would overflow `i64` on decode.
        let mut bad = vec![TS_MODE_CONST];
        bad.extend_from_slice(&T0.to_le_bytes());
        bad.extend_from_slice(&[VAL_MODE_DELTA, 0]);
        bad.extend_from_slice(&i64::MAX.to_le_bytes());
        put_varint64(&mut bad, zigzag64(1));
        assert!(decode_vm_decimal(&bad, 3).is_err(), "value overflow");

        // An unknown scale, and unknown sub-stream modes.
        let mut bad = vec![TS_MODE_CONST];
        bad.extend_from_slice(&T0.to_le_bytes());
        bad.extend_from_slice(&[VAL_MODE_DELTA_CONST, 9]);
        bad.extend_from_slice(&0i64.to_le_bytes());
        put_varint64(&mut bad, zigzag64(1));
        assert!(decode_vm_decimal(&bad, 2).is_err(), "scale");
        assert!(decode_vm_decimal(&[9, 0], 1).is_err(), "timestamp mode");
        let mut bad = vec![TS_MODE_CONST];
        bad.extend_from_slice(&T0.to_le_bytes());
        bad.push(9);
        assert!(decode_vm_decimal(&bad, 1).is_err(), "value mode");
    }

    /// A v4 chunk is never larger than the v3 `0x11` one holding the same samples.
    #[test]
    fn vm_decimal_chunk_is_never_larger_than_gorilla() {
        let mut lcg = 1u64;
        let mut next = move || {
            lcg = lcg.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            lcg >> 33
        };
        for n in [1usize, 2, 3, 4, 17, 1024] {
            for step in [STEP, 1, 60_000_000_000, -15_000_000_000] {
                let ts: Vec<i64> = (0..n as i64).map(|i| T0 + i * step).collect();
                let shapes = [
                    vec![1.0; n],
                    (0..n).map(|i| 100.0 + i as f64 * 0.5).collect(),
                    (0..n).map(|i| i as f64).collect(),
                    (0..n).map(|_| (next() % 1_000_000) as f64 / 100.0).collect(),
                    (0..n).map(|_| (next() % 9_007_199_254_740_992) as f64).collect(),
                    (0..n).map(|_| f64::from_bits(next())).collect(),
                    (0..n).map(|_| 1e15 + (next() % 1000) as f64 * 1e-6).collect(),
                ];
                for vals in shapes {
                    for (codec, raw) in encode_univariate_candidates(&ts, &vals) {
                        assert_eq!(bits(&decode_uni(codec, &raw, n).1), bits(&vals));
                    }
                    let (v4, v3) = (stored_v4(&ts, &vals), stored_v3(&ts, &vals));
                    assert!(v4 <= v3, "n={n} step={step}: stored {v4} > v3 {v3}");
                }
            }
        }
    }
}
