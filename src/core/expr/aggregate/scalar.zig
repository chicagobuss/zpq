const text_order = @import("../../bytes.zig");
pub const prefix16 = text_order.prefix16;
/// The INT64 lane's form of an unsigned 64-bit value `x` (0 <= x < 2^64): its low 64 bits. By truncation, never an
/// `@intCast` to u64: that narrowing of an unwrapped `?i128`, bit-cast and widened back, was folded to `x` itself by
/// the optimizer (ReleaseFast and ReleaseSafe; Debug was right), so a value of 2^63 and up reached an INT64 column
/// unconverted. No range assertion either: it would hand the optimizer the same fact.
pub fn u64Lane(x: i128) i64 {
    return @bitCast(@as(u64, @truncate(@as(u128, @bitCast(x)))));
}

// ============================================================
// SIMD inner loops (C4.y).
//
// Selection-vector aware reductions over numeric arrays. Per-64-row
// block dispatch:
//
//   - sel word == ~0  (all 64 active)  → SIMD vector fold
//   - sel word == 0   (none active)    → skip
//   - sel word mixed                   → scalar bit-walk
//
// Block-level dispatch beats per-lane masking on real workloads:
// it avoids @select / vector-mask construction for the common case
// where filters bin large contiguous regions in or out (typical for
// stat-pruned and time-clustered data). The mixed case is the only
// expensive branch and it uses ctz to skip directly to set bits.
//
// Vector lane count: 4 for both i64 and f64 — fits a 32-byte AVX2
// ymm register; 64-row blocks unroll to 16 SIMD ops. Wider would
// need AVX-512 which Lambda x86_64 may or may not provide.
// ============================================================
