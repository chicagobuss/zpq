//! Invariant checks, and the policy for which kind to use where.
//!
//! Two tiers. The choice between them is deliberate, because we ship
//! ReleaseFast everywhere (so `std.debug.assert` is stripped from the
//! binary strangers actually run):
//!
//!   * `assert(cond)` — a *programmer* invariant: false only when zpq
//!     violated its own internal contract. Wraps `std.debug.assert`,
//!     so it fires under Debug / ReleaseSafe (unit tests, the decode
//!     fuzzer, CI) and is **stripped under ReleaseFast**. Use freely on
//!     hot internal paths where an always-on check would cost — it
//!     guards our own runs, documents the invariant, and gives the
//!     fuzzer a tripwire. It does **not** protect the field.
//!
//!   * always-on `error` returns — for any invariant whose violation
//!     would emit *corrupt output* or mishandle *hostile input*. These
//!     must survive into the ReleaseFast binary, so they are
//!     never asserts; they are `if (!cond) return error.X`. The write
//!     path's footer/row-group consistency guard is the canonical case:
//!     a footer that disagrees with the emitted bytes is corrupt output,
//!     and strict readers reject it. That class must fail loudly in every
//!     build.
//!
//! Rule of thumb: if user input can trigger it, it's an `error`; if only
//! internal code can, it's an `assert`. When unsure, make it an error.

const std = @import("std");
/// Debug/ReleaseSafe-only programmer-invariant assert. Stripped under
/// ReleaseFast — never use for anything reachable by user input.
pub inline fn assert(ok: bool) void {
    std.debug.assert(ok);
}
