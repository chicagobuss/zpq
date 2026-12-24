//! What every kind of statement says in the same words in its `--summary=json` line.

/// How the input's bytes that were copied as they are got into the output.
pub fn writeByteCopy(w: anytype, copied: u64, kernel: u64, pad: u64) !void {
    // The kernel's bytes were shared with the input or copied without coming by here; nothing can tell which.
    const path = if (kernel == copied) "range_copy" else if (kernel == 0) "write" else "mixed";
    try w.print(",\"byte_copy\":{{\"bytes\":{d},\"kernel_bytes\":{d},\"written_bytes\":{d},\"pad_bytes\":{d},\"path\":\"{s}\"}}", .{
        copied, kernel, copied - kernel, pad, path,
    });
}
