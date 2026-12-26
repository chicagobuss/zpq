//! Fixed payload storage funded by the caller before decoding. Reader scratch never owns these bytes.
pub const Chunk = struct {
    buffer: []u8,
    used: usize = 0,

    pub fn take(c: *Chunk, n: usize) error{PageLargerThanChunk}![]u8 {
        if (n > c.buffer.len - c.used) return error.PageLargerThanChunk;
        const out = c.buffer[c.used..][0..n];
        c.used += n;
        return out;
    }

    pub fn contains(c: *const Chunk, value: []const u8) bool {
        if (value.len == 0) return true;
        const base = @intFromPtr(c.buffer.ptr);
        const ptr = @intFromPtr(value.ptr);
        return ptr >= base and ptr - base <= c.used and value.len <= c.used - (ptr - base);
    }
};
