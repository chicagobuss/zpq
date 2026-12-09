//! How the digits of a SQL number read, for the expression lexer and the filter parser alike.

/// Where the digits at `from` end: a run of digits that may hold a `_` between two of them (`1_000`), as DuckDB reads one.
pub fn digitsEnd(t: []const u8, from: usize) usize {
    var i = from;
    while (i < t.len and (isDigit(t[i]) or (t[i] == '_' and i > from and isDigit(t[i - 1]) and i + 1 < t.len and isDigit(t[i + 1])))) i += 1;
    return i;
}

fn isDigit(c: u8) bool {
    return c >= '0' and c <= '9';
}
