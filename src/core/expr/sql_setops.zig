//! SQL string-literal quote scanning helper.
/// Past the quoted text that starts at `sql[at]` (a doubled quote is one inside it).
pub fn quotedEnd(sql: []const u8, at: usize) usize {
    const q = sql[at];
    var i = at + 1;
    while (i < sql.len) : (i += 1) {
        if (sql[i] == q) {
            if (i + 1 < sql.len and sql[i + 1] == q) {
                i += 1;
                continue;
            }
            return i + 1;
        }
    }
    return sql.len;
}
