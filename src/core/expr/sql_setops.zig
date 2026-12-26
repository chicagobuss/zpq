//! Splits `SELECT ... UNION [ALL] | INTERSECT | EXCEPT SELECT ...` into its SELECTs and the tree DuckDB combines them
//! with, as text: each branch then goes through the ordinary one-SELECT frontend, and the CLI combines their results
//! (`engine/setops.zig`). The text carries no comments (`stripComments` ran first), so a keyword is a word outside quotes
//! and parentheses.
//!
//! DuckDB's grammar: INTERSECT binds tighter than UNION and EXCEPT, which associate to the left; a trailing
//! ORDER BY / LIMIT / OFFSET belongs to the whole result, and an earlier branch must be parenthesized to carry its own.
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
