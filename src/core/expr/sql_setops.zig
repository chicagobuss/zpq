//! Splits `SELECT ... UNION [ALL] | INTERSECT | EXCEPT SELECT ...` into its SELECTs and the tree DuckDB combines them
//! with, as text: each branch then goes through the ordinary one-SELECT frontend, and the CLI combines their results
//! (`engine/setops.zig`). The text carries no comments (`stripComments` ran first), so a keyword is a word outside quotes
//! and parentheses.
//!
//! DuckDB's grammar: INTERSECT binds tighter than UNION and EXCEPT, which associate to the left; a trailing
//! ORDER BY / LIMIT / OFFSET belongs to the whole result, and an earlier branch must be parenthesized to carry its own.
const std = @import("std");

/// How deep the text passes that recurse on nesting (parenthesized set operations, CTEs and derived tables, `position(` and
/// `TRY_CAST(`) go before they refuse as `QueryTooDeep`: the parser's own stack (`LP_PARSER_STACK_LIMIT`), which no query
/// that nests deeper than this reaches the walks after.
pub const max_nesting: usize = 1000;

pub fn eql(a: []const u8, comptime lower: []const u8) bool {
    return std.ascii.eqlIgnoreCase(a, lower);
}

pub fn isWord(ch: u8) bool {
    return std.ascii.isAlphanumeric(ch) or ch == '_' or ch == '$';
}

pub fn startsWord(sql: []const u8, i: usize) bool {
    return isWord(sql[i]) and (i == 0 or !isWord(sql[i - 1]));
}

pub fn wordAt(sql: []const u8, i: usize) []const u8 {
    var e = i;
    while (e < sql.len and isWord(sql[e])) e += 1;
    return sql[i..e];
}

pub fn nextWord(sql: []const u8, from: usize) struct { word: []const u8, end: usize } {
    var s = from;
    while (s < sql.len and std.ascii.isWhitespace(sql[s])) s += 1;
    const w = wordAt(sql, s);
    return .{ .word = w, .end = s + w.len };
}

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
