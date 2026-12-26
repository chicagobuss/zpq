/// Rows per row group of a written answer. A bigger answer is cut at these fixed boundaries, never by `-j` or memory,
/// so its row groups' columns encode on every worker and its readers can split it the same way; a smaller one is the
/// single row group it always was.
pub const answer_rg_rows: usize = 1 << 17;
