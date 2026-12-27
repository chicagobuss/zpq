# Errors in damaged files

A query over a damaged file reports the same error at every `-j`:

- **The first one in the order of the input counts:** the files in their order, then the row groups in a file, then the
  rows in a row group. Workers may come across a later one first. It isn't reported before all earlier row groups have
  been read without an error.
- **Only what the query needs can fail.** Damage in a column it doesn't read, in a row group or page that is ruled out, or
  in a row that the `WHERE` rejects and whose other columns are therefore not wanted, may go unnoticed. The same goes for
  rows that a `LIMIT` no longer needs. See [validation and skipped data](output-format.md#validation-and-skipped-data).
- **It says where:** the file, the row group, the column and the page, counted from 0 with the dictionary page included:

```text
zpq query: cannot decode input file sales.parquet
  row group 0, column `amount`, page 2:
  the page's encoded data is invalid (UnexpectedPage)
```

Rows printed before the error are correct. The exit code says that the answer isn't complete.
