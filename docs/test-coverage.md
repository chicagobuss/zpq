# Test coverage

Summary of CI verification workflows. The check tiers are in [../tools/check/README.md](../tools/check/README.md).

CI runs two verification workflows:

- [`.github/workflows/verify.yml`](../.github/workflows/verify.yml) builds the default CLI, the SQL-free CLI
  (`-Dsql=false`), and the Lambda bootstrap; verifies generated CLI docs, release-archive doc coverage, and grammar
  sync; runs CLI inspection tests, unit tests, Lambda integration tests, cross-implementation PyArrow smoke checks, and
  the `apache/parquet-testing` conformance corpus; and identity-checks the Lambda artifact.
- [`.github/workflows/platform-gate.yml`](../.github/workflows/platform-gate.yml) runs native check shards across
  `ubuntu-24.04`, `ubuntu-24.04-arm`, `macos-15` (Apple silicon), and `macos-15-intel` (four GATE shards on Intel macOS;
  remaining shards are pilot-only, and ClickBench is excluded on GitHub runners), plus release packaging verification.
