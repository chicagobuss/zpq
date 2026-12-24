# Writing Parquet to S3 and Azure Blob Storage

`zpq` streams Parquet output directly to Amazon S3, S3-compatible object stores, and Azure Blob Storage via CLI `-o`, AWS Lambda (`output_url`), and `libzpq` (`output_url`). Only Parquet is supported for remote destinations; requesting JSONL, JSON, CSV, or Arrow fails before the query runs (`BadArgs`, exit `2`: `writing <format> to S3 or Azure is not supported; use Parquet output`). Writing to the same destination as any input is refused before reading or writing (`InputOutputSame`, exit `2`) across joins, CTEs, `UNION`s, globs, and cross-scheme Azure URLs; historical `?snapshot=` / `?versionid=` inputs targeting the live key remain allowed.

Supported destination schemes:

- **S3 / S3-compatible:** `s3://<bucket>/<key>`
- **Azure Blob Storage:** `az://`, `azure://`, `abfs://`, `abfss://`, and `https://<account>.blob.core.*/<container>/<blob>` (optional inline SAS query; `?snapshot=...` and `?versionid=...` are refused with `BadOutputUrl`, malformed inline SAS with `DamagedAzureSas` without printing the token).

## Atomicity, failures, and cleanup

- **Nothing becomes visible until commit.** Outputs smaller than 8 MiB buffer and publish with a single `PutObject` (S3) or `Put Blob` (Azure). Larger outputs stream as uncommitted S3 multipart parts (`CreateMultipartUpload`, `UploadPart`, `CompleteMultipartUpload`) or Azure uncommitted blocks (`Put Block`, `Put Block List`). Existing objects keep their previous version until commit succeeds.
- **Query failures abort and leave no object.** On a query failure after parts have been uploaded, `zpq` exits non-zero, sends `AbortMultipartUpload` on S3, and leaves no destination object (or preserves the previous object on overwrite). If `AbortMultipartUpload` fails, the warning includes the `upload_id` for manual cleanup. On Azure, Blob Storage has no call to abort an upload: a write that fails after starting leaves uncommitted blocks behind (for example, 6 blocks of 8 MiB), which never become visible as a blob and are discarded automatically after 7 days.
- **Lost replies:**
  - **Lost `CreateMultipartUpload` reply (S3):** `zpq` does not list or guess unknown upload IDs to abort (so concurrent writers to the same key are never disturbed); it logs a warning that an open upload may remain for the key until a bucket lifecycle rule aborts it.
  - **Lost `CompleteMultipartUpload` reply (S3):** if `HEAD` matches the upload's multipart MD5 ETag, `zpq` aborts its own upload ID (never deleting the key) and rechecks `HEAD`; only if the second `HEAD` still matches does it report success. Otherwise (or when the ETag is non-MD5, such as SSE-KMS, or if the abort fails) it fails and warns that the object may already be complete and should be checked before re-running.
  - **Lost `Put Block List` reply (Azure):** there is no post-check; `zpq` fails and warns that the blob may already be complete and should be checked before re-running.
- **Ctrl-C (`SIGINT`) and crashes leave unfinished uploads.** `zpq` has no `SIGINT` cleanup handler: an abrupt kill (Ctrl-C or `kill -9`) skips cleanup and leaves open S3 parts behind (no object becomes visible); Azure discards uncommitted blocks after 7 days. **Configure an S3 bucket lifecycle rule with `AbortIncompleteMultipartUpload`** (for example, after 1 day) to clean up orphaned parts.
- **Output bytes.** For the same options (including `--max-memory`), written Parquet bytes are independent of `-j` and match local `-o` output. Changing `--max-memory` can change row-group boundaries and therefore file size.
- **What has been tested live vs. stand-in only:**
  - *Tested live on Cloudflare R2 and RustFS (S3):* single `PutObject`, multipart upload, byte-equality with local `-o` at `-j 1` and `-j 8`, readback parity (DuckDB and zpq), abort on mid-stream query error, overwrite sentinel preservation, `SIGINT`/`SIGKILL` residue, and `--max-memory 40MB`.
  - *Stand-in tests only (not yet run against a live store):* Azure Blob Storage, S3 Express One Zone, lost `CreateMultipartUpload` / `CompleteMultipartUpload` / `Put Block List` replies, failed `AbortMultipartUpload` warnings, and memory-driven query retry aborts after staged parts.

## Required permissions and credentials

### Amazon S3 and S3-compatible stores

- **Required:** `s3:PutObject` (covers `PutObject`, `CreateMultipartUpload`, `UploadPart`, `CompleteMultipartUpload`) and `s3:AbortMultipartUpload`.
- **Recommended for lost-response recovery:** `s3:GetObject` (`HEAD` ETag verification after a lost `CompleteMultipartUpload` reply).
- **S3 Express One Zone directory buckets:** add `s3express:CreateSession` (`ReadWrite`); `zpq` sends per-part `x-amz-checksum-crc32` automatically.
- **Credentials:** `S3_*` variables override `AWS_*` (`ACCESS_KEY_ID`, `SECRET_ACCESS_KEY`, `SESSION_TOKEN`, `REGION`), plus `S3_ENDPOINT_URL` for S3-compatible endpoints. Path-style addressing is enabled automatically when `S3_ENDPOINT_URL` is set and on AWS Lambda.

### Azure Blob Storage

- **Entra / Bearer token (`AZURE_STORAGE_ACCESS_TOKEN` or `AZURE_ACCESS_TOKEN`):** `Storage Blob Data Contributor` (or `Microsoft.Storage/storageAccounts/blobServices/containers/blobs/write`).
- **SAS token (inline `?sv=...`, `AZURE_STORAGE_SAS_TOKEN`, or connection string):** create (`c`) and write (`w`) permissions (`sp=cw`, or `sp=rcw` when also reading). Inline SAS tokens are stripped and redacted from diagnostics, `--summary=json`, and Lambda/`libzpq` JSON responses.
- **SharedKey (`AZURE_STORAGE_KEY`, `AZURE_STORAGE_ACCOUNT_KEY`, or `AZURE_STORAGE_CONNECTION_STRING`):** account key with write access to the container.
- **Custom or local endpoints:** `AZURE_STORAGE_ENDPOINT` with `AZURE_STORAGE_ACCOUNT` (or `AZURE_STORAGE_ACCOUNT_NAME`).

## Limits and timeouts

- **Part / block size:** 8 MiB (`8,388,608` bytes); the final part or block may be smaller.
- **Maximum size:** 10,000 parts on S3 (~80 GiB at 8 MiB/part) and 50,000 blocks on Azure (~400 GiB at 8 MiB/block). Exceeding the limit fails with `PartNumberOverflow`.
- **Concurrency and memory:** Up to 8 concurrent part uploads per connection pool. Staging buffers, in-flight part bodies, and upload worker arenas count against `--max-memory`, with in-flight part bytes bounded to `min(128 MiB, max(8 MiB, max_memory / 8))`. Control-plane requests (`CreateMultipartUpload`, `CompleteMultipartUpload`, `AbortMultipartUpload`) use a small separate arena so aborts remain possible when the query budget is exhausted.
- **Timeouts:** Controlled by `ZPQ_S3_*_TIMEOUT_MS` (see `docs/lambda-and-s3.md`), including `ZPQ_S3_COMPLETE_TIMEOUT_MS` (default `900000` ms / 15 min) for `CompleteMultipartUpload`.
- **Cloudflare R2 with a small `--max-memory`:** On Cloudflare R2, writing a 60 MB Parquet file with `--max-memory 40MB` (which limits the upload to 2 concurrent connections) took a median of 29–49 s across 25 runs (up to 186 s, 0 failures) due to TCP stalls and retries, versus 3.9–4.3 s median without a memory limit. In a 10-round alternating control on the same bucket, file, and 8 MiB part size, `boto3` was at least as slow with few connections: 2 connections took a median of 51 s (up to 266 s), and 1 connection hit the 300 s limit in 8 of 10 runs (median 301 s). Raising `--max-memory` (or leaving it unset when memory permits) gives the upload pool more concurrent connections (up to 8 parts in flight) so more connections share the upload and complete without those stalls.

## What differs from 0.6.4

- **New query engine and Azure output:** Remote Parquet writes via CLI `-o`, Lambda, and `libzpq` run on the new engine across its full SQL surface and Parquet writer options, and now support Azure Blob Storage alongside S3 (with automatic SAS redaction).
- **Upload memory counted in `--max-memory`:** Part staging and in-flight buffers draw from `--max-memory` instead of sitting outside the query memory ledger, and memory-driven retries abort any prior uncommitted upload before the next attempt (stand-in tested).
- **Diagnostics:** Failed control-plane and part requests report the HTTP status and store error code without leaking SAS parameters; Lambda and `libzpq` write responses include `bytes_out`, `mp_await`, and `mp_complete`.
