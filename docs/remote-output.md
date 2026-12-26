# Writing Parquet to S3 and Azure Blob Storage

Use CLI `-o` to write a SELECT or flag query straight to Amazon S3, an S3-compatible store or Azure Blob Storage.
Only Parquet can go to a remote destination. JSONL, JSON, CSV and Arrow give exit 2 before execution
(`zpq query: only Parquet can be written to a remote destination`).

In Lambda and libzpq, use a structured request (`inputs` with rows, `aggregate`, or `group_by`) and `output_url`.
Do not combine `output_url` with `sql`, a worker plan, a non-query `operation`, or an Arrow stream. A trace needs
its own destination.
A `profile_url` that names an input or output is refused with `ProfileUrlConflict`.

The CLI refuses an output that names any input (`InputOutputSame`, exit 2). This includes both sides of
a join, CTEs, UNION arms, glob matches and different Azure URL forms for the same blob. An input pinned to
a snapshot or version can still be read while writing the live key.

Supported destination schemes:

- **S3 / S3-compatible:** `s3://<bucket>/<key>`
- **Azure Blob Storage:** `az://`, `azure://`, `abfs://`, `abfss://`, and `https://<account>.blob.core.*/<container>/<blob>` (optional inline SAS query; `?snapshot=...` and `?versionid=...` are refused with `BadOutputUrl`, malformed inline SAS with `DamagedAzureSas` without printing the token).

## Atomicity, failures, and cleanup

- **Nothing becomes visible until commit.** Outputs smaller than 8 MiB buffer and publish with a single `PutObject` (S3) or `Put Blob` (Azure). Outputs of 8 MiB or more stream as uncommitted S3 multipart parts (`CreateMultipartUpload`, `UploadPart`, `CompleteMultipartUpload`) or Azure uncommitted blocks (`Put Block`, `Put Block List`). Existing objects keep their previous version until commit succeeds.
- **Failure before commit.** On a query failure after parts have been uploaded, `zpq` exits non-zero, sends `AbortMultipartUpload` on S3, and leaves no destination object (or preserves the previous object on overwrite). If `AbortMultipartUpload` fails, the warning includes the `upload_id` for manual cleanup. On Azure, Blob Storage has no call to abort an upload: a write that fails after starting leaves uncommitted blocks behind (for example, 6 blocks of 8 MiB), which never become visible as a blob and are discarded automatically after 7 days.
- **Completion errors.** On S3, HTTP 200 alone does not confirm `CompleteMultipartUpload`. zpq checks the XML result for the key and ETag and rejects an `Error` element even when it has a namespace prefix.
- **Lost replies:**
  - **Lost `CreateMultipartUpload` reply (S3):** `zpq` does not list or guess unknown upload IDs to abort (so concurrent writers to the same key are never disturbed); it logs a warning that an open upload may remain for the key until a bucket lifecycle rule aborts it.
  - **Lost `CompleteMultipartUpload` reply (S3):** zpq checks the object's multipart MD5 ETag with `HEAD`, attempts to abort only its own upload ID and checks again after a match. It reports success only if both checks match and the abort succeeded or the upload was already gone. If completion is uncertain, check the object before retrying. Recovery by ETag requires plain MD5 part ETags.
  - **Lost `Put Block List` reply (Azure):** there is no post-check; `zpq` fails and warns that the blob may already be complete and should be checked before re-running.
- **Ctrl-C (`SIGINT`) and crashes can leave unfinished uploads.** `zpq` has no `SIGINT` cleanup handler: an abrupt kill (Ctrl-C or `kill -9`) skips cleanup and can leave open S3 parts behind. If completion was already sent, check the object before retrying. Azure discards uncommitted blocks after 7 days. **Configure an S3 bucket lifecycle rule with `AbortIncompleteMultipartUpload`** (for example, after 1 day) to clean up orphaned parts.
- **Output bytes.** For the same options (including `--max-memory`), written Parquet bytes are independent of `-j` and match local `-o` output. Changing `--max-memory` can change row-group boundaries and therefore file size.
- **Coverage of the upload tests:**
  - *Tested live on Cloudflare R2 and RustFS (S3):* single `PutObject`, multipart upload, byte-equality with local `-o` at `-j 1` and `-j 8`, readback parity (DuckDB and zpq), abort on mid-stream query error, overwrite sentinel preservation, `SIGINT`/`SIGKILL` residue, and `--max-memory 40MB`.
  - *Tests with a stand-in store:* Azure Blob Storage, S3 Express One Zone, lost `CreateMultipartUpload` / `CompleteMultipartUpload` / `Put Block List` replies, failed `AbortMultipartUpload` warnings, and memory-driven query retry aborts after staged parts.

## Required permissions and credentials

### Amazon S3 and S3-compatible stores

- **Required:** `s3:PutObject` (covers `PutObject`, `CreateMultipartUpload`, `UploadPart`, `CompleteMultipartUpload`) and `s3:AbortMultipartUpload`.
- **Recommended for lost-response recovery:** `s3:GetObject` (`HEAD` ETag verification after a lost `CompleteMultipartUpload` reply).
- **S3 Express One Zone directory buckets:** add `s3express:CreateSession` (`ReadWrite`); `zpq` sends per-part `x-amz-checksum-crc32` automatically.
- **Credentials:** if `S3_ACCESS_KEY_ID` is set, zpq takes the key, `S3_SECRET_ACCESS_KEY` and `S3_SESSION_TOKEN` from
  the `S3_*` variables only, and the region from `S3_REGION`, or else from `AWS_REGION`. If it isn't, they come from the
  `AWS_*` variables of the same names, and `AWS_REGION` goes before `S3_REGION`. `S3_ENDPOINT_URL` names an
  S3-compatible endpoint. Path-style addressing is enabled automatically when `S3_ENDPOINT_URL` is set, on AWS Lambda,
  and for dotted bucket names; S3 Express One Zone directory buckets use virtual-hosted addressing.

### Azure Blob Storage

- **Entra / Bearer token (`AZURE_STORAGE_ACCESS_TOKEN` or `AZURE_ACCESS_TOKEN`):** `Storage Blob Data Contributor` (or `Microsoft.Storage/storageAccounts/blobServices/containers/blobs/write`).
- **Entra ID service principal:** `AZURE_TENANT_ID`, `AZURE_CLIENT_ID`, `AZURE_CLIENT_SECRET`, and optional `AZURE_AUTHORITY_HOST`.
- **Managed Identity:** `IDENTITY_ENDPOINT` and `IDENTITY_HEADER`, or `AZURE_IMDS_ENDPOINT`.
- **SAS token (inline `?sv=...`, `AZURE_STORAGE_SAS_TOKEN`, or connection string):** create (`c`) and write (`w`) permissions (`sp=cw`, or `sp=rcw` when also reading). Inline SAS tokens are stripped and redacted from diagnostics, `--summary=json`, and Lambda/`libzpq` JSON responses.
- **SharedKey (`AZURE_STORAGE_KEY`, `AZURE_STORAGE_ACCOUNT_KEY`, or `AZURE_STORAGE_CONNECTION_STRING`):** account key with write access to the container.
- **Anonymous access:** `AZURE_STORAGE_ANONYMOUS` or `AZURE_NO_SIGN_REQUEST` (for public read-only containers).
- **Custom or local endpoints:** `AZURE_STORAGE_ENDPOINT` with `AZURE_STORAGE_ACCOUNT` (or `AZURE_STORAGE_ACCOUNT_NAME`).

## Limits and timeouts

- **Part / block size:** 8 MiB (`8,388,608` bytes); the final part or block may be smaller.
- **Maximum size:** 10,000 parts on S3 (78.125 GiB at 8 MiB/part) and 50,000 blocks on Azure (390.625 GiB at 8 MiB/block). Exceeding the limit fails with `PartNumberOverflow`.
- **Concurrency and memory:** Up to 8 concurrent part uploads per connection pool. Staging buffers and in-flight part bodies count against `--max-memory`, with in-flight part bytes bounded to `min(128 MiB, max(8 MiB, max_memory / 8))`. Per-request HTTP/SigV4 upload worker scratch arenas stay off the ledger so in-flight parts can sign, send, and retry to free counted buffers. Control-plane requests (`CreateMultipartUpload`, `CompleteMultipartUpload`, `AbortMultipartUpload`) use a small separate arena so aborts remain possible when the query budget is exhausted.
- **Timeouts:** Controlled by `ZPQ_S3_*_TIMEOUT_MS` and `ZPQ_AZURE_*` overrides (see [lambda-and-s3.md](lambda-and-s3.md)), including `ZPQ_S3_COMPLETE_TIMEOUT_MS` (default `900000` ms / 15 min) for `CompleteMultipartUpload`.
- **Small budgets.** With `--max-memory 40MB`, the in-flight limit is 8 MiB, enough for one full part. This can slow uploads on connections that stall, as observed on Cloudflare R2. Increase the budget when memory permits.

## What differs from 0.6.4

- **Azure output:** CLI queries and structured write requests can now target Azure Blob Storage alongside S3. Diagnostics redact inline SAS tokens.
- **Upload memory counted in `--max-memory`:** Part staging and in-flight buffers draw from `--max-memory` instead of sitting outside the query memory ledger, and memory-driven retries abort any prior uncommitted upload before the next attempt (stand-in tested).
- **Diagnostics:** Failed control-plane and part requests report the HTTP status and store error code without leaking SAS parameters; Lambda and `libzpq` write responses include `bytes_out`, `mp_await`, and `mp_complete`.
