# Manifest-Only Archive Recovery Runbook

This runbook covers one archive state: a manifest JSON exists for a SEC period,
but the matching ZIP object is missing.

The archive in the `insider-trade-sec-archive` R2 bucket is the permanent SEC
archive and system of record. Manifests and archive objects are immutable.
Never delete, overwrite, or rewrite a manifest or an existing ZIP object to
make a recovery pass.

## Current automatic behavior

`main.py::_verify_archive_integrity()` checks the archive before a COMPLETED
Neon period is skipped. It verifies that:

- the period in the manifest matches the requested period;
- required metadata is present and valid (`source`, `sha256`,
  `validation_status`, `retrieved_at`, `archive_path`, `file_size_bytes`);
- the ZIP size and SHA-256 match the manifest;
- the ZIP is structurally valid and all entries pass CRC validation.

A manifest without a ZIP is an incomplete archive. On the next historical
acquisition run, the code downloads the official SEC ZIP for the period and
calls the archive backend `put()`.

Before `put()` writes any missing ZIP, it validates the existing manifest with
the same contract as `_verify_archive_integrity()`: period identity,
`source == SEC`, `validation_status == validated`, a 64-character hex `sha256`
that equals the incoming ZIP SHA-256, a valid ISO-8601 `retrieved_at`, a
non-empty `archive_path`, and a positive `file_size_bytes` that equals the
incoming ZIP size. It also rejects a manifest that is not valid JSON or has
wrong field types.

- If the existing manifest is fully valid and its SHA-256 and size match the
  incoming ZIP, `put()` restores only the missing ZIP. The manifest is not
  rewritten and stays byte-for-byte unchanged.
- If any field is missing, malformed, inconsistent, or does not match the
  incoming ZIP, `put()` raises `ArchiveIntegrityError`. It does not upload the
  ZIP, does not rewrite or delete the manifest, and stops the run. The period
  stays retryable and no Neon state changes.

An orphan ZIP (a ZIP with no manifest) is also validated before any manifest is
created. A matching SHA-256 alone is not enough. Acquisition opens the ZIP,
rejects an empty archive, and runs `ZipFile.testzip()` so every entry must pass
CRC validation. A malformed ZIP, a decompression error, or a CRC failure raises
`ArchiveIntegrityError` (an `ArchiveError`). Both archive backends apply the same
check in `put()`, so a corrupt orphan ZIP can never become a permanent archive
from a checksum match alone.

The invalid orphan ZIP is preserved. Acquisition stops with a clear
operator-actionable error and does not call `delete_incomplete_archive()`, does
not delete the object, and does not fall back to a SEC download that could hide
the object.

Do not call `delete_incomplete_archive()`, delete the manifest, delete the
orphan ZIP, or bypass the immutability check to work around a failed
validation.

## Safe operator procedure

Use this procedure only when automatic recovery has stopped, for example when
the SEC source ZIP no longer matches the manifest SHA-256, the manifest is
malformed, or an orphan ZIP is invalid.

1. Stop automated historical acquisition for the affected period.
2. Identify the manifest key for the period, for example
   `sec-archives/<PERIOD>.json` in `insider-trade-sec-archive`.
3. Read the manifest and confirm:
   - `period` matches the target period;
   - `sha256` is a 64-character lowercase hex value;
   - `source` is `SEC` and `validation_status` is `validated`;
   - `retrieved_at` is a valid ISO-8601 timestamp;
   - `archive_path` is present and nonzero;
   - `file_size_bytes` is a positive integer.
   If any field is missing or malformed, stop and escalate to the archive
   owner. Do not edit the manifest.
4. Obtain the original SEC quarterly ZIP for that period from a trusted copy
   or the SEC source. Record where it came from.
5. Compute the SHA-256 of the candidate ZIP locally and compare it byte for
   byte with the manifest `sha256` and `file_size_bytes`.
6. If the SHA-256 and size match and the manifest is valid, upload only the
   missing ZIP object to the exact key under the bucket prefix, using a
   conditional create so an existing object can never be overwritten. With the
   AWS CLI against the R2 S3 endpoint:

   ```bash
   sha256sum <LOCAL_PERIOD>.zip
   aws s3api put-object \
     --endpoint-url "$SEC_ARCHIVE_ENDPOINT_URL" \
     --bucket "$SEC_ARCHIVE_BUCKET" \
     --key "sec-archives/<PERIOD>.zip" \
     --body "<LOCAL_PERIOD>.zip" \
     --if-none-match "*"
   ```

   Do not upload or rewrite `<PERIOD>.json`. Do not use a command that
   replaces an existing object.
7. Verify the restored archive with the normal read path and integrity check.
   The ZIP must exist with the original manifest and pass SHA-256, size, and
   ZIP structure verification. Keep the operator record of the source, local
   SHA-256, upload result, and verification result.
8. Re-run historical acquisition for the period. A Neon COMPLETED period is
   skipped only after archive verification passes. If verification still
   fails, stop again.
9. If the candidate ZIP does not match the manifest SHA-256, or the manifest
   itself is malformed, stop. Do not create a replacement ZIP, do not edit or
   delete the manifest, and do not disable immutability. Escalate to the
   archive owner for a controlled repair decision with an explicit change
   record and a backup or restore plan. Leave Neon ingestion state unchanged
   and keep the period retryable.

An orphan ZIP that fails ZIP structure validation must stay in place until the
archive owner reviews it. Do not delete it to make acquisition pass. Escalate
with the object key, its size and SHA-256, and the acquisition error message.
