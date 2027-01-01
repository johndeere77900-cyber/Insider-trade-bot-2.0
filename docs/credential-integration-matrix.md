# Credential Integration Matrix

This matrix records the GitHub Actions credential wiring state. Secret values
are never stored in this repository. Only secret names and verification levels
are recorded.

## Repository secrets (metadata only)

| Secret name | Present |
| --- | --- |
| DATABASE_READ_ONLY_URL | yes |
| DATABASE_URL | yes |
| R2_ACCESS_KEY_ID | yes |
| R2_BUCKET_NAME | yes |
| R2_ENDPOINT | yes |
| R2_READ_ONLY_ACCESS_KEY_ID | yes |
| R2_READ_ONLY_SECRET_ACCESS_KEY | yes |
| R2_SECRET_ACCESS_KEY | yes |
| SEC_USER_AGENT | yes |

No GitHub deployment environments are configured.

## Service matrix

| Service | Credential requirement | Existing configuration | Workflow reference | Verification status |
| --- | --- | --- | --- | --- |
| Neon | Read-only DB URL | `DATABASE_READ_ONLY_URL` present | `archive-pointer-population.yml`, `archive-pointer-reconciliation-readonly.yml`, `postgres-provenance-verification.yml`, `r2-readonly-verification.yml` | Secret name exists and is referenced. Authentication and identity are verified only when a read-only workflow runs successfully. |
| Neon | Write-capable DB URL | `DATABASE_URL` present | `archive-pointer-population.yml` (execute mode only), `agent-diagnostic.yml` | Secret name exists and is referenced. Used only in explicitly authorized execute paths. |
| R2 | Read-only access key + secret | `R2_READ_ONLY_ACCESS_KEY_ID`, `R2_READ_ONLY_SECRET_ACCESS_KEY` present | `archive-pointer-population.yml`, `normalized-r2-readonly-verification.yml`, `normalized-r2-export.yml`, `sec-date-diagnostics-readonly.yml` | Secret names exist and are referenced. Authentication is verified only when a read-only workflow runs successfully. |
| R2 | Read/write access key + secret | `R2_ACCESS_KEY_ID`, `R2_SECRET_ACCESS_KEY` present | `historical-sec-backfill.yml`, `historical-sec-smoke.yml`, `r2-integration-test.yml` | Secret names exist and are referenced. No R2 writes are performed by this task. |
| R2 | Bucket name | `R2_BUCKET_NAME` present | most R2 workflows | Secret name exists and is referenced. |
| R2 | Endpoint | `R2_ENDPOINT` present | most R2 workflows | Secret name exists and is referenced. |
| SEC | User-Agent | `SEC_USER_AGENT` present | SEC acquisition workflows | Secret name exists and is referenced. |
| FMP | API key | Not configured as a repository secret | No workflow references FMP | Blocked. Market-data acquisition cannot run in CI until `FMP_API_KEY` is added by the owner. No duplicate secret is created. |
| Lean storage test DB | `LEAN_TEST_DATABASE_URL` | Not configured | `lean-storage-validation.yml` references it | Workflow cannot run until the owner adds a dedicated empty test database secret. |
| Lean storage test bucket | `LEAN_TEST_R2_BUCKET` | Not configured | `lean-storage-validation.yml` references it | Workflow cannot run until the owner adds an isolated test bucket secret. |

## Notes

- Read-only workflows use `DATABASE_READ_ONLY_URL` and the R2 read-only key pair.
- Execute workflows use `DATABASE_URL` and require explicit owner approval and a confirmation token.
- No secret value is printed or stored in this repository.
- FMP and lean-storage test dependencies are external blockers documented here rather than faked.