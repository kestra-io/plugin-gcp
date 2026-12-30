# How to use the Google Cloud Storage plugin

Google Cloud Storage (GCS) provides scalable object storage on Google Cloud Platform. This sub-package provides tasks and triggers to upload, download, list, copy, compose, delete, and generate V4 signed URLs for GCS objects and buckets.

## Authentication

All tasks inherit GCP authentication properties from the common GCP plugin structure. Sensitive credentials should be stored securely using Kestra [secrets](https://kestra.io/docs/concepts/secret), and shared properties can be configured across flows via [plugin defaults](https://kestra.io/docs/workflow-components/plugin-defaults).

Connection properties:
- `serviceAccount` *(optional, secret)*: Service account JSON key used to authenticate against Google Cloud Storage.
- `impersonatedServiceAccount` *(optional, secret)*: Service account email to impersonate.
- `workloadIdentityToken` *(optional, secret)*: External identity token used for Workload Identity Federation.
- `workloadIdentityAudience` *(optional)*: Target audience for Workload Identity Federation.
- `projectId` *(optional)*: Google Cloud project ID.
- `scopes` *(optional)*: OAuth scopes. Defaults to `https://www.googleapis.com/auth/cloud-platform`.
- **ADC fallback**: When `serviceAccount` is not provided, tasks fall back to Application Default Credentials (`GOOGLE_APPLICATION_CREDENTIALS`, Workload Identity, or GCE metadata).
- **Signed URL requirement**: `GenerateSignedUrl` requires signing-capable credentials. Provide a `serviceAccount` JSON key, configure `impersonatedServiceAccount`, or grant `iam.serviceAccounts.signBlob` to the service account when using ADC. Note that user and workload-identity credentials cannot sign URLs directly even with `signBlob`, and URLs signed through IAM `signBlob` (`impersonatedServiceAccount` or metadata-server credentials) are only guaranteed for up to 12 hours instead of the 7-day maximum for service account keys.

## Tasks

- **Upload / Download / Downloads**: Transfer files between Kestra internal storage and `gs://` buckets (with optional CRC32C/MD5 checksum validation on `Download` and `Upload`).
- **List / Copy / Compose / Delete / DeleteList**: Manage objects in buckets, merge multiple objects (`Compose`), or clean up matching prefixes.
- **GenerateSignedUrl**: Generate time-limited V4 signed URLs (`GET`, `PUT`, `POST`, `DELETE`, `HEAD`) for `gs://` objects (via `from` or `bucket` + `blob`) without making buckets public. Durations are capped at the V4 maximum of 7 days for service account keys (12 hours guaranteed via IAM `signBlob`), `POST` URLs automatically include `x-goog-resumable: start`, and required headers are exposed in `headers`.
- **CreateBucket / UpdateBucket / DeleteBucket / CreateBucketIamPolicy**: Manage GCS bucket lifecycle and IAM policies.

## Triggers

- **Trigger**: Poll a GCS bucket/prefix for new objects and trigger flow executions automatically.
