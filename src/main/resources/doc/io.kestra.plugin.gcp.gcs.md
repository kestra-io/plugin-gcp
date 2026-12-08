# How to use Google Cloud Storage (GCS)

Google Cloud Storage (GCS) provides scalable object storage on Google Cloud Platform. This sub-package provides tasks and triggers to upload, download, list, copy, compose, delete, and generate V4 signed URLs for GCS objects and buckets.

## Authentication

All tasks inherit GCP authentication properties from the common GCP plugin structure. Sensitive credentials should be stored securely using Kestra [secrets](https://kestra.io/docs/concepts/secret), and shared properties such as `projectId` or `serviceAccount` can be configured across flows via [plugin defaults](https://kestra.io/docs/workflow-components/plugin-defaults).

## Object & Signed URL Tasks

- **Upload / Download / Downloads**: Transfer files between Kestra internal storage and `gs://` buckets (with optional CRC32C/MD5 checksum validation on `Download` and `Upload`).
- **List / Copy / Compose / Delete / DeleteList**: Manage objects in buckets, merge multiple objects (`Compose`), or clean up matching prefixes.
- **GenerateSignedUrl**: Generate time-limited V4 signed URLs (`GET`, `PUT`, `POST`, `DELETE`, `HEAD`) for `gs://` objects (via `from` or `bucket` + `blob`) without making buckets public. Durations are capped at the V4 maximum of 7 days, and required headers such as `Content-Type` are exposed in `headers`. Requires signing-capable credentials (a service account key or `iam.serviceAccounts.signBlob`).

## Bucket & Trigger Tasks

- **CreateBucket / UpdateBucket / DeleteBucket / CreateBucketIamPolicy**: Manage GCS bucket lifecycle and IAM policies.
- **Trigger**: Poll a GCS bucket/prefix for new objects and trigger flow executions automatically.
