# How to use Google Cloud Dataproc Jobs

Google Cloud Dataproc is a managed Apache Spark and Apache Hadoop service. The `io.kestra.plugin.gcp.dataproc.jobs` sub-package lets you submit Spark and PySpark jobs directly to **existing or ephemeral Dataproc clusters** and track them through completion.

## Choosing between `dataproc.jobs.*` and `dataproc.batches.*`

| Sub-package | Execution Model | When to Use |
| :--- | :--- | :--- |
| `io.kestra.plugin.gcp.dataproc.jobs.*` | **Cluster-based** (`JobControllerClient`) | Use when submitting jobs to an existing long-running Dataproc cluster or an ephemeral cluster created in the same flow via `dataproc.clusters.Create` and deleted with `dataproc.clusters.Delete`. |
| `io.kestra.plugin.gcp.dataproc.batches.*` | **Serverless** (`BatchControllerClient`) | Use when you want Google Cloud to provision and tear down compute automatically per workload without managing a Dataproc cluster. |

## Authentication

All tasks inherit GCP authentication properties from the common GCP plugin configuration. Sensitive credentials should be stored using Kestra [secrets](https://kestra.io/docs/concepts/secret), and shared properties such as `projectId`, `region`, or `serviceAccount` can be configured across flows via [plugin defaults](https://kestra.io/docs/workflow-components/plugin-defaults).

## Tasks

### SparkSubmit
Submits a compiled Spark JAR job (`mainClass` with `jarFileUris`, or `mainJarFileUri`) to a target Dataproc `clusterName` in a given `region`, polls until the job reaches a terminal state (`DONE`, `ERROR`, or `CANCELLED`), and cancels the Dataproc job automatically if the Kestra task execution is killed.

### PySparkSubmit
Submits a Python PySpark driver script (`mainPythonFileUri`) along with optional `pythonFileUris`, `jarFileUris`, `fileUris`, `archiveUris`, `args`, and Spark `properties` to an existing Dataproc cluster.
