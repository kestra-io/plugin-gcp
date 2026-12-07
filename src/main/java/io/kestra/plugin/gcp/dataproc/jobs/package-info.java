@PluginSubGroup(
    title = "Dataproc Jobs",
    description = """
        This sub-group of plugins contains tasks for submitting Spark and PySpark jobs to an existing Google Cloud Dataproc cluster.
        Use `dataproc.jobs.*` when running workloads on long-running or ephemeral Dataproc clusters (managed with `dataproc.clusters.*`).
        For serverless Spark execution without managing a cluster, use `dataproc.batches.*` instead.""",
    categories = { PluginSubGroup.PluginCategory.CLOUD, PluginSubGroup.PluginCategory.DATA, PluginSubGroup.PluginCategory.INFRASTRUCTURE }
)
package io.kestra.plugin.gcp.dataproc.jobs;

import io.kestra.core.models.annotations.PluginSubGroup;
