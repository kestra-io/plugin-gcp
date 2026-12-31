package io.kestra.plugin.gcp.bigquery;

import java.time.Duration;
import java.util.Collections;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;

import org.slf4j.Logger;

import com.fasterxml.jackson.annotation.JsonIgnore;

import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.conditions.ConditionContext;
import io.kestra.core.models.executions.Execution;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.common.FetchType;
import io.kestra.core.models.triggers.*;
import io.kestra.core.runners.RunContext;
import io.kestra.plugin.gcp.GcpClientProxy;

import io.swagger.v3.oas.annotations.media.Schema;
import lombok.*;
import lombok.experimental.SuperBuilder;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Schema(
    title = "Trigger on BigQuery query results",
    description = "Polls BigQuery every `interval` (default 60s) by running the rendered SQL. Starts a Flow execution when at least one row is returned and exposes query outputs (rows/size). Supports project/service account override and both standard and legacy SQL."
)
@Plugin(
    examples = {
        @Example(
            title = "Wait for a sql query to return results and iterate through rows",
            full = true,
            code = """
                id: bigquery_listen
                namespace: company.team

                tasks:
                  - id: each
                    type: io.kestra.plugin.core.flow.ForEach
                    values: "{{ trigger.rows }}"
                    tasks:
                      - id: log_row
                        type: io.kestra.plugin.core.log.Log
                        message: "{{ taskrun.value }}"

                triggers:
                  - id: watch
                    type: io.kestra.plugin.gcp.bigquery.Trigger
                    interval: "PT5M"
                    sql: "SELECT * FROM `myproject.mydataset.mytable`"
                    fetchType: FETCH
                """
        )
    }
)
@StoreFetchValidation
public class Trigger extends AbstractTrigger implements PollingTriggerInterface, TriggerOutput<Query.Output>, QueryInterface {

    @Schema(title = GcpClientProxy.PROXY_TITLE, description = GcpClientProxy.PROXY_DESCRIPTION)
    @PluginProperty(group = "connection")
    @ToString.Exclude
    @EqualsAndHashCode.Exclude
    private ProxyConfiguration proxy;

    @Schema(
        title = "Polling interval",
        description = "Duration between query runs; defaults to 60 seconds"
    )
    @Builder.Default
    @PluginProperty(group = "execution")
    private final Duration interval = Duration.ofSeconds(60);

    @Schema(title = "GCP project id")
    @PluginProperty(group = "connection")
    protected Property<String> projectId;

    @Schema(title = "GCP service account key as JSON")
    @PluginProperty(secret = true, group = "connection")
    protected Property<String> serviceAccount;

    @Schema(title = "GCP OAuth scopes")
    @Builder.Default
    @PluginProperty(group = "connection")
    protected Property<java.util.List<String>> scopes = Property.ofValue(Collections.singletonList("https://www.googleapis.com/auth/cloud-platform"));

    @Schema(
        title = "SQL query",
        description = "Rendered SQL string executed on each poll"
    )
    @PluginProperty(group = "processing")
    private Property<String> sql;

    @Builder.Default
    private Property<Boolean> legacySql = Property.ofValue(false);

    @Builder.Default
    @Deprecated
    private boolean fetch = false;

    @Builder.Default
    @Deprecated
    private boolean store = false;

    @Builder.Default
    @Deprecated
    private boolean fetchOne = false;

    @Builder.Default
    @Schema(
        title = "Result handling mode",
        description = "`NONE` by default. Use `FETCH` or `STORE` to expose rows to downstream tasks; supersedes deprecated flags."
    )
    @PluginProperty(group = "execution")
    private Property<FetchType> fetchType = Property.ofValue(FetchType.NONE);

    @Builder.Default
    @Schema(
        title = "Whether OpenTelemetry tracing is enabled",
        description = "When enabled, the underlying SDK will send OpenTelemetry traces to the configured collector, see https://kestra.io/docs/administrator-guide/open-telemetry for more information on how to configure a collector."
    )
    @PluginProperty(group = "advanced")
    private Property<Boolean> enableOpenTelemetryTracing = Property.ofValue(true);

    @JsonIgnore
    @Getter(AccessLevel.NONE)
    @EqualsAndHashCode.Exclude
    @ToString.Exclude
    @Builder.Default
    private final AtomicReference<Query> queryTask = new AtomicReference<>();

    @Override
    public Optional<Execution> evaluate(ConditionContext conditionContext, TriggerContext context) throws Exception {
        RunContext runContext = conditionContext.getRunContext();
        Logger logger = runContext.logger();

        Query task = Query.builder()
            .id(this.id)
            .type(Query.class.getName())
            .projectId(this.projectId)
            .serviceAccount(this.serviceAccount)
            .proxy(this.proxy)
            .scopes(this.scopes)
            .sql(this.sql)
            .legacySql(this.legacySql)
            .fetch(this.fetch)
            .store(this.store)
            .fetchType(this.fetchType)
            .fetchOne(this.fetchOne)
            .enableOpenTelemetryTracing(this.enableOpenTelemetryTracing)
            .build();
        this.trackTask(task);

        Query.Output run;
        try {
            run = task.run(runContext);
        } finally {
            this.clearTask(task);
        }

        logger.debug("Found '{}' rows from '{}'", run.getSize(), runContext.render(this.sql));

        if (run.getSize() == 0) {
            return Optional.empty();
        }

        Execution execution = TriggerService.generateExecution(this, conditionContext, context, run);

        return Optional.of(execution);
    }

    void trackTask(Query task) {
        this.queryTask.set(task);
    }

    void clearTask(Query task) {
        this.queryTask.compareAndSet(task, null);
    }

    @Override
    public void kill() {
        var task = this.queryTask.get();

        if (task != null) {
            task.kill();
        }
    }

    @Override
    public void stop() {
        var task = this.queryTask.get();
        if (task != null) {
            task.stop();
        }
    }
}
