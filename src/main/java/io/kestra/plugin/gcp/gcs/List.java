package io.kestra.plugin.gcp.gcs;

import java.net.URI;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;

import org.slf4j.Logger;

import com.google.cloud.storage.Storage;

import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Metric;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.executions.metrics.Counter;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTask;
import io.kestra.core.runners.RunContext;
import io.kestra.plugin.gcp.gcs.models.Blob;

import io.swagger.v3.oas.annotations.media.Schema;
import lombok.*;
import lombok.experimental.SuperBuilder;
import io.kestra.core.models.annotations.PluginProperty;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Plugin(
    examples = {
        @Example(
            title = "List files in a GCS bucket",
            full = true,
            code = """
                id: gcp_gcs_list
                namespace: company.team

                tasks:
                  - id: list
                    type: io.kestra.plugin.gcp.gcs.List
                    from: "gs://my_bucket/dir/"
                """
        )
    },
    metrics = {
        @Metric(
            name = "size",
            type = Counter.TYPE,
            unit = "files",
            description = "Number of blobs listed."
        )
    }
)
@Schema(
    title = "List GCS objects",
    description = "Lists blobs under a gs:// prefix with optional regex filtering and directory/file selection."
)
public class List extends AbstractList implements RunnableTask<List.Output>, ListInterface {
    @Schema(
        title = "Listing filter",
        description = "Choose FILES, DIRECTORY, or BOTH; defaults to BOTH"
    )
    @Builder.Default
    @PluginProperty(group = "processing")
    protected final Property<Filter> filter = Property.ofValue(Filter.BOTH);

    @Schema(
        title = "Max files",
        description = """
            The maximum number of files to retrieve at once. Defaults to 25.
            """
    )
    @Builder.Default
    @PluginProperty(group = "processing")
    private Property<Integer> maxFiles = Property.ofValue(25);

    @Override
    public Output run(RunContext runContext) throws Exception {
        return this.run(runContext, this.connection(runContext));
    }

    Output run(RunContext runContext, Storage connection) throws Exception {
        Logger logger = runContext.logger();

        URI from = encode(runContext, runContext.render(this.from).as(String.class).orElse(null));
        String regExp = runContext.render(this.regExp).as(String.class).orElse(null);
        int rMaxFiles = runContext.render(this.maxFiles).as(Integer.class).orElse(25);

        java.util.List<Blob> blobs = StreamSupport
            .stream(this.iterator(connection, from, runContext), false)
            .filter(blob ->
            {
                try {
                    return this.filter(
                        blob,
                        regExp,
                        runContext.render(this.filter).as(Filter.class).orElseThrow()
                    );
                } catch (IllegalVariableEvaluationException e) {
                    throw new RuntimeException(e);
                }
            })
            .limit(rMaxFiles + 1L)
            .map(Blob::of)
            .collect(Collectors.toList());

        if (blobs.size() > rMaxFiles) {
            logger.warn(
                "Results for '{}' exceeded the maxFiles limit ({}); remaining items were skipped.", from, rMaxFiles
            );

            blobs = blobs.subList(0, rMaxFiles);
        }

        runContext.metric(Counter.of("size", blobs.size()));

        logger.debug("Found '{}' blobs from '{}'", blobs.size(), from);

        return Output
            .builder()
            .blobs(blobs)
            .build();
    }

    protected boolean filter(com.google.cloud.storage.Blob blob, String regExp, Filter filter) {
        var isDir = blob.isDirectory() || blob.getName().endsWith("/");

        var typeMatch = switch (filter) {
            case DIRECTORY -> isDir;
            case FILES -> !isDir;
            case BOTH -> true;
        };

        if (!typeMatch) {
            return false;
        }

        return super.filter(blob, regExp);
    }

    @Builder
    @Getter
    public static class Output implements io.kestra.core.models.tasks.Output {
        @Schema(
            title = "Blobs"
        )
        private final java.util.List<Blob> blobs;
    }
}
