package io.kestra.plugin.gcp.gcs;

import java.net.URI;

import org.slf4j.Logger;

import com.google.cloud.storage.Blob;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.Storage;

import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Metric;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.executions.metrics.Counter;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTask;
import io.kestra.core.runners.RunContext;

import io.swagger.v3.oas.annotations.media.Schema;
import lombok.*;
import lombok.experimental.SuperBuilder;
import io.kestra.core.models.annotations.PluginProperty;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Schema(
    title = "Copy an object between GCS buckets",
    description = "Copies an object to a destination path; optionally deletes the source after a successful copy."
)
@Plugin(
    examples = {
        @Example(
            title = "Move a file between bucket path",
            full = true,
            code = """
                id: gcp_gcs_copy
                namespace: company.team

                tasks:
                  - id: copy
                    type: io.kestra.plugin.gcp.gcs.Copy
                    from: "gs://my_bucket/dir/file.csv"
                    to: "gs://my_bucket/archive/file.csv"
                    delete: true
                """
        )
    },
    metrics = {
        @Metric(
            name = "file.size",
            type = Counter.TYPE,
            unit = "bytes",
            description = "Size of the copied file."
        )
    }
)
public class Copy extends AbstractGcs implements RunnableTask<Copy.Output> {
    @Schema(
        title = "Source object URI",
        description = "Fully qualified gs:// URI or an internal storage URI. Special characters and partition brackets are automatically percent-encoded if unencoded."
    )
    @PluginProperty(group = "source")
    private Property<String> from;

    @Schema(
        title = "Destination object URI",
        description = "Fully qualified gs:// path to copy to"
    )
    @PluginProperty(group = "destination")
    private Property<String> to;

    @Schema(
        title = "Delete source on success",
        description = "If true, removes the source object after a successful copy; default false"
    )
    @Builder.Default
    @PluginProperty(group = "advanced")
    private final Property<Boolean> delete = Property.ofValue(false);

    @Override
    public Copy.Output run(RunContext runContext) throws Exception {
        return this.run(runContext, this.connection(runContext));
    }

    Output run(RunContext runContext, Storage connection) throws Exception {
        Logger logger = runContext.logger();
        URI from = encode(runContext, runContext.render(this.from).as(String.class).orElse(null));
        URI to = encode(runContext, runContext.render(this.to).as(String.class).orElse(null));

        BlobId source = BlobId.of(from.getScheme().equals("gs") ? from.getAuthority() : from.getScheme(), blobPath(from.getPath().substring(1)));

        if (from.toString().equals(to.toString())) {
            throw new IllegalArgumentException("Invalid copy to same path '" + to.toString());
        }

        logger.debug("Moving from '{}' to '{}'", from, to);

        Blob result = connection
            .copy(
                Storage.CopyRequest.newBuilder()
                    .setSource(source)
                    .setTarget(BlobId.of(to.getAuthority(), blobPath(to.getPath().substring(1))))
                    .build()
            )
            .getResult();

        runContext.metric(Counter.of("file.size", result.getSize()));

        if (runContext.render(this.delete).as(Boolean.class).orElse(false)) {
            connection.delete(source);
        }

        return Output
            .builder()
            .uri(new URI("gs://" + result.getBucket() + "/" + encodePath(result.getName())))
            .build();
    }

    @Builder
    @Getter
    public static class Output implements io.kestra.core.models.tasks.Output {
        @Schema(
            title = "Destination URI",
            description = "Final gs:// URI of the copied object"
        )
        private URI uri;
    }
}
