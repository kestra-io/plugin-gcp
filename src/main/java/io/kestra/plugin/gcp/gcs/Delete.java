package io.kestra.plugin.gcp.gcs;

import java.net.URI;
import java.util.NoSuchElementException;

import org.slf4j.Logger;

import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.Storage;

import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Plugin;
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
@Plugin(
    examples = {
        @Example(
            full = true,
            code = """
                id: gcp_gcs_delete
                namespace: company.team

                tasks:
                  - id: delete
                    type: io.kestra.plugin.gcp.gcs.Delete
                    uri: "gs://my_bucket/dir/file.csv"
                """
        )
    }
)
@Schema(
    title = "Delete a GCS object",
    description = "Deletes the specified gs:// object. Can error if missing when `errorOnMissing` is true."
)
public class Delete extends AbstractGcs implements RunnableTask<Delete.Output> {
    @Schema(
        title = "Object URI",
        description = "gs:// URI of the object to delete. Special characters and partition brackets are automatically percent-encoded if unencoded."
    )
    @PluginProperty(group = "connection")
    private Property<String> uri;

    @Schema(
        title = "Error on missing",
        description = "If true, throw when the object is not found; default false"
    )
    @Builder.Default
    @PluginProperty(group = "reliability")
    private final Property<Boolean> errorOnMissing = Property.ofValue(false);

    @Override
    public Output run(RunContext runContext) throws Exception {
        return this.run(runContext, this.connection(runContext));
    }

    Output run(RunContext runContext, Storage connection) throws Exception {
        Logger logger = runContext.logger();
        URI render = encode(runContext, runContext.render(this.uri).as(String.class).orElse(null));

        BlobId source = BlobId.of(
            render.getAuthority(),
            blobPath(render.getPath().substring(1))
        );

        logger.debug("Delete '{}'", render);

        boolean delete = connection.delete(source);

        if (runContext.render(errorOnMissing).as(Boolean.class).orElse(false) && !delete) {
            throw new NoSuchElementException("Unable to find file '" + render + "'");
        }

        return Output
            .builder()
            .uri(render)
            .deleted(delete)
            .build();
    }

    @Builder
    @Getter
    public static class Output implements io.kestra.core.models.tasks.Output {
        @Schema(
            title = "Deleted URI"
        )
        private final URI uri;

        @Schema(
            title = "Deleted",
            description = "True if the object was removed"
        )
        private final Boolean deleted;
    }
}
