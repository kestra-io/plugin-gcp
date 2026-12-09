package io.kestra.plugin.gcp.gcs;

import java.io.FileNotFoundException;
import java.net.URI;

import org.slf4j.Logger;

import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.BlobInfo;
import com.google.cloud.storage.Storage;

import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Metric;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.executions.metrics.Counter;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTask;
import io.kestra.core.runners.RunContext;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotNull;
import lombok.*;
import lombok.experimental.SuperBuilder;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Plugin(
    examples = {
        @Example(
            title = "Concatenate files in a bucket",
            full = true,
            code = """
                id: gcp_gcs_compose
                namespace: company.team

                tasks:
                  - id: compose
                    type: io.kestra.plugin.gcp.gcs.Compose
                    list:
                      from: "gs://my_bucket/dir/"
                    to: "gs://my_bucket/destination/my-compose-file.txt"
                """
        )
    },
    metrics = {
        @Metric(
            name = "count",
            type = Counter.TYPE,
            unit = "files",
            description = "Number of files composed."
        ),
        @Metric(
            name = "size",
            type = Counter.TYPE,
            unit = "bytes",
            description = "Size of the composed file."
        )
    }
)
@Schema(
    title = "Compose multiple GCS objects into one",
    description = "Concatenates up to 32 source objects into a single destination object in GCS."
)
public class Compose extends AbstractGcs implements RunnableTask<Compose.Output> {
    /**
     * GCS Compose API limit.
     *
     * We do not use the List default (25) here because Compose only merges
     * existing GCS objects and does not impact Kestra execution or storage.
     * The only real limit is imposed by GCS itself: max 32 source objects.
     *
     * See: https://docs.cloud.google.com/storage/docs/json_api/v1/objects/compose
     */
    private static final int GCS_COMPOSE_MAX_SOURCE_OBJECTS = 32;

    @Schema(
        title = "Source listing",
        description = "Listing definition used to select source objects (files only)"
    )
    @PluginProperty(dynamic = true, group = "main")
    @NotNull
    private List list;

    @Schema(
        title = "Destination object URI",
        description = "gs:// path for the composed object. Special characters and partition brackets are automatically percent-encoded if unencoded."
    )
    @PluginProperty(group = "destination")
    private Property<String> to;

    @Schema(
        title = "Allow empty source",
        description = "If true, succeed with empty sources; otherwise fail when no files are found"
    )
    @PluginProperty(group = "advanced")
    @Builder.Default
    private Property<Boolean> allowEmpty = Property.ofValue(false);

    @Override
    public Output run(RunContext runContext) throws Exception {
        Storage connection = this.connection(runContext);
        Logger logger = runContext.logger();

        URI to = encode(runContext, runContext.render(this.to).as(String.class).orElse(null));

        // target
        BlobInfo destination = BlobInfo
            .newBuilder(BlobId.of(to.getScheme().equals("gs") ? to.getAuthority() : to.getScheme(), blobPath(to.getPath().substring(1))))
            .build();

        Storage.ComposeRequest.Builder builder = Storage.ComposeRequest.newBuilder()
            .setTarget(destination);

        io.kestra.plugin.gcp.gcs.List listActions = io.kestra.plugin.gcp.gcs.List.builder()
            .id(this.id)
            .type(io.kestra.plugin.gcp.gcs.List.class.getName())
            .projectId(this.projectId)
            .serviceAccount(this.serviceAccount)
            .proxy(this.proxy)
            .scopes(this.scopes)
            .from(this.list.getFrom())
            .filter(Property.ofValue(ListInterface.Filter.FILES))
            .listingType(this.list.getListingType() != null ? this.list.getListingType() : Property.ofValue(ListInterface.ListingType.DIRECTORY))
            .regExp(this.list.getRegExp())
            // we force the GCS Compose API limit (32) instead of the List default (25)
            .maxFiles(Property.ofValue(GCS_COMPOSE_MAX_SOURCE_OBJECTS))
            .build();

        io.kestra.plugin.gcp.gcs.List.Output run = listActions.run(runContext);

        if (run.getBlobs().size() == 0 && runContext.render(this.allowEmpty).as(Boolean.class).orElse(false).equals(false)) {
            throw new FileNotFoundException("No files founds");
        }

        run.getBlobs()
            .forEach(blob -> builder.addSource(blob.getUri().getPath().substring(1)));

        Storage.ComposeRequest composeRequest = builder.build();

        logger.debug("Compose from '{}' to '{}'", composeRequest.getSourceBlobs(), to);

        com.google.cloud.storage.Blob compose = connection.compose(composeRequest);

        runContext.metric(Counter.of("count", run.getBlobs().size()));
        runContext.metric(Counter.of("size", compose.getSize()));

        return Output
            .builder()
            .uri(new URI("gs://" + compose.getBucket() + "/" + encodePath(destination.getName())))
            .build();
    }

    @Builder
    @Getter
    public static class Output implements io.kestra.core.models.tasks.Output {
        @Schema(title = "The URI of the composed object on Cloud Storage")
        private URI uri;
    }

    @Builder
    @Getter
    public static class List implements ListInterface {
        @NotNull
        private Property<String> from;

        @Builder.Default
        private final Property<io.kestra.plugin.gcp.gcs.List.Filter> filter = Property.ofValue(Filter.BOTH);

        @Builder.Default
        private final Property<io.kestra.plugin.gcp.gcs.List.ListingType> listingType = Property.ofValue(ListingType.DIRECTORY);

        private Property<String> regExp;
    }
}
