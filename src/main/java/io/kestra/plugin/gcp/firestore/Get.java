package io.kestra.plugin.gcp.firestore;

import java.util.Map;

import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTask;
import io.kestra.core.runners.RunContext;
import io.kestra.plugin.gcp.GcpClientProxy;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotNull;
import lombok.*;
import lombok.experimental.SuperBuilder;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Schema(
    title = "Get a Firestore document",
    description = "Fetches a single document by child path within the given collection and returns its fields."
)
@Plugin(
    examples = {
        @Example(
            title = "Get a document from its path",
            full = true,
            code = """
                id: gcp_firestore_get
                namespace: company.team

                tasks:
                  - id: get
                    type: io.kestra.plugin.gcp.firestore.Get
                    collection: "persons"
                    childPath: "1"
                """
        )
    }
)
public class Get extends AbstractFirestore implements RunnableTask<Get.Output> {
    @Schema(
        title = "Document path",
        description = "Child path (relative to collection) of the document to fetch"
    )
    @NotNull
    @PluginProperty(group = "main")
    private Property<String> childPath;

    @Override
    public Get.Output run(RunContext runContext) throws Exception {
        var conn = this.gcpConnection(runContext);
        try (var scope = GcpClientProxy.scope(conn); var firestore = this.connection(runContext, conn)) {
            var collectionRef = this.collection(runContext, firestore);
            var data = collectionRef.document(runContext.render(this.childPath).as(String.class).orElseThrow()).get().get().getData();
            return Get.Output.builder()
                .row(data)
                .build();
        }
    }

    @Builder
    @Getter
    public static class Output implements io.kestra.core.models.tasks.Output {

        @Schema(
            title = "Document fields",
            description = "Map of the fetched document contents"
        )
        private Map<String, Object> row;
    }
}
