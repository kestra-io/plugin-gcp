package io.kestra.plugin.gcp.vertexai;

import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Metric;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.executions.metrics.Counter;
import io.kestra.core.models.flows.State;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTask;
import io.kestra.core.runners.RunContext;
import io.kestra.plugin.gcp.GcpClientProxy;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.NotNull;
import lombok.*;
import lombok.experimental.SuperBuilder;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Schema(
    title = "Generate multimodal completions with Vertex AI",
    description = "Sends text and/or media parts to a Vertex multimodal model and returns the response."
)
@Plugin(
    examples = {
        @Example(
            title = "Text completion using the Vertex Gemini API",
            full = true,
            code = """
                id: gcp_vertexai_multimodal_completion
                namespace: company.team

                tasks:
                  - id: multimodal_completion
                    type: io.kestra.plugin.gcp.vertexai.MultimodalCompletion
                    region: us-central1
                    projectId: my-project
                    contents:
                      - content: Please tell me a joke
                """
        ),
        @Example(
            title = "Multimodal completion using the Vertex Gemini API",
            full = true,
            code = """
                id: gcp_vertexai_multimodal_completion
                namespace: company.team

                inputs:
                  - id: image
                    type: FILE

                tasks:
                  - id: multimodal_completion
                    type: io.kestra.plugin.gcp.vertexai.MultimodalCompletion
                    region: us-central1
                    projectId: my-project
                    contents:
                      - content: Can you describe this image?
                      - mimeType: image/jpeg
                        content: "{{ inputs.image }}"
                """
        )
    },
    metrics = {
        @Metric(
            name = "candidate.token.count",
            type = Counter.TYPE,
            description = "Number of tokens in the candidate response."
        ),
        @Metric(
            name = "prompt.token.count",
            type = Counter.TYPE,
            description = "Number of tokens in the prompt."
        ),
        @Metric(
            name = "total.token.count",
            type = Counter.TYPE,
            description = "Total number of tokens (prompt + candidate)."
        ),
        @Metric(
            name = "serialized.size",
            type = Counter.TYPE,
            unit = "bytes",
            description = "Size of the serialized metadata."
        )
    }
)
public class MultimodalCompletion extends AbstractGenerativeAi implements RunnableTask<MultimodalCompletion.Output> {

    @Schema(
        title = "Prompt parts",
        description = "Ordered list of text or media parts sent to the model"
    )
    @PluginProperty(dynamic = true, group = "main")
    @NotEmpty
    private List<Content> contents;

    @Override
    public MultimodalCompletion.Output run(RunContext runContext) throws Exception {
        String projectId = runContext.render(this.getProjectId()).as(String.class).orElse(null);
        String region = runContext.render(this.getRegion()).as(String.class).orElseThrow();
        String modelId = runContext.render(this.getModelId()).as(String.class).orElseThrow();

        var parts = new ArrayList<Map<String, Object>>();
        for (var content : contents) {
            parts.add(
                content.getMimeType() == null
                    ? GenerateContentApi.textPart(runContext.render(content.getContent()).as(String.class).orElseThrow())
                    : createPart(runContext, content)
            );
        }

        var conn = this.gcpConnection(runContext);
        try (var scope = GcpClientProxy.scope(conn)) {
            var response = this.generateContent(
                this.restClient(conn, region),
                projectId,
                region,
                modelId,
                List.of(GenerateContentApi.content(GenerateContentApi.ROLE_USER, parts))
            );
            runContext.logger().debug(response.toString());

            sendMetrics(runContext, response.usageMetadata());

            var candidate = response.firstCandidate();
            var finishReason = candidate.finishReasonOrDefault();
            var safetyRatings = candidate.safetyRatingsOrEmpty().stream()
                .map(
                    safetyRating -> new SafetyRating(
                        safetyRating.category() == null ? "HARM_CATEGORY_UNSPECIFIED" : safetyRating.category(),
                        safetyRating.probability() == null ? "HARM_PROBABILITY_UNSPECIFIED" : safetyRating.probability(),
                        safetyRating.isBlocked()
                    )
                )
                .toList();
            var output = Output.builder()
                .finishReason(finishReason)
                .safetyRatings(safetyRatings);

            if ("SAFETY".equals(finishReason)) {
                runContext.logger().warn("Content response has been blocked for safety reason");
                output.blocked(true);
            } else if ("RECITATION".equals(finishReason)) {
                runContext.logger().warn("Content response has been blocked for recitation reason");
                output.blocked(true);
            } else {
                output.text(candidate.text());
            }

            return output.build();
        }
    }

    private Map<String, Object> createPart(RunContext runContext, Content content) throws IllegalVariableEvaluationException, IOException {
        try (InputStream is = runContext.storage().getFile(URI.create(runContext.render(content.getContent()).as(String.class).orElseThrow()))) {
            return GenerateContentApi.inlineDataPart(runContext.render(content.mimeType).as(String.class).orElseThrow(), is.readAllBytes());
        }
    }

    @SuperBuilder
    @Value
    public static class Output implements io.kestra.core.models.tasks.Output {
        @Schema(
            title = "The generated response text"
        )
        String text;

        @Schema(
            title = "The response safety ratings"
        )
        List<SafetyRating> safetyRatings;

        @Schema(
            title = "Whether the response has been blocked for safety reasons"
        )
        boolean blocked;

        @Schema(
            title = "The reason the generation has finished"
        )
        String finishReason;

        @Override
        public Optional<State.Type> finalState() {
            return blocked ? Optional.of(State.Type.WARNING) : io.kestra.core.models.tasks.Output.super.finalState();
        }
    }

    @Value
    public static class Content {
        @Schema(
            title = "Mime type of the content, use it only when the content is not text"
        )
        Property<String> mimeType;

        @Schema(
            title = "The content itself, should be a string for text content or a Kestra internal storage URI for other content types",
            description = "If the content is not text, the `mimeType` property must be set."
        )
        @NotNull
        Property<String> content;
    }

    @Value
    public static class SafetyRating {
        @Schema(
            title = "Safety category"
        )
        String category;

        @Schema(
            title = "Safety rating probability"
        )
        String probability;

        @Schema(
            title = "Whether the response has been blocked for safety reasons"
        )
        boolean blocked;
    }
}
