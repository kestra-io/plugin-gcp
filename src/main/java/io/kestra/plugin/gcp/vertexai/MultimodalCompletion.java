package io.kestra.plugin.gcp.vertexai;

import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.util.List;
import java.util.Optional;

import com.google.cloud.vertexai.VertexAI;
import com.google.cloud.vertexai.api.Candidate;
import com.google.cloud.vertexai.api.Part;
import com.google.cloud.vertexai.generativeai.ContentMaker;
import com.google.cloud.vertexai.generativeai.PartMaker;
import com.google.cloud.vertexai.generativeai.ResponseHandler;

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

        var conn = this.gcpConnection(runContext);
        try (var scope = GcpClientProxy.scope(conn); var vertexAI = this.buildVertexAI(conn, projectId, region)) {
            var model = buildModel(modelId, vertexAI);
            var parts = contents.stream()
                .map(content ->
                {
                    try {
                        return content.getMimeType() == null ? runContext.render(content.getContent()).as(String.class).orElseThrow() : createPart(runContext, content);
                    } catch (IllegalVariableEvaluationException e) {
                        throw new RuntimeException(e);
                    }
                })
                .toList();

            var response = model.generateContent(ContentMaker.fromMultiModalData(parts.toArray()));
            runContext.logger().debug(response.toString());

            sendMetrics(runContext, response.getUsageMetadata());

            var finishReason = ResponseHandler.getFinishReason(response);
            var safetyRatings = response.getCandidates(0).getSafetyRatingsList().stream()
                .map(
                    safetyRating -> new SafetyRating(
                        safetyRating.getCategory().name(),
                        safetyRating.getProbability().name(),
                        safetyRating.getBlocked()
                    )
                )
                .toList();
            var output = Output.builder()
                .finishReason(finishReason.name())
                .safetyRatings(safetyRatings);

            if (finishReason == Candidate.FinishReason.SAFETY) {
                runContext.logger().warn("Content response has been blocked for safety reason");
                output.blocked(true);
            } else if (finishReason == Candidate.FinishReason.RECITATION) {
                runContext.logger().warn("Content response has been blocked for recitation reason");
                output.blocked(true);
            } else {
                output.text(ResponseHandler.getText(response));
            }

            return output.build();
        }
    }

    private Part createPart(RunContext runContext, Content content) {
        try (InputStream is = runContext.storage().getFile(URI.create(runContext.render(content.getContent()).as(String.class).orElseThrow()))) {
            byte[] partBytes = is.readAllBytes();
            return PartMaker.fromMimeTypeAndData(runContext.render(content.mimeType).as(String.class).orElseThrow(), partBytes);
        } catch (IllegalVariableEvaluationException | IOException e) {
            throw new RuntimeException(e);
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
