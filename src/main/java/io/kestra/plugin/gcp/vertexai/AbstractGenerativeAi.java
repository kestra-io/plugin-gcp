package io.kestra.plugin.gcp.vertexai;

import java.io.IOException;
import java.security.GeneralSecurityException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.executions.metrics.Counter;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContext;
import io.kestra.plugin.gcp.shared.AbstractTask;
import io.kestra.plugin.gcp.shared.CredentialService.GcpConnection;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;
import lombok.Builder;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.ToString;
import lombok.experimental.SuperBuilder;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
abstract class AbstractGenerativeAi extends AbstractTask {
    static final Set<String> BLOCKING_FINISH_REASONS = Set.of("SAFETY", "RECITATION", "BLOCKLIST", "PROHIBITED_CONTENT", "SPII", "MODEL_ARMOR");

    @Schema(
        title = "Region",
        description = "Vertex AI region used for the API endpoint"
    )
    @NotNull
    @PluginProperty(group = "main")
    private Property<String> region;

    @Builder.Default
    @Schema(
        title = "Model parameters",
        description = "Temperature/topK/topP/maxOutputTokens generation settings"
    )
    @PluginProperty(group = "advanced")
    private ModelParameter parameters = ModelParameter.builder().build();

    @Schema(
        title = "Model ID",
        description = "Vertex model name (e.g., gemini-3.8-flash); defaults to gemini-pro"
    )
    @PluginProperty(dynamic = true, group = "advanced")
    @Builder.Default
    private Property<String> modelId = Property.ofValue("gemini-pro");

    // Test seam, same pattern as the compute tasks.
    protected VertexAiRestClient restClient(GcpConnection conn, String region) throws IOException, GeneralSecurityException {
        return VertexAiRestClient.of(conn, region);
    }

    protected GenerateContentApi.Response generateContent(
        VertexAiRestClient client,
        String projectId,
        String region,
        String modelId,
        List<Map<String, Object>> contents) throws IOException {
        var body = new LinkedHashMap<String, Object>();
        body.put("contents", contents);

        var generationConfig = this.generationConfig();
        if (!generationConfig.isEmpty()) {
            body.put("generationConfig", generationConfig);
        }

        var path = VertexAiRestClient.modelResource(projectId, region, modelId) + ":generateContent";
        return GenerateContentApi.parse(client.post(path, body));
    }

    private Map<String, Object> generationConfig() {
        var config = new LinkedHashMap<String, Object>();
        var rParameters = this.getParameters();
        if (rParameters != null) {
            if (rParameters.getTemperature() != null) {
                config.put("temperature", rParameters.getTemperature());
            }
            if (rParameters.getMaxOutputTokens() != null) {
                config.put("maxOutputTokens", rParameters.getMaxOutputTokens());
            }
            if (rParameters.getTopK() != null) {
                config.put("topK", rParameters.getTopK());
            }
            if (rParameters.getTopP() != null) {
                config.put("topP", rParameters.getTopP());
            }
        }
        return config;
    }

    protected void sendMetrics(RunContext runContext, GenerateContentApi.UsageMetadata metadata) {
        var usage = metadata == null ? new GenerateContentApi.UsageMetadata(0, 0, 0) : metadata;
        runContext.metric(Counter.of("candidate.token.count", usage.candidates()));
        runContext.metric(Counter.of("prompt.token.count", usage.prompt()));
        runContext.metric(Counter.of("total.token.count", usage.total()));
        runContext.metric(Counter.of("serialized.size", usage.serializedSize()));
    }

    protected void sendMetrics(RunContext runContext, List<GenerateContentApi.UsageMetadata> metadatas) {
        var usages = metadatas.stream().map(metadata -> metadata == null ? new GenerateContentApi.UsageMetadata(0, 0, 0) : metadata).toList();
        runContext.metric(Counter.of("candidate.token.count", usages.stream().mapToInt(GenerateContentApi.UsageMetadata::candidates).sum()));
        runContext.metric(Counter.of("prompt.token.count", usages.stream().mapToInt(GenerateContentApi.UsageMetadata::prompt).sum()));
        runContext.metric(Counter.of("total.token.count", usages.stream().mapToInt(GenerateContentApi.UsageMetadata::total).sum()));
        runContext.metric(Counter.of("serialized.size", usages.stream().mapToInt(GenerateContentApi.UsageMetadata::serializedSize).sum()));
    }

    @Builder
    @Getter
    public static class ModelParameter {
        @Builder.Default
        @PluginProperty(group = "advanced")
        @Positive
        @Max(1)
        @Schema(
            title = "Temperature used for sampling during the response generation, which occurs when topP and topK are applied",
            description = "Temperature controls the degree of randomness in token selection. Lower temperatures are good for prompts that require a more deterministic and less open-ended or creative response, while higher temperatures can lead to more diverse or creative results. A temperature close to 0 is nearly deterministic: the highest probability response is almost always selected. For most use cases, try starting with a temperature of 0.2."
        )
        private Float temperature = 0.2F;

        @Builder.Default
        @PluginProperty(group = "execution")
        @Min(1)
        @Max(1024)
        @Schema(
            title = "Maximum number of tokens that can be generated in the response",
            description = """
                Specify a lower value for shorter responses and a higher value for longer responses.
                A token may be smaller than a word. A token is approximately four characters. 100 tokens correspond to roughly 60-80 words."""
        )
        private Integer maxOutputTokens = 128;

        @Builder.Default
        @PluginProperty(group = "advanced")
        @Min(1)
        @Max(40)
        @Schema(
            title = "Top-k changes how the model selects tokens for output",
            description = """
                A top-k of 1 means the selected token is the most probable among all tokens in the model's vocabulary (also called greedy decoding), while a top-k of 3 means that the next token is selected from among the 3 most probable tokens (using temperature).
                For each token selection step, the top K tokens with the highest probabilities are sampled. Then tokens are further filtered based on topP with the final token selected using temperature sampling.
                Specify a lower value for less random responses and a higher value for more random responses."""
        )
        private Integer topK = 40;

        @Builder.Default
        @PluginProperty(group = "advanced")
        @Positive
        @Max(1)
        @Schema(
            title = "Top-p changes how the model selects tokens for output",
            description = """
                Tokens are selected from most K (see topK parameter) probable to least until the sum of their probabilities equals the top-p value. For example, if tokens A, B, and C have a probability of 0.3, 0.2, and 0.1 and the top-p value is 0.5, then the model will select either A or B as the next token (using temperature) and doesn't consider C. The default top-p value is 0.95.
                Specify a lower value for less random responses and a higher value for more random responses."""
        )
        private Float topP = 0.95F;
    }

    // common response objects
    public record Prediction(
        @Schema(title = "Safety attributes and moderation details") SafetyAttributes safetyAttributes,

        @Schema(title = "Citation metadata for the generated content") CitationMetadata citationMetadata,

        @Schema(
            title = "Generated text content; null when the candidate was blocked by safety or moderation filters (see safetyAttributes.blocked)"
        ) String content) {
        static Prediction of(GenerateContentApi.Candidate candidate) {
            var content = candidate.parts().isEmpty() ? null : candidate.text();

            return new Prediction(
                SafetyAttributes.of(candidate.safetyRatingsOrEmpty(), candidate.finishReasonOrDefault()),
                CitationMetadata.of(candidate.citationMetadata()),
                content
            );
        }
    }

    public record CitationMetadata(
        @Schema(title = "List of citation sources") List<Citation> citations) {
        static CitationMetadata of(GenerateContentApi.CitationMetadata citationMetadata) {
            var citations = citationMetadata == null || citationMetadata.citations() == null ? List.<GenerateContentApi.Citation> of() : citationMetadata.citations();
            return new CitationMetadata(
                citations.stream().map(citation -> new Citation(List.of(citation.title() == null ? "" : citation.title()))).toList()
            );
        }
    }

    public record Citation(
        @Schema(title = "Citation source titles") List<String> citations) {
    }

    public record SafetyAttributes(
        @Schema(title = "Severity scores for each safety category") List<Float> scores,

        @Schema(title = "Safety categories evaluated for the response") List<String> categories,

        @Schema(
            title = "Whether the response was blocked by safety filters or moderation reasons (SAFETY, RECITATION, BLOCKLIST, PROHIBITED_CONTENT, SPII, MODEL_ARMOR)"
        ) Boolean blocked) {
        static SafetyAttributes of(List<GenerateContentApi.SafetyRating> safetyRatings, String finishReason) {
            var isBlockedByFinishReason = BLOCKING_FINISH_REASONS.contains(finishReason);

            return new SafetyAttributes(
                safetyRatings.stream().map(GenerateContentApi.SafetyRating::score).toList(),
                safetyRatings.stream().map(safetyRating -> safetyRating.category() == null ? "HARM_CATEGORY_UNSPECIFIED" : safetyRating.category()).toList(),
                isBlockedByFinishReason || safetyRatings.stream().anyMatch(GenerateContentApi.SafetyRating::isBlocked)
            );
        }
    }
}
