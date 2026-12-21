package io.kestra.plugin.gcp.vertexai;

import java.io.IOException;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.kestra.core.serializers.JacksonMapper;

// Request builders and response mapping for the Vertex AI `generateContent` REST method.
final class GenerateContentApi {
    private static final ObjectMapper MAPPER = JacksonMapper.ofJson();

    static final String ROLE_USER = "user";
    static final String ROLE_MODEL = "model";

    private GenerateContentApi() {
    }

    static Map<String, Object> textContent(String text) {
        return Map.of("role", ROLE_USER, "parts", List.of(Map.of("text", text)));
    }

    static Map<String, Object> content(String role, List<Map<String, Object>> parts) {
        return Map.of("role", role, "parts", parts);
    }

    static Map<String, Object> textPart(String text) {
        return Map.of("text", text);
    }

    static Map<String, Object> inlineDataPart(String mimeType, byte[] data) {
        return Map.of("inlineData", Map.of("mimeType", mimeType, "data", Base64.getEncoder().encodeToString(data)));
    }

    static Response parse(JsonNode node) throws IOException {
        return MAPPER.treeToValue(node, Response.class);
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    record Response(List<Candidate> candidates, UsageMetadata usageMetadata, PromptFeedback promptFeedback) {
        List<Candidate> candidatesOrEmpty() {
            return candidates == null ? List.of() : candidates;
        }

        Candidate firstCandidate() {
            return candidatesOrEmpty().stream().findFirst().orElseThrow(
                () -> new IllegalStateException(
                    "Vertex AI returned no candidate" + (promptFeedback != null && promptFeedback.blockReason() != null
                        ? " (prompt blocked: " + promptFeedback.blockReason() + ")"
                        : "") + ", rephrase the prompt or check the model safety settings."
                )
            );
        }
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    record PromptFeedback(String blockReason) {
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    record Candidate(
        Content content,
        String finishReason,
        List<SafetyRating> safetyRatings,
        CitationMetadata citationMetadata) {
        String finishReasonOrDefault() {
            return finishReason == null ? "FINISH_REASON_UNSPECIFIED" : finishReason;
        }

        List<Part> parts() {
            return content == null || content.parts() == null ? List.of() : content.parts();
        }

        String text() {
            return parts().stream().map(Part::text).filter(Objects::nonNull).collect(Collectors.joining());
        }

        List<SafetyRating> safetyRatingsOrEmpty() {
            return safetyRatings == null ? List.of() : safetyRatings;
        }
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    record Content(String role, List<Part> parts) {
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    record Part(String text) {
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    record SafetyRating(String category, String probability, Boolean blocked, Float severityScore) {
        boolean isBlocked() {
            return Boolean.TRUE.equals(blocked);
        }

        float score() {
            return severityScore == null ? 0F : severityScore;
        }
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    record CitationMetadata(List<Citation> citations) {
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    record Citation(String title) {
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    @JsonInclude(JsonInclude.Include.NON_NULL)
    record UsageMetadata(Integer promptTokenCount, Integer candidatesTokenCount, Integer totalTokenCount) {
        int serializedSize() {
            try {
                return MAPPER.writeValueAsBytes(this).length;
            } catch (IOException e) {
                return 0;
            }
        }

        int prompt() {
            return promptTokenCount == null ? 0 : promptTokenCount;
        }

        int candidates() {
            return candidatesTokenCount == null ? 0 : candidatesTokenCount;
        }

        int total() {
            return totalTokenCount == null ? 0 : totalTokenCount;
        }
    }
}
