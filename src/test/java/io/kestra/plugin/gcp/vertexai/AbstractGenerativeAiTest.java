package io.kestra.plugin.gcp.vertexai;

import java.util.List;

import org.junit.jupiter.api.Test;

import io.kestra.core.serializers.JacksonMapper;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.*;

class AbstractGenerativeAiTest {

    private static GenerateContentApi.Candidate candidate(String json) throws Exception {
        return GenerateContentApi.parse(JacksonMapper.ofJson().readTree("{\"candidates\": [" + json + "]}")).firstCandidate();
    }

    @Test
    void shouldExtractContentWhenSinglePart() throws Exception {
        var candidate = candidate("""
            {"content": {"role": "model", "parts": [{"text": "Hello from Gemini!"}]},
             "finishReason": "STOP",
             "safetyRatings": [{"category": "HARM_CATEGORY_HATE_SPEECH", "severityScore": 0.1, "blocked": false}]}""");

        var prediction = AbstractGenerativeAi.Prediction.of(candidate);

        assertThat(prediction, notNullValue());
        assertThat(prediction.content(), is("Hello from Gemini!"));
        assertThat(prediction.safetyAttributes().blocked(), is(false));
        assertThat(prediction.safetyAttributes().categories(), hasItem("HARM_CATEGORY_HATE_SPEECH"));
        assertThat(prediction.safetyAttributes().scores(), hasItem(0.1f));
    }

    @Test
    void shouldExtractConcatenatedContentWhenMultipleParts() throws Exception {
        var candidate = candidate("""
            {"content": {"parts": [{"text": "Part 1. "}, {"text": "Part 2."}]}, "finishReason": "STOP"}""");

        var prediction = AbstractGenerativeAi.Prediction.of(candidate);

        assertThat(prediction.content(), is("Part 1. Part 2."));
        assertThat(prediction.safetyAttributes().blocked(), is(false));
    }

    @Test
    void shouldHandleBlockedCandidateWhenSafetyFinishReasonAndNoParts() throws Exception {
        var candidate = candidate("""
            {"finishReason": "SAFETY",
             "safetyRatings": [{"category": "HARM_CATEGORY_DANGEROUS_CONTENT", "severityScore": 0.92, "blocked": false}]}""");

        var prediction = AbstractGenerativeAi.Prediction.of(candidate);

        assertThat(prediction.content(), nullValue());
        assertThat(prediction.safetyAttributes().blocked(), is(true));
        assertThat(prediction.safetyAttributes().categories(), hasItem("HARM_CATEGORY_DANGEROUS_CONTENT"));
        assertThat(prediction.safetyAttributes().scores(), hasItem(0.92f));
    }

    @Test
    void shouldHandleBlockedCandidateForEveryBlockingFinishReason() throws Exception {
        for (var finishReason : List.of("RECITATION", "BLOCKLIST", "PROHIBITED_CONTENT", "SPII", "MODEL_ARMOR")) {
            var prediction = AbstractGenerativeAi.Prediction.of(candidate("{\"finishReason\": \"" + finishReason + "\"}"));

            assertThat(finishReason, prediction.content(), nullValue());
            assertThat(finishReason, prediction.safetyAttributes().blocked(), is(true));
        }
    }

    @Test
    void shouldHandleBlockedCandidateWhenSafetyRatingIsExplicitlyBlocked() throws Exception {
        var candidate = candidate("""
            {"finishReason": "STOP",
             "safetyRatings": [{"category": "HARM_CATEGORY_HARASSMENT", "severityScore": 0.88, "blocked": true}]}""");

        var prediction = AbstractGenerativeAi.Prediction.of(candidate);

        assertThat(prediction.content(), nullValue());
        assertThat(prediction.safetyAttributes().blocked(), is(true));
    }

    @Test
    void shouldHandleCandidateWithContentHavingZeroParts() throws Exception {
        var prediction = AbstractGenerativeAi.Prediction.of(candidate("""
            {"content": {}, "finishReason": "OTHER"}"""));

        assertThat(prediction.content(), nullValue());
        assertThat(prediction.safetyAttributes().blocked(), is(false));
    }

    @Test
    void shouldHandleCandidateWithCitationMetadata() throws Exception {
        var candidate = candidate("""
            {"content": {"parts": [{"text": "Citation test"}]}, "finishReason": "STOP",
             "citationMetadata": {"citations": [{"title": "Vertex AI Documentation"}]}}""");

        var prediction = AbstractGenerativeAi.Prediction.of(candidate);

        assertThat(prediction.content(), is("Citation test"));
        assertThat(prediction.citationMetadata().citations(), hasSize(1));
        assertThat(prediction.citationMetadata().citations().getFirst().citations(), contains("Vertex AI Documentation"));
    }

    @Test
    void shouldReturnEmptyCitationsWhenNoCitationMetadata() throws Exception {
        var prediction = AbstractGenerativeAi.Prediction.of(candidate("""
            {"content": {"parts": [{"text": "x"}]}, "finishReason": "STOP"}"""));

        assertThat(prediction.citationMetadata().citations(), empty());
    }

    @Test
    void shouldHandleSafetyAttributesWithUnspecifiedFinishReason() throws Exception {
        var candidate = candidate("""
            {"finishReason": "FINISH_REASON_UNSPECIFIED",
             "safetyRatings": [{"category": "HARM_CATEGORY_DANGEROUS_CONTENT", "severityScore": 0.5, "blocked": true}]}""");

        var attributes = AbstractGenerativeAi.SafetyAttributes.of(candidate.safetyRatingsOrEmpty(), candidate.finishReasonOrDefault());

        assertThat(attributes.blocked(), is(true));
        assertThat(attributes.categories(), contains("HARM_CATEGORY_DANGEROUS_CONTENT"));
        assertThat(attributes.scores(), contains(0.5f));
    }
}
