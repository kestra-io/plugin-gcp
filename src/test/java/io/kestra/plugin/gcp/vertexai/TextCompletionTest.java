package io.kestra.plugin.gcp.vertexai;

import java.util.Map;

import org.junit.jupiter.api.Test;

import com.google.auth.oauth2.GoogleCredentials;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.utils.IdUtils;

import jakarta.inject.Inject;

import static com.github.tomakehurst.wiremock.client.WireMock.okJson;
import static com.github.tomakehurst.wiremock.client.WireMock.post;
import static com.github.tomakehurst.wiremock.client.WireMock.urlPathEqualTo;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;

@KestraTest
class TextCompletionTest extends VertexAiWireMock {
    private static final String PATH = "/v1/projects/my-project/locations/us-central1/publishers/google/models/gemini-pro:generateContent";

    @Inject
    private RunContextFactory runContextFactory;

    @Test
    void shouldReturnPredictionsAndSendGenerationConfig() throws Exception {
        var task = spy(
            TextCompletion.builder()
                .id("text_" + IdUtils.create())
                .type(TextCompletion.class.getName())
                .projectId(Property.ofValue("my-project"))
                .region(Property.ofValue("us-central1"))
                .prompt(Property.ofValue("Please tell me a joke"))
                .build()
        );
        doReturn(mock(GoogleCredentials.class)).when(task).credentials(any());
        doReturn(restClient()).when(task).restClient(any(), any());
        wireMock.stubFor(post(urlPathEqualTo(PATH)).willReturn(okJson("""
            {"candidates": [{"content": {"role": "model", "parts": [{"text": "Why did the chicken..."}]},
                             "finishReason": "STOP",
                             "safetyRatings": [{"category": "HARM_CATEGORY_HATE_SPEECH", "probability": "NEGLIGIBLE", "severityScore": 0.2}]}],
             "usageMetadata": {"promptTokenCount": 5, "candidatesTokenCount": 7, "totalTokenCount": 12}}""")));

        var runContext = runContextFactory.of(Map.of());
        var output = task.run(runContext);

        assertThat(output.getPredictions(), hasSize(1));
        assertThat(output.getPredictions().getFirst().content(), is("Why did the chicken..."));
        assertThat(output.getPredictions().getFirst().safetyAttributes().blocked(), is(false));

        var body = requestBody(0);
        assertThat(body.at("/contents/0/role").asText(), is("user"));
        assertThat(body.at("/contents/0/parts/0/text").asText(), is("Please tell me a joke"));
        assertThat(body.at("/generationConfig/temperature").asDouble(), is(closeTo(0.2, 0.0001)));
        assertThat(body.at("/generationConfig/maxOutputTokens").asInt(), is(128));
        assertThat(body.at("/generationConfig/topK").asInt(), is(40));
        assertThat(body.at("/generationConfig/topP").asDouble(), is(closeTo(0.95, 0.0001)));
        assertThat(body.has("safetySettings"), is(false));
    }

    @Test
    void shouldReturnBlockedPredictionWhenCandidateHasNoContent() throws Exception {
        var task = spy(
            TextCompletion.builder()
                .id("text_blocked_" + IdUtils.create())
                .type(TextCompletion.class.getName())
                .projectId(Property.ofValue("my-project"))
                .region(Property.ofValue("us-central1"))
                .prompt(Property.ofValue("blocked prompt"))
                .build()
        );
        doReturn(mock(GoogleCredentials.class)).when(task).credentials(any());
        doReturn(restClient()).when(task).restClient(any(), any());
        wireMock.stubFor(post(urlPathEqualTo(PATH)).willReturn(okJson("""
            {"candidates": [{"finishReason": "SAFETY"}]}""")));

        var output = task.run(runContextFactory.of(Map.of()));

        assertThat(output.getPredictions().getFirst().content(), nullValue());
        assertThat(output.getPredictions().getFirst().safetyAttributes().blocked(), is(true));
    }
}
