package io.kestra.plugin.gcp.vertexai;

import java.util.List;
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
class ChatCompletionTest extends VertexAiWireMock {
    @Inject
    private RunContextFactory runContextFactory;

    @Test
    void shouldReplayTheConversationWithEachMessage() throws Exception {
        var task = spy(
            ChatCompletion.builder()
                .id("chat_" + IdUtils.create())
                .type(ChatCompletion.class.getName())
                .projectId(Property.ofValue("my-project"))
                .region(Property.ofValue("us-central1"))
                .modelId(Property.ofValue("gemini-2.0-flash"))
                .history(List.of(ChatCompletion.Message.builder().content(Property.ofValue("earlier question")).build()))
                .messages(
                    List.of(
                        ChatCompletion.Message.builder().content(Property.ofValue("first")).build(),
                        ChatCompletion.Message.builder().content(Property.ofValue("second")).build()
                    )
                )
                .build()
        );
        doReturn(mock(GoogleCredentials.class)).when(task).credentials(any());
        doReturn(restClient()).when(task).restClient(any(), any());
        wireMock.stubFor(
            post(urlPathEqualTo("/v1/projects/my-project/locations/us-central1/publishers/google/models/gemini-2.0-flash:generateContent"))
                .willReturn(okJson("""
                    {"candidates": [{"content": {"role": "model", "parts": [{"text": "answer"}]}, "finishReason": "STOP"}],
                     "usageMetadata": {"promptTokenCount": 1, "candidatesTokenCount": 2, "totalTokenCount": 3}}"""))
        );

        var output = task.run(runContextFactory.of(Map.of()));

        assertThat(output.getPredictions(), hasSize(2));
        assertThat(output.getPredictions().getFirst().content(), is("answer"));

        var first = requestBody(0).path("contents");
        assertThat(first.size(), is(2));
        assertThat(first.at("/0/parts/0/text").asText(), is("earlier question"));
        assertThat(first.at("/1/parts/0/text").asText(), is("first"));

        var second = requestBody(1).path("contents");
        assertThat(second.size(), is(4));
        assertThat(second.at("/2/role").asText(), is("model"));
        assertThat(second.at("/2/parts/0/text").asText(), is("answer"));
        assertThat(second.at("/3/parts/0/text").asText(), is("second"));
    }
}
