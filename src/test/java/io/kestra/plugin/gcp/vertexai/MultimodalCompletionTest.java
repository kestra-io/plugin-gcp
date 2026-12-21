package io.kestra.plugin.gcp.vertexai;

import java.io.ByteArrayInputStream;
import java.util.Base64;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import com.google.auth.oauth2.GoogleCredentials;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.storages.StorageInterface;
import io.kestra.core.utils.IdUtils;

import jakarta.inject.Inject;

import static com.github.tomakehurst.wiremock.client.WireMock.okJson;
import static com.github.tomakehurst.wiremock.client.WireMock.post;
import static com.github.tomakehurst.wiremock.client.WireMock.urlPathMatching;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;

@KestraTest
class MultimodalCompletionTest extends VertexAiWireMock {
    @Inject
    private RunContextFactory runContextFactory;

    @Inject
    private StorageInterface storageInterface;

    private MultimodalCompletion task(List<MultimodalCompletion.Content> contents) throws Exception {
        var task = spy(
            MultimodalCompletion.builder()
                .id("multimodal_" + IdUtils.create())
                .type(MultimodalCompletion.class.getName())
                .projectId(Property.ofValue("my-project"))
                .region(Property.ofValue("us-central1"))
                .contents(contents)
                .build()
        );
        doReturn(mock(GoogleCredentials.class)).when(task).credentials(any());
        doReturn(restClient()).when(task).restClient(any(), any());
        return task;
    }

    @Test
    void shouldReturnTextAndSafetyRatings() throws Exception {
        var task = task(List.of(new MultimodalCompletion.Content(null, Property.ofValue("Tell me a joke"))));
        wireMock.stubFor(post(urlPathMatching("/v1/.*:generateContent")).willReturn(okJson("""
            {"candidates": [{"content": {"parts": [{"text": "A joke."}]}, "finishReason": "STOP",
                             "safetyRatings": [{"category": "HARM_CATEGORY_HARASSMENT", "probability": "LOW", "blocked": false}]}]}""")));

        var output = task.run(runContextFactory.of(Map.of()));

        assertThat(output.getText(), is("A joke."));
        assertThat(output.getFinishReason(), is("STOP"));
        assertThat(output.isBlocked(), is(false));
        assertThat(output.getSafetyRatings().getFirst().getCategory(), is("HARM_CATEGORY_HARASSMENT"));
        assertThat(output.getSafetyRatings().getFirst().getProbability(), is("LOW"));
        assertThat(requestBody(0).at("/contents/0/parts/0/text").asText(), is("Tell me a joke"));
    }

    @Test
    void shouldFlagBlockedResponseOnSafetyFinishReason() throws Exception {
        var task = task(List.of(new MultimodalCompletion.Content(null, Property.ofValue("bad"))));
        wireMock.stubFor(post(urlPathMatching("/v1/.*:generateContent")).willReturn(okJson("""
            {"candidates": [{"finishReason": "SAFETY"}]}""")));

        var output = task.run(runContextFactory.of(Map.of()));

        assertThat(output.isBlocked(), is(true));
        assertThat(output.getText(), nullValue());
        assertThat(output.getFinishReason(), is("SAFETY"));
    }

    @Test
    void shouldSendStoredFileAsInlineData() throws Exception {
        var runContext = runContextFactory.of(Map.of());
        var image = new byte[] { 1, 2, 3, 4 };
        var uri = runContext.storage().putFile(new ByteArrayInputStream(image), "image.jpg");

        var task = task(
            List.of(
                new MultimodalCompletion.Content(null, Property.ofValue("Describe this image")),
                new MultimodalCompletion.Content(Property.ofValue("image/jpeg"), Property.ofValue(uri.toString()))
            )
        );
        wireMock.stubFor(post(urlPathMatching("/v1/.*:generateContent")).willReturn(okJson("""
            {"candidates": [{"content": {"parts": [{"text": "A cat."}]}, "finishReason": "STOP"}]}""")));

        var output = task.run(runContext);

        assertThat(output.getText(), is("A cat."));
        var parts = requestBody(0).at("/contents/0/parts");
        assertThat(parts.size(), is(2));
        assertThat(parts.at("/1/inlineData/mimeType").asText(), is("image/jpeg"));
        assertThat(parts.at("/1/inlineData/data").asText(), is(Base64.getEncoder().encodeToString(image)));
    }
}
