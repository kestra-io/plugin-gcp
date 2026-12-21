package io.kestra.plugin.gcp.vertexai;

import java.util.Map;

import org.junit.jupiter.api.Test;

import io.kestra.core.serializers.JacksonMapper;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.get;
import static com.github.tomakehurst.wiremock.client.WireMock.okJson;
import static com.github.tomakehurst.wiremock.client.WireMock.post;
import static com.github.tomakehurst.wiremock.client.WireMock.urlPathEqualTo;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.*;
import static org.junit.jupiter.api.Assertions.assertThrows;

class VertexAiRestClientTest extends VertexAiWireMock {

    @Test
    void shouldPostJsonAndParseTheResponse() throws Exception {
        wireMock.stubFor(post(urlPathEqualTo("/v1/projects/p/locations/r/customJobs/1:cancel")).willReturn(okJson("{}")));

        var response = restClient().post("projects/p/locations/r/customJobs/1:cancel", Map.of());

        assertThat(response.isObject(), is(true));
        assertThat(requestPath(0), is("/v1/projects/p/locations/r/customJobs/1:cancel"));
    }

    @Test
    void shouldFailWithStatusAndGoogleMessage() {
        wireMock.stubFor(
            get(urlPathEqualTo("/v1/projects/p/locations/r/customJobs/1"))
                .willReturn(aResponse().withStatus(404).withBody("""
                    {"error": {"code": 404, "message": "CustomJob not found"}}"""))
        );

        var exception = assertThrows(IllegalStateException.class, () -> restClient().get("projects/p/locations/r/customJobs/1"));

        assertThat(exception.getMessage(), allOf(containsString("HTTP 404"), containsString("CustomJob not found")));
    }

    @Test
    void shouldPollTheOperationUntilDone() throws Exception {
        wireMock.stubFor(get(urlPathEqualTo("/v1/projects/p/operations/9")).willReturn(okJson("""
            {"name": "projects/p/operations/9", "done": true}""")));

        var pending = JacksonMapper.ofJson().readTree("""
            {"name": "projects/p/operations/9", "done": false}""");

        restClient().awaitOperation(pending, "delete job");

        assertThat(wireMock.getAllServeEvents(), hasSize(1));
    }

    @Test
    void shouldFailWhenTheOperationReportsAnError() throws Exception {
        var failed = JacksonMapper.ofJson().readTree("""
            {"name": "projects/p/operations/9", "done": true, "error": {"message": "job is running"}}""");

        var exception = assertThrows(IllegalStateException.class, () -> restClient().awaitOperation(failed, "delete job"));

        assertThat(exception.getMessage(), containsString("job is running"));
    }

    @Test
    void shouldResolveModelResources() {
        assertThat(VertexAiRestClient.modelResource("p", "r", "gemini-pro"), is("projects/p/locations/r/publishers/google/models/gemini-pro"));
        assertThat(VertexAiRestClient.modelResource("p", "r", "publishers/google/models/x"), is("projects/p/locations/r/publishers/google/models/x"));
        assertThat(VertexAiRestClient.modelResource("p", "r", "projects/o/locations/r/endpoints/1"), is("projects/o/locations/r/endpoints/1"));
    }

    @Test
    void shouldRejectARegionThatCouldRedirectTheToken() {
        for (var region : new String[]{"attacker.example/x?", "attacker.example#", "us-central1.evil.com", "us-central1/../x", "", "US-CENTRAL1"}) {
            var exception = assertThrows(IllegalArgumentException.class, () -> VertexAiRestClient.of(null, region));
            assertThat(exception.getMessage(), containsString("must be a valid GCP region"));
        }
    }
}
