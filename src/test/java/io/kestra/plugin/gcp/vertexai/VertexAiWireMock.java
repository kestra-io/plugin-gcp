package io.kestra.plugin.gcp.vertexai;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;

import com.fasterxml.jackson.databind.JsonNode;
import com.github.tomakehurst.wiremock.WireMockServer;
import com.github.tomakehurst.wiremock.core.WireMockConfiguration;
import com.google.api.client.http.javanet.NetHttpTransport;

import io.kestra.core.serializers.JacksonMapper;

abstract class VertexAiWireMock {
    protected WireMockServer wireMock;

    @BeforeEach
    void startWireMock() {
        wireMock = new WireMockServer(WireMockConfiguration.wireMockConfig().dynamicPort());
        wireMock.start();
    }

    @AfterEach
    void stopWireMock() {
        wireMock.stop();
    }

    protected VertexAiRestClient restClient() {
        return new VertexAiRestClient(new NetHttpTransport().createRequestFactory(), wireMock.baseUrl());
    }

    protected JsonNode requestBody(int index) throws Exception {
        var requests = wireMock.getAllServeEvents().reversed();
        return JacksonMapper.ofJson().readTree(requests.get(index).getRequest().getBodyAsString());
    }

    protected String requestPath(int index) {
        return wireMock.getAllServeEvents().reversed().get(index).getRequest().getUrl();
    }
}
