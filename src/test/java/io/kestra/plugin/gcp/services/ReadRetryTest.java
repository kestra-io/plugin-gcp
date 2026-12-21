package io.kestra.plugin.gcp.services;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.github.tomakehurst.wiremock.WireMockServer;
import com.github.tomakehurst.wiremock.core.WireMockConfiguration;
import com.github.tomakehurst.wiremock.stubbing.Scenario;
import com.google.api.client.http.GenericUrl;
import com.google.api.client.http.HttpResponseException;
import com.google.api.client.http.javanet.NetHttpTransport;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.get;
import static com.github.tomakehurst.wiremock.client.WireMock.getRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.post;
import static com.github.tomakehurst.wiremock.client.WireMock.postRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.urlPathEqualTo;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;
import static org.junit.jupiter.api.Assertions.assertThrows;

class ReadRetryTest {
    private WireMockServer wireMock;

    @BeforeEach
    void start() {
        wireMock = new WireMockServer(WireMockConfiguration.wireMockConfig().dynamicPort());
        wireMock.start();
    }

    @AfterEach
    void stop() {
        wireMock.stop();
    }

    private GenericUrl url() {
        return new GenericUrl(wireMock.baseUrl() + "/resource");
    }

    @Test
    void retriesAGetAfterAServerError() throws Exception {
        wireMock.stubFor(
            get(urlPathEqualTo("/resource")).inScenario("flaky").whenScenarioStateIs(Scenario.STARTED)
                .willReturn(aResponse().withStatus(503)).willSetStateTo("recovered")
        );
        wireMock.stubFor(
            get(urlPathEqualTo("/resource")).inScenario("flaky").whenScenarioStateIs("recovered")
                .willReturn(aResponse().withStatus(200).withBody("ok"))
        );

        var factory = new NetHttpTransport().createRequestFactory(ReadRetry::apply);
        var response = factory.buildGetRequest(url()).execute();

        assertThat(response.parseAsString(), is("ok"));
        wireMock.verify(2, getRequestedFor(urlPathEqualTo("/resource")));
    }

    @Test
    void doesNotRetryAClientError() {
        wireMock.stubFor(get(urlPathEqualTo("/resource")).willReturn(aResponse().withStatus(404)));

        var factory = new NetHttpTransport().createRequestFactory(ReadRetry::apply);

        assertThrows(HttpResponseException.class, () -> factory.buildGetRequest(url()).execute());
        wireMock.verify(1, getRequestedFor(urlPathEqualTo("/resource")));
    }

    @Test
    void neverReplaysAPost() {
        wireMock.stubFor(post(urlPathEqualTo("/resource")).willReturn(aResponse().withStatus(503)));

        var factory = new NetHttpTransport().createRequestFactory(ReadRetry::apply);

        assertThrows(HttpResponseException.class, () -> factory.buildPostRequest(url(), null).execute());
        wireMock.verify(1, postRequestedFor(urlPathEqualTo("/resource")));
    }
}
