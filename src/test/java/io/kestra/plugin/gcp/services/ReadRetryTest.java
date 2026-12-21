package io.kestra.plugin.gcp.services;

import java.util.Date;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.github.tomakehurst.wiremock.WireMockServer;
import com.github.tomakehurst.wiremock.core.WireMockConfiguration;
import com.github.tomakehurst.wiremock.stubbing.Scenario;
import com.google.api.client.http.GenericUrl;
import com.google.api.client.http.HttpResponseException;
import com.google.api.client.http.javanet.NetHttpTransport;
import com.google.auth.http.HttpCredentialsAdapter;
import com.google.auth.oauth2.AccessToken;
import com.google.auth.oauth2.GoogleCredentials;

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

    @Test
    void retriesAGetThatTimesOutWhileReading() throws Exception {
        wireMock.stubFor(
            get(urlPathEqualTo("/resource")).inScenario("slow").whenScenarioStateIs(Scenario.STARTED)
                .willReturn(aResponse().withStatus(200).withBody("late").withFixedDelay(1500)).willSetStateTo("fast")
        );
        wireMock.stubFor(
            get(urlPathEqualTo("/resource")).inScenario("slow").whenScenarioStateIs("fast")
                .willReturn(aResponse().withStatus(200).withBody("ok"))
        );

        var factory = new NetHttpTransport().createRequestFactory(request ->
        {
            ReadRetry.apply(request);
            request.setReadTimeout(500);
        });
        var response = factory.buildGetRequest(url()).execute();

        assertThat(response.parseAsString(), is("ok"));
        wireMock.verify(2, getRequestedFor(urlPathEqualTo("/resource")));
    }

    @Test
    void stopsRetryingOnceTheElapsedCapIsSpent() {
        wireMock.stubFor(get(urlPathEqualTo("/resource")).willReturn(aResponse().withStatus(200).withFixedDelay(1500)));

        var factory = new NetHttpTransport().createRequestFactory(request ->
        {
            ReadRetry.apply(request, 1000);
            request.setReadTimeout(500);
        });

        assertThrows(java.net.SocketTimeoutException.class, () -> factory.buildGetRequest(url()).execute());
        wireMock.verify(2, getRequestedFor(urlPathEqualTo("/resource")));
    }

    @Test
    void keepsTheHandlerInstalledBeforeSoTheTokenCanBeRefreshed() throws Exception {
        wireMock.stubFor(
            get(urlPathEqualTo("/resource")).inScenario("auth").whenScenarioStateIs(Scenario.STARTED)
                .willReturn(aResponse().withStatus(401)).willSetStateTo("refreshed")
        );
        wireMock.stubFor(
            get(urlPathEqualTo("/resource")).inScenario("auth").whenScenarioStateIs("refreshed")
                .willReturn(aResponse().withStatus(200).withBody("ok"))
        );

        var refreshes = new AtomicInteger();
        var factory = new NetHttpTransport().createRequestFactory(request ->
        {
            request.setUnsuccessfulResponseHandler((failed, response, supportsRetry) -> response.getStatusCode() == 401 && refreshes.incrementAndGet() > 0);
            ReadRetry.apply(request);
        });
        var response = factory.buildGetRequest(url()).execute();

        assertThat(response.parseAsString(), is("ok"));
        assertThat(refreshes.get(), is(1));
    }

    @Test
    void stillRetriesAfterTheCredentialsAdapterRefreshedTheToken() throws Exception {
        wireMock.stubFor(
            get(urlPathEqualTo("/resource")).inScenario("chain").whenScenarioStateIs(Scenario.STARTED)
                .willReturn(aResponse().withStatus(401)).willSetStateTo("unavailable")
        );
        wireMock.stubFor(
            get(urlPathEqualTo("/resource")).inScenario("chain").whenScenarioStateIs("unavailable")
                .willReturn(aResponse().withStatus(503)).willSetStateTo("healthy")
        );
        wireMock.stubFor(
            get(urlPathEqualTo("/resource")).inScenario("chain").whenScenarioStateIs("healthy")
                .willReturn(aResponse().withStatus(200).withBody("ok"))
        );

        var refreshes = new AtomicInteger();
        var credentials = new GoogleCredentials(new AccessToken("stale", new Date(System.currentTimeMillis() + 3_600_000))) {
            @Override
            public AccessToken refreshAccessToken() {
                refreshes.incrementAndGet();
                return new AccessToken("fresh", new Date(System.currentTimeMillis() + 3_600_000));
            }
        };
        var adapter = new HttpCredentialsAdapter(credentials);

        var factory = new NetHttpTransport().createRequestFactory(request ->
        {
            adapter.initialize(request);
            ReadRetry.apply(request);
        });
        var response = factory.buildGetRequest(url()).execute();

        assertThat(response.parseAsString(), is("ok"));
        assertThat(refreshes.get(), is(1));
        wireMock.verify(3, getRequestedFor(urlPathEqualTo("/resource")));
    }
}
