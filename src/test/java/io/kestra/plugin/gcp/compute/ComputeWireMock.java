package io.kestra.plugin.gcp.compute;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;

import com.github.tomakehurst.wiremock.WireMockServer;
import com.github.tomakehurst.wiremock.core.WireMockConfiguration;
import com.google.api.client.http.javanet.NetHttpTransport;
import com.google.api.client.json.gson.GsonFactory;
import com.google.api.services.compute.Compute;

abstract class ComputeWireMock {
    static final String INSTANCES = "/compute/v1/projects/my-project/zones/us-central1-a/instances";
    static final String OPERATIONS = "/compute/v1/projects/my-project/zones/us-central1-a/operations";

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

    protected Compute compute() {
        return new Compute.Builder(new NetHttpTransport(), GsonFactory.getDefaultInstance(), null)
            .setRootUrl(wireMock.baseUrl() + "/")
            .build();
    }

    protected static String operation(String status) {
        return """
            {"name": "op-1", "status": "%s"}""".formatted(status);
    }

    protected static String instance(String status) {
        return """
            {"name": "vm1", "id": "123", "status": "%s",
             "networkInterfaces": [{"networkIP": "10.0.0.2", "accessConfigs": [{"natIP": "34.1.2.3"}]}]}""".formatted(status);
    }
}
