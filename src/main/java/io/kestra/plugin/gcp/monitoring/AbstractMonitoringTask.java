package io.kestra.plugin.gcp.monitoring;

import java.io.IOException;

import com.google.cloud.monitoring.v3.MetricServiceClient;
import com.google.cloud.monitoring.v3.MetricServiceSettings;

import io.kestra.plugin.gcp.GcpClientProxy;
import io.kestra.plugin.gcp.shared.AbstractTask;
import io.kestra.plugin.gcp.shared.CredentialService.GcpConnection;

import lombok.*;
import lombok.experimental.SuperBuilder;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
public abstract class AbstractMonitoringTask extends AbstractTask {
    protected MetricServiceClient connection(GcpConnection conn) throws IOException {
        var settings = GcpClientProxy.applyGrpc(MetricServiceSettings.newBuilder(), conn)
            .setCredentialsProvider(() -> conn.credentials())
            .build();

        return MetricServiceClient.create(settings);
    }
}
