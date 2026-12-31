package io.kestra.plugin.gcp.gcs;

import java.net.URI;
import java.net.URISyntaxException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import com.google.auth.ServiceAccountSigner;
import com.google.auth.oauth2.ServiceAccountCredentials;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.BlobInfo;
import com.google.cloud.storage.Storage;

import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTask;
import io.kestra.core.runners.RunContext;
import io.kestra.plugin.gcp.GcpClientProxy;

import io.swagger.v3.oas.annotations.media.Schema;
import lombok.Builder;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.ToString;
import lombok.experimental.SuperBuilder;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Plugin(
    examples = {
        @Example(
            full = true,
            title = "Generate a signed GET URL for a GCS object and share it via Slack",
            code = """
                id: gcp_gcs_report_and_share
                namespace: company.analytics

                inputs:
                  - id: report
                    type: FILE

                tasks:
                  - id: upload_report
                    type: io.kestra.plugin.gcp.gcs.Upload
                    from: "{{ inputs.report }}"
                    to: gs://private-analytics-reports/monthly-summary.pdf

                  - id: sign_url
                    type: io.kestra.plugin.gcp.gcs.GenerateSignedUrl
                    serviceAccount: "{{ secret('GCP_SERVICE_ACCOUNT_JSON') }}"
                    from: "{{ outputs.upload_report.uri }}"
                    duration: PT1H
                    httpMethod: GET

                  - id: notify_slack
                    type: io.kestra.plugin.slack.notifications.SlackIncomingWebhook
                    url: "{{ secret('SLACK_WEBHOOK_URL') }}"
                    payload: |
                      {
                        "text": "Monthly report is ready for download (valid for 1 hour): {{ outputs.sign_url.uri }}"
                      }
                """
        ),
        @Example(
            full = true,
            title = "Generate a signed PUT URL with Content-Type for an external upload",
            code = """
                id: gcs_generate_partner_upload_url
                namespace: company.integrations

                tasks:
                  - id: create_upload_slot
                    type: io.kestra.plugin.gcp.gcs.GenerateSignedUrl
                    serviceAccount: "{{ secret('GCP_SERVICE_ACCOUNT_JSON') }}"
                    bucket: partner-ingestion-bucket
                    blob: "inbound/partner_batch_{{ execution.startDate | date('yyyyMMdd') }}.csv"
                    httpMethod: PUT
                    contentType: "text/csv"
                    duration: PT4H
                """
        )
    }
)
@Schema(
    title = "Generate a V4 signed URL for a GCS object",
    description = """
        Generates a time-limited V4 signed URL for a Google Cloud Storage object without making the bucket public.
        Target either `from` (`gs://bucket/path/to/object`) or both `bucket` and `blob`.
        Requires signing-capable credentials (a service account key or a service account with `iam.serviceAccounts.signBlob`)."""
)
public class GenerateSignedUrl extends AbstractGcs implements RunnableTask<GenerateSignedUrl.Output> {
    private static final Duration DEFAULT_DURATION = Duration.ofMinutes(15);
    private static final Duration MAX_IAM_SIGNBLOB_TTL = Duration.ofHours(12);
    private static final Duration MAX_V4_TTL = Duration.ofDays(7);
    private static final HttpMethod DEFAULT_HTTP_METHOD = HttpMethod.GET;
    private static final String CANNOT_SIGN = "The configured credentials cannot sign URLs. Provide a 'serviceAccount' JSON key, configure 'impersonatedServiceAccount', or grant 'iam.serviceAccounts.signBlob' to the service account.";

    @Schema(
        title = "Source object URI",
        description = """
            Full `gs://` URI of the target object (mutually exclusive with `bucket` and `blob`).
            Special characters are percent-encoded while `+` is preserved literally in the object name."""
    )
    @PluginProperty(group = "main")
    private Property<String> from;

    @Schema(
        title = "Bucket name",
        description = """
            Target GCS bucket name. Required when `from` is not provided, and mutually exclusive with `from`."""
    )
    @PluginProperty(group = "main")
    private Property<String> bucket;

    @Schema(
        title = "Blob path",
        description = """
            Target object path inside the bucket (`+` is preserved literally).
            Required when `from` is not provided, and mutually exclusive with `from`."""
    )
    @PluginProperty(group = "main")
    private Property<String> blob;

    @Builder.Default
    @Schema(
        title = "URL validity duration",
        description = """
            Validity duration of the signed URL (ISO-8601 duration, e.g. `PT15M`, `PT1H`, `P1D`).
            Defaults to 15 minutes. Maximum 7 days for V4 signatures with a service account key (longer durations are capped at 7 days).
            URLs signed through IAM `signBlob` (`impersonatedServiceAccount` or metadata-server credentials) are only guaranteed for up to 12 hours."""
    )
    @PluginProperty(group = "advanced")
    private Property<Duration> duration = Property.ofValue(DEFAULT_DURATION);

    @Builder.Default
    @Schema(
        title = "HTTP method",
        description = """
            HTTP method authorized by the signed URL (`GET`, `PUT`, `POST`, `DELETE`, or `HEAD`).
            Defaults to `GET`."""
    )
    @PluginProperty(group = "main")
    private Property<HttpMethod> httpMethod = Property.ofValue(DEFAULT_HTTP_METHOD);

    @Schema(
        title = "Content-Type header",
        description = """
            Optional expected `Content-Type` header included in the V4 signature (commonly used for `PUT` upload URLs).
            When set, the client must send this exact `Content-Type` header (also exposed in `outputs.<task>.headers`)."""
    )
    @PluginProperty(group = "advanced")
    private Property<String> contentType;

    @Builder.Default
    @Schema(
        title = "Whether OpenTelemetry tracing is enabled",
        description = "When enabled, the underlying SDK will send OpenTelemetry traces to the configured collector, see https://kestra.io/docs/administrator-guide/open-telemetry for more information on how to configure a collector."
    )
    @PluginProperty(group = "advanced")
    protected Property<Boolean> enableOpenTelemetryTracing = Property.ofValue(true);

    @Override
    public Output run(RunContext runContext) throws Exception {
        var rFrom = runContext.render(this.from).as(String.class).orElse(null);
        var rBucket = runContext.render(this.bucket).as(String.class).orElse(null);
        var rBlob = runContext.render(this.blob).as(String.class).orElse(null);
        var rDuration = runContext.render(this.duration).as(Duration.class).orElse(DEFAULT_DURATION);
        var rHttpMethod = runContext.render(this.httpMethod).as(HttpMethod.class).orElse(DEFAULT_HTTP_METHOD);
        var rContentType = runContext.render(this.contentType).as(String.class).orElse(null);

        if (rDuration.toSeconds() <= 0) {
            throw new IllegalArgumentException("Property 'duration' must be at least 1 second, got '%s'.".formatted(rDuration));
        }

        var target = resolveTarget(rFrom, rBucket, rBlob);

        var ttlSeconds = Math.min(rDuration.toSeconds(), MAX_V4_TTL.toSeconds());
        if (rDuration.compareTo(MAX_V4_TTL) > 0) {
            runContext.logger().warn(
                "Requested signed URL duration '{}' exceeds the V4 maximum of 7 days, capping to 7 days ({} seconds).",
                rDuration,
                ttlSeconds
            );
        }

        var options = new ArrayList<Storage.SignUrlOption>();
        options.add(Storage.SignUrlOption.withV4Signature());
        options.add(Storage.SignUrlOption.httpMethod(com.google.cloud.storage.HttpMethod.valueOf(rHttpMethod.name())));

        var headers = new HashMap<String, String>();
        if (rHttpMethod == HttpMethod.POST) {
            headers.put("x-goog-resumable", "start");
        }
        if (rContentType != null && !rContentType.isBlank()) {
            headers.put("Content-Type", rContentType);
        }
        if (!headers.isEmpty()) {
            options.add(Storage.SignUrlOption.withExtHeaders(headers));
        }

        var blobInfo = BlobInfo.newBuilder(BlobId.of(target.bucket(), target.blob())).build();
        var expiration = Instant.now().plusSeconds(ttlSeconds);

        var conn = this.gcpConnection(runContext);
        try (var scope = GcpClientProxy.scope(conn); var storage = AbstractGcs.storage(runContext, conn, this.projectId, this.enableOpenTelemetryTracing)) {
            if (!(conn.credentials() instanceof ServiceAccountSigner)) {
                throw new IllegalStateException(CANNOT_SIGN);
            }
            if (!(conn.credentials() instanceof ServiceAccountCredentials) && rDuration.compareTo(MAX_IAM_SIGNBLOB_TTL) > 0) {
                runContext.logger().warn(
                    "Requested signed URL duration '{}' exceeds 12 hours, the maximum guaranteed lifetime for URLs signed through IAM signBlob (impersonatedServiceAccount or metadata-server credentials). Use a service account key for longer URLs.",
                    rDuration
                );
            }

            var signedUrl = storage.signUrl(
                blobInfo,
                ttlSeconds,
                TimeUnit.SECONDS,
                options.toArray(Storage.SignUrlOption[]::new)
            );

            return Output.builder()
                .uri(signedUrl.toURI())
                .expiration(expiration)
                .bucket(target.bucket())
                .blob(target.blob())
                .headers(Map.copyOf(headers))
                .build();
        } catch (ServiceAccountSigner.SigningException e) {
            throw new IllegalStateException(CANNOT_SIGN, e);
        }
    }

    private static ResolvedTarget resolveTarget(String rFrom, String rBucket, String rBlob) {
        var hasFrom = rFrom != null && !rFrom.isBlank();
        var hasBucket = rBucket != null && !rBucket.isBlank();
        var hasBlob = rBlob != null && !rBlob.isBlank();

        if (hasFrom && (hasBucket || hasBlob)) {
            throw new IllegalArgumentException(
                "Property 'from' is mutually exclusive with 'bucket' and 'blob'. Provide either 'from' (gs:// URI) or both 'bucket' and 'blob'."
            );
        }

        if (hasFrom) {
            URI parsed;
            try {
                parsed = new URI(encode(rFrom));
            } catch (URISyntaxException e) {
                throw new IllegalArgumentException(
                    "Property 'from' must be a valid gs:// object URI (e.g. 'gs://my-bucket/path/file.csv'), got '%s'.".formatted(rFrom),
                    e
                );
            }
            if (
                !"gs".equalsIgnoreCase(parsed.getScheme())
                    || parsed.getAuthority() == null || parsed.getAuthority().isBlank()
                    || parsed.getPath() == null || parsed.getPath().length() <= 1
            ) {
                throw new IllegalArgumentException(
                    "Property 'from' must be a valid gs:// object URI (e.g. 'gs://my-bucket/path/file.csv'), got '%s'.".formatted(rFrom)
                );
            }
            return new ResolvedTarget(parsed.getAuthority(), parsed.getPath().substring(1));
        }

        if (hasBucket && hasBlob) {
            return new ResolvedTarget(rBucket, rBlob);
        }

        throw new IllegalArgumentException(
            "Provide either 'from' (gs:// URI) or both 'bucket' and 'blob' to generate a signed URL."
        );
    }

    private record ResolvedTarget(String bucket, String blob) {
    }

    public enum HttpMethod {
        GET,
        PUT,
        POST,
        DELETE,
        HEAD
    }

    @Builder
    @Getter
    public static class Output implements io.kestra.core.models.tasks.Output {
        @Schema(
            title = "Signed URL",
            description = """
                The generated HTTPS V4 signed URL. Anyone with this URL can perform the authorized operation until it expires."""
        )
        private final URI uri;

        @Schema(
            title = "Expiration timestamp",
            description = """
                Timestamp when the signed URL expires."""
        )
        private final Instant expiration;

        @Schema(
            title = "Bucket",
            description = """
                Resolved GCS bucket name."""
        )
        private final String bucket;

        @Schema(
            title = "Blob",
            description = """
                Resolved GCS object path."""
        )
        private final String blob;

        @Schema(
            title = "Required headers",
            description = """
                HTTP headers included in the V4 signature (for example, `Content-Type`) that the client must send unchanged."""
        )
        private final Map<String, String> headers;
    }
}
