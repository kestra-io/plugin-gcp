package io.kestra.plugin.gcp.gcs;

import java.security.KeyPairGenerator;
import java.security.interfaces.RSAPrivateKey;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Test;

import com.google.auth.ServiceAccountSigner;
import com.google.auth.oauth2.ServiceAccountCredentials;
import com.google.cloud.storage.BlobInfo;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageOptions;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContext;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.utils.IdUtils;
import io.kestra.core.utils.TestsUtils;

import jakarta.inject.Inject;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@KestraTest
class GenerateSignedUrlTest {
    @Inject
    private RunContextFactory runContextFactory;

    @Test
    void shouldGenerateV4SignedGetUrlFromGsUri() throws Exception {
        var storage = storageWithInMemoryRsaKey();
        var task = spy(
            GenerateSignedUrl.builder()
                .id(IdUtils.create())
                .type(GenerateSignedUrl.class.getName())
                .from(Property.ofValue("gs://my-bucket/reports/monthly summary.pdf"))
                .duration(Property.ofValue(Duration.ofHours(1)))
                .build()
        );
        doReturn(storage).when(task).connection(any(RunContext.class));

        var before = Instant.now();
        var runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());
        var output = task.run(runContext);

        assertThat(output.getBucket(), is("my-bucket"));
        assertThat(output.getBlob(), is("reports/monthly summary.pdf"));
        assertThat(output.getHttpMethod(), is("GET"));
        assertThat(output.getHeaders(), is(Map.of()));
        assertThat(output.getExpiration(), greaterThan(before.plusSeconds(3590)));

        var url = output.getUri().toString();
        assertThat(url, containsString("https://storage.googleapis.com/my-bucket/reports/monthly%20summary.pdf"));
        assertThat(url, containsString("X-Goog-Algorithm=GOOG4-RSA-SHA256"));
        assertThat(url, containsString("X-Goog-Expires=3600"));
    }

    @Test
    void shouldGenerateV4SignedPutUrlWithContentTypeAndHeaders() throws Exception {
        var storage = storageWithInMemoryRsaKey();
        var task = spy(
            GenerateSignedUrl.builder()
                .id(IdUtils.create())
                .type(GenerateSignedUrl.class.getName())
                .bucket(Property.ofExpression("{{ inputs.bucket }}"))
                .blob(Property.ofValue("inbound/batch.csv"))
                .httpMethod(Property.ofValue(GenerateSignedUrl.HttpMethod.PUT))
                .contentType(Property.ofValue("text/csv"))
                .duration(Property.ofValue(Duration.ofHours(4)))
                .build()
        );
        doReturn(storage).when(task).connection(any(RunContext.class));

        var runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of("bucket", "partner-bucket"));
        var output = task.run(runContext);

        assertThat(output.getBucket(), is("partner-bucket"));
        assertThat(output.getBlob(), is("inbound/batch.csv"));
        assertThat(output.getHttpMethod(), is("PUT"));
        assertThat(output.getHeaders(), is(Map.of("Content-Type", "text/csv")));

        var url = output.getUri().toString();
        assertThat(url, containsString("X-Goog-Expires=14400"));
        assertThat(url, containsString("content-type"));
    }

    @Test
    void shouldGenerateV4SignedPostUrlWithResumableHeader() throws Exception {
        var storage = storageWithInMemoryRsaKey();
        var task = spy(
            GenerateSignedUrl.builder()
                .id(IdUtils.create())
                .type(GenerateSignedUrl.class.getName())
                .bucket(Property.ofValue("partner-bucket"))
                .blob(Property.ofValue("inbound/resumable.bin"))
                .httpMethod(Property.ofValue(GenerateSignedUrl.HttpMethod.POST))
                .contentType(Property.ofValue("application/octet-stream"))
                .build()
        );
        doReturn(storage).when(task).connection(any(RunContext.class));

        var runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());
        var output = task.run(runContext);

        assertThat(output.getHttpMethod(), is("POST"));
        assertThat(output.getHeaders(), is(Map.of("x-goog-resumable", "start", "Content-Type", "application/octet-stream")));
        var url = output.getUri().toString();
        assertThat(url, containsString("x-goog-resumable"));
        assertThat(url, containsString("content-type"));
    }

    @Test
    void shouldPreserveLiteralPebbleBracesInFromWithoutDoubleRendering() throws Exception {
        var storage = storageWithInMemoryRsaKey();
        var task = spy(
            GenerateSignedUrl.builder()
                .id(IdUtils.create())
                .type(GenerateSignedUrl.class.getName())
                .from(Property.ofExpression("{{ inputs.uri }}"))
                .build()
        );
        doReturn(storage).when(task).connection(any(RunContext.class));

        var runContext = TestsUtils.mockRunContext(
            runContextFactory,
            task,
            Map.of("uri", "gs://my-bucket/reports/{{ 'VALUE' }}.csv")
        );
        var output = task.run(runContext);

        assertThat(output.getBucket(), is("my-bucket"));
        assertThat(output.getBlob(), is("reports/{{ 'VALUE' }}.csv"));
    }

    @Test
    void shouldPreservePlusSignIdenticallyForFromAndBucketBlob() throws Exception {
        var storageFrom = storageWithInMemoryRsaKey();
        var taskFrom = spy(
            GenerateSignedUrl.builder()
                .id(IdUtils.create())
                .type(GenerateSignedUrl.class.getName())
                .from(Property.ofValue("gs://my-bucket/reports/a+b.csv"))
                .build()
        );
        doReturn(storageFrom).when(taskFrom).connection(any(RunContext.class));

        var outputFrom = taskFrom.run(TestsUtils.mockRunContext(runContextFactory, taskFrom, Map.of()));
        assertThat(outputFrom.getBlob(), is("reports/a+b.csv"));

        var storageDirect = storageWithInMemoryRsaKey();
        var taskDirect = spy(
            GenerateSignedUrl.builder()
                .id(IdUtils.create())
                .type(GenerateSignedUrl.class.getName())
                .bucket(Property.ofValue("my-bucket"))
                .blob(Property.ofValue("reports/a+b.csv"))
                .build()
        );
        doReturn(storageDirect).when(taskDirect).connection(any(RunContext.class));

        var outputDirect = taskDirect.run(TestsUtils.mockRunContext(runContextFactory, taskDirect, Map.of()));
        assertThat(outputDirect.getBlob(), is("reports/a+b.csv"));
    }

    @Test
    void shouldCapDurationToSevenDays() throws Exception {
        var storage = storageWithInMemoryRsaKey();
        var task = spy(
            GenerateSignedUrl.builder()
                .id(IdUtils.create())
                .type(GenerateSignedUrl.class.getName())
                .bucket(Property.ofValue("my-bucket"))
                .blob(Property.ofValue("archive/dump.tar.gz"))
                .duration(Property.ofValue(Duration.ofDays(30)))
                .build()
        );
        doReturn(storage).when(task).connection(any(RunContext.class));

        var before = Instant.now();
        var runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());
        var output = task.run(runContext);
        var after = Instant.now();

        assertThat(output.getUri().toString(), containsString("X-Goog-Expires=604800"));
        assertThat(output.getExpiration(), greaterThan(before.plusSeconds(604790)));
        assertThat(output.getExpiration(), lessThanOrEqualTo(after.plusSeconds(604800)));
    }

    @Test
    void shouldCloseStorageAndExplainWhenCredentialsCannotSignUrls() throws Exception {
        var storage = mock(Storage.class);
        when(storage.signUrl(any(BlobInfo.class), anyLong(), any(TimeUnit.class), any(Storage.SignUrlOption[].class)))
            .thenThrow(new ServiceAccountSigner.SigningException("Cannot sign", new RuntimeException("missing permission")));

        var task = spy(
            GenerateSignedUrl.builder()
                .id(IdUtils.create())
                .type(GenerateSignedUrl.class.getName())
                .from(Property.ofValue("gs://my-bucket/file.csv"))
                .build()
        );
        doReturn(storage).when(task).connection(any(RunContext.class));

        var runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());
        var exception = assertThrows(IllegalStateException.class, () -> task.run(runContext));
        assertThat(exception.getMessage(), containsString("cannot sign URLs"));
        assertThat(exception.getMessage(), containsString("impersonatedServiceAccount"));
        assertThat(exception.getMessage(), containsString("iam.serviceAccounts.signBlob"));
        verify(storage).close();
    }

    @Test
    void shouldRejectInvalidTargetAndDurationInputs() {
        var bothTask = GenerateSignedUrl.builder()
            .id(IdUtils.create())
            .type(GenerateSignedUrl.class.getName())
            .from(Property.ofValue("gs://my-bucket/file.csv"))
            .bucket(Property.ofValue("my-bucket"))
            .build();
        var bothEx = assertThrows(IllegalArgumentException.class, () -> bothTask.run(TestsUtils.mockRunContext(runContextFactory, bothTask, Map.of())));
        assertThat(bothEx.getMessage(), containsString("mutually exclusive"));

        var missingTask = GenerateSignedUrl.builder()
            .id(IdUtils.create())
            .type(GenerateSignedUrl.class.getName())
            .build();
        var missingEx = assertThrows(IllegalArgumentException.class, () -> missingTask.run(TestsUtils.mockRunContext(runContextFactory, missingTask, Map.of())));
        assertThat(missingEx.getMessage(), containsString("Provide either 'from'"));

        var badSchemeTask = GenerateSignedUrl.builder()
            .id(IdUtils.create())
            .type(GenerateSignedUrl.class.getName())
            .from(Property.ofValue("https://my-bucket/file.csv"))
            .build();
        var badSchemeEx = assertThrows(IllegalArgumentException.class, () -> badSchemeTask.run(TestsUtils.mockRunContext(runContextFactory, badSchemeTask, Map.of())));
        assertThat(badSchemeEx.getMessage(), containsString("valid gs:// object URI"));

        var noPathTask = GenerateSignedUrl.builder()
            .id(IdUtils.create())
            .type(GenerateSignedUrl.class.getName())
            .from(Property.ofValue("gs://my-bucket"))
            .build();
        var noPathEx = assertThrows(IllegalArgumentException.class, () -> noPathTask.run(TestsUtils.mockRunContext(runContextFactory, noPathTask, Map.of())));
        assertThat(noPathEx.getMessage(), containsString("valid gs:// object URI"));

        var spaceBucketTask = GenerateSignedUrl.builder()
            .id(IdUtils.create())
            .type(GenerateSignedUrl.class.getName())
            .from(Property.ofValue("gs://my bucket/x"))
            .build();
        var spaceBucketEx = assertThrows(IllegalArgumentException.class, () -> spaceBucketTask.run(TestsUtils.mockRunContext(runContextFactory, spaceBucketTask, Map.of())));
        assertThat(spaceBucketEx.getMessage(), containsString("valid gs:// object URI"));

        var zeroDurationTask = GenerateSignedUrl.builder()
            .id(IdUtils.create())
            .type(GenerateSignedUrl.class.getName())
            .from(Property.ofValue("gs://my-bucket/file.csv"))
            .duration(Property.ofValue(Duration.ZERO))
            .build();
        var zeroDurationEx = assertThrows(IllegalArgumentException.class, () -> zeroDurationTask.run(TestsUtils.mockRunContext(runContextFactory, zeroDurationTask, Map.of())));
        assertThat(zeroDurationEx.getMessage(), containsString("at least 1 second"));
    }

    private static Storage storageWithInMemoryRsaKey() throws Exception {
        var keyGen = KeyPairGenerator.getInstance("RSA");
        keyGen.initialize(2048);
        var privateKey = (RSAPrivateKey) keyGen.generateKeyPair().getPrivate();

        var credentials = ServiceAccountCredentials.newBuilder()
            .setClientEmail("kestra-test@example-project.iam.gserviceaccount.com")
            .setPrivateKey(privateKey)
            .setPrivateKeyId("test-key-id")
            .build();

        return StorageOptions.newBuilder()
            .setCredentials(credentials)
            .setProjectId("example-project")
            .build()
            .getService();
    }
}
