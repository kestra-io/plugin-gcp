package io.kestra.plugin.gcp;

import java.net.Proxy;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.stream.Stream;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.slf4j.event.Level;

import com.google.api.client.http.GenericUrl;

import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.executions.LogEntry;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTask;
import io.kestra.core.queues.QueueFactoryInterface;
import io.kestra.core.queues.QueueInterface;
import io.kestra.core.runners.RunContext;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.utils.IdUtils;
import io.kestra.core.utils.TestsUtils;
import io.kestra.plugin.core.log.Log;
import io.kestra.plugin.gcp.bigquery.Query;
import io.kestra.plugin.gcp.compute.Stop;
import io.kestra.plugin.gcp.dataflow.GetJob;
import io.kestra.plugin.gcp.dataproc.clusters.Delete;
import io.kestra.plugin.gcp.dataproc.jobs.SparkSubmit;
import io.kestra.plugin.gcp.gcs.Trigger;
import io.kestra.plugin.gcp.vertexai.Embeddings;
import io.kestra.plugin.gcp.vertexai.TextCompletion;

import jakarta.inject.Inject;
import jakarta.inject.Named;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

// Each client family reaches an authenticated CONNECT on a Basic-auth proxy; targets are non-loopback because the plugin bypasses loopback.
@KestraTest
class ProxySupportTest {
    private static final String USERNAME = "qa";
    private static final String PASSWORD = "s3cr3t-pw";
    private static final String TOKEN_URI = "http://oauth2.invalid/token";
    private static final long TIMEOUT_MILLIS = 60_000;

    @Inject
    private RunContextFactory runContextFactory;

    @Inject
    @Named(QueueFactoryInterface.WORKERTASKLOG_NAMED)
    private QueueInterface<LogEntry> logQueue;

    private final List<LogEntry> logs = new CopyOnWriteArrayList<>();
    private final List<AutoCloseable> closeables = new ArrayList<>();

    // The clients retry a refused tunnel for a long time, so the calls run in the background.
    private final ExecutorService background = Executors.newCachedThreadPool(runnable ->
    {
        var thread = new Thread(runnable, "proxy-test-call");
        thread.setDaemon(true);
        return thread;
    });

    @AfterEach
    void tearDown() throws Exception {
        background.shutdownNow();
        for (var closeable : closeables) {
            closeable.close();
        }
    }

    private TestProxy startProxy() throws Exception {
        var proxy = new TestProxy(USERNAME, PASSWORD);
        closeables.add(proxy);
        return proxy;
    }

    private static ProxyConfiguration proxyConfiguration(TestProxy proxy, String password, Proxy.Type type) {
        var builder = ProxyConfiguration.builder()
            .address(Property.ofValue(proxy.host()))
            .port(Property.ofValue(proxy.port()))
            .username(Property.ofValue(USERNAME))
            .password(Property.ofValue(password));
        if (type != null) {
            builder.type(Property.ofValue(type));
        }
        return builder.build();
    }

    private static Property<String> serviceAccount() throws Exception {
        return TestKeys.serviceAccount(TOKEN_URI);
    }

    private RunContext runContext() {
        logs.clear();
        TestsUtils.receive(logQueue, either -> logs.add(either.getLeft()));
        var task = Log.builder()
            .id("proxy-test-" + IdUtils.create())
            .type(Log.class.getName())
            .message(Property.ofValue("noop"))
            .build();
        return TestsUtils.mockRunContext(runContextFactory, task, Map.of());
    }

    private void awaitAuthenticatedConnect(TestProxy proxy, String target) throws InterruptedException {
        var deadline = System.currentTimeMillis() + TIMEOUT_MILLIS;
        while (System.currentTimeMillis() < deadline && !proxy.sawAuthenticatedConnect(target)) {
            Thread.sleep(100);
        }
        assertTrue(proxy.sawAuthenticatedConnect(target), "no authenticated CONNECT " + target + " in " + proxy.attempts());
    }

    @FunctionalInterface
    interface TaskFactory {
        RunnableTask<?> create(Property<String> serviceAccount, ProxyConfiguration proxy);
    }

    private static Arguments scenario(String name, String target, TaskFactory factory) {
        return Arguments.of(name, target, factory);
    }

    static Stream<Arguments> clients() {
        return Stream.of(
            scenario(
                "gcs (REST)",
                "storage.googleapis.com:443",
                (sa, proxy) -> io.kestra.plugin.gcp.gcs.Delete.builder()
                    .id("proxy-" + IdUtils.create()).type(io.kestra.plugin.gcp.gcs.Delete.class.getName())
                    .uri(Property.ofValue("gs://some-bucket/some-blob"))
                    .serviceAccount(sa).proxy(proxy).build()
            ),
            scenario(
                "bigquery (REST)",
                "bigquery.googleapis.com:443",
                (sa, proxy) -> Query.builder()
                    .id("proxy-" + IdUtils.create()).type(Query.class.getName())
                    .sql(Property.ofValue("SELECT 1"))
                    .serviceAccount(sa).proxy(proxy).build()
            ),
            scenario(
                "compute (HttpJson)",
                "compute.googleapis.com:443",
                (sa, proxy) -> Stop.builder()
                    .id("proxy-" + IdUtils.create()).type(Stop.class.getName())
                    .projectId(Property.ofValue("my-project"))
                    .zone(Property.ofValue("europe-west1-b"))
                    .instanceName(Property.ofValue("vm"))
                    .serviceAccount(sa).proxy(proxy).build()
            ),
            scenario(
                "dataflow (google-api-client)",
                "dataflow.googleapis.com:443",
                (sa, proxy) -> GetJob.builder()
                    .id("proxy-" + IdUtils.create()).type(GetJob.class.getName())
                    .projectId(Property.ofValue("my-project"))
                    .location(Property.ofValue("europe-west1"))
                    .jobId(Property.ofValue("job"))
                    .serviceAccount(sa).proxy(proxy).build()
            ),
            scenario(
                "dataproc (gRPC)",
                "europe-west3-dataproc.googleapis.com:443",
                (sa, proxy) -> Delete.builder()
                    .id("proxy-" + IdUtils.create()).type(Delete.class.getName())
                    .projectId(Property.ofValue("my-project"))
                    .region("europe-west3")
                    .clusterName("cluster")
                    .serviceAccount(sa).proxy(proxy).build()
            ),
            scenario(
                "dataproc jobs (gRPC)",
                "europe-west3-dataproc.googleapis.com:443",
                (sa, proxy) -> SparkSubmit.builder()
                    .id("proxy-" + IdUtils.create()).type(SparkSubmit.class.getName())
                    .projectId(Property.ofValue("my-project"))
                    .region(Property.ofValue("europe-west3"))
                    .clusterName(Property.ofValue("cluster"))
                    .mainClass(Property.ofValue("com.example.Main"))
                    .serviceAccount(sa).proxy(proxy).build()
            ),
            scenario(
                "vertexai Embeddings (REST)",
                "europe-west1-aiplatform.googleapis.com:443",
                (sa, proxy) -> Embeddings.builder()
                    .id("proxy-" + IdUtils.create()).type(Embeddings.class.getName())
                    .projectId(Property.ofValue("my-project"))
                    .region(Property.ofValue("europe-west1"))
                    .text(Property.ofValue("hello"))
                    .serviceAccount(sa).proxy(proxy).build()
            ),
            scenario(
                "vertexai TextCompletion (REST)",
                "europe-west1-aiplatform.googleapis.com:443",
                (sa, proxy) -> TextCompletion.builder()
                    .id("proxy-" + IdUtils.create()).type(TextCompletion.class.getName())
                    .projectId(Property.ofValue("my-project"))
                    .region(Property.ofValue("europe-west1"))
                    .prompt(Property.ofValue("hello"))
                    .serviceAccount(sa).proxy(proxy).build()
            )
        );
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("clients")
    void shouldReachTheApiThroughTheAuthenticatedProxy(String name, String target, TaskFactory factory) throws Exception {
        var proxy = startProxy();
        var task = factory.create(serviceAccount(), proxyConfiguration(proxy, PASSWORD, null));
        var runContext = runContext();

        background.submit(() ->
        {
            try {
                task.run(runContext);
            } catch (Exception ignored) {
                // the proxy refuses the tunnel: only the authenticated CONNECT matters
            }
        });

        awaitAuthenticatedConnect(proxy, target);
    }

    @Test
    void shouldGoThroughTheProxyForTheTriggerToo() throws Exception {
        var proxy = startProxy();
        var trigger = Trigger.builder()
            .id("proxy-" + IdUtils.create()).type(Trigger.class.getName())
            .from(Property.ofValue("gs://some-bucket/dir/"))
            .serviceAccount(serviceAccount())
            .proxy(proxyConfiguration(proxy, PASSWORD, null))
            .build();
        var context = TestsUtils.mockTrigger(runContextFactory, trigger);

        background.submit(() ->
        {
            try {
                trigger.evaluate(context.getKey(), context.getValue());
            } catch (Exception ignored) {
                // see above
            }
        });

        awaitAuthenticatedConnect(proxy, "storage.googleapis.com:443");
    }

    @Test
    void shouldFailWithTheProxyRejectionAndNeverLogThePassword() throws Exception {
        var proxy = startProxy();
        var task = gcsTask(serviceAccount(), proxyConfiguration(proxy, "wrong-" + PASSWORD, null));
        var runContext = runContext();

        var thrown = assertThrows(Exception.class, () -> task.run(runContext));

        var messages = new ArrayList<String>();
        for (Throwable t = thrown; t != null; t = t.getCause()) {
            messages.add(String.valueOf(t.getMessage()));
        }
        assertThat(String.join(" | ", messages), containsString("407"));
        assertThat(proxy.attempts().getFirst().status(), is(407));

        Thread.sleep(500);
        assertThat(logs.stream().anyMatch(log -> log.getLevel() == Level.WARN && log.getMessage().contains("proxy")), is(true));
        logs.forEach(log -> assertThat(log.getMessage(), not(containsString("wrong-" + PASSWORD))));
        messages.forEach(message -> assertThat(message, not(containsString("wrong-" + PASSWORD))));
    }

    @Test
    void shouldCloseTheTransportFactoryWithTheScope() throws Exception {
        var proxy = startProxy();
        var task = io.kestra.plugin.gcp.gcs.Delete.builder()
            .id("proxy-" + IdUtils.create()).type(io.kestra.plugin.gcp.gcs.Delete.class.getName())
            .uri(Property.ofValue("gs://some-bucket/some-blob"))
            .serviceAccount(serviceAccount())
            .proxy(proxyConfiguration(proxy, PASSWORD, null))
            .build();
        var conn = task.gcpConnection(runContext());
        var request = conn.transportFactory().create().createRequestFactory().buildGetRequest(new GenericUrl("http://oauth2.invalid/ping"));

        GcpClientProxy.scope(conn).close();

        assertThrows(IllegalStateException.class, request::execute);
    }

    @Test
    void shouldRejectSocksForGrpcBeforeAnyConnection() throws Exception {
        var proxy = startProxy();
        var task = Delete.builder()
            .id("proxy-" + IdUtils.create()).type(Delete.class.getName())
            .projectId(Property.ofValue("my-project"))
            .region("europe-west3")
            .clusterName("cluster")
            .serviceAccount(serviceAccount())
            .proxy(
                ProxyConfiguration.builder()
                    .type(Property.ofValue(Proxy.Type.SOCKS))
                    .address(Property.ofValue(proxy.host()))
                    .port(Property.ofValue(proxy.port()))
                    .build()
            )
            .build();

        var thrown = assertThrows(IllegalArgumentException.class, () -> task.run(runContext()));

        assertThat(thrown.getMessage(), containsString("proxy.type HTTP"));
        assertThat(proxy.connections(), is(0));
        assertThat(proxy.attempts(), is(empty()));
    }

    private static io.kestra.plugin.gcp.gcs.Delete gcsTask(Property<String> serviceAccount, ProxyConfiguration proxy) {
        return io.kestra.plugin.gcp.gcs.Delete.builder()
            .id("proxy-" + IdUtils.create()).type(io.kestra.plugin.gcp.gcs.Delete.class.getName())
            .uri(Property.ofValue("gs://some-bucket/some-blob"))
            .serviceAccount(serviceAccount).proxy(proxy).build();
    }
}
