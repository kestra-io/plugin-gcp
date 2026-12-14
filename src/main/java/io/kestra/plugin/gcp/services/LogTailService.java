package io.kestra.plugin.gcp.services;

import java.io.IOException;
import java.util.concurrent.atomic.AtomicBoolean;

import org.slf4j.Logger;

import com.google.cloud.logging.LogEntry;
import com.google.cloud.logging.LogEntryServerStream;
import com.google.cloud.logging.Logging;
import com.google.cloud.logging.LoggingOptions;
import com.google.cloud.logging.v2.LoggingClient;
import com.google.cloud.logging.v2.LoggingSettings;
import com.google.logging.v2.TailLogEntriesRequest;

import io.kestra.plugin.gcp.GcpClientProxy;
import io.kestra.plugin.gcp.shared.CredentialService.GcpConnection;

import static io.kestra.core.utils.Rethrow.throwRunnable;

public class LogTailService {
    public static Thread tail(Logger logger, String projectId, GcpConnection conn, String filter, AtomicBoolean stopSignal) throws Exception {
        // LoggingOptions has no channel hook, so a proxied tail goes through the GAPIC client instead.
        var proxied = GcpClientProxy.hasProxy(conn);
        LoggingOptions options = LoggingOptions.newBuilder()
            .setCredentials(conn.credentials())
            .setProjectId(projectId)
            .build();

        Thread thread = Thread.ofVirtual().name("gcp-log-tail").start(
            throwRunnable(() ->
            {
                if (proxied) {
                    tailProxied(logger, projectId, conn, filter, stopSignal);
                    return;
                }

                try (Logging logging = options.getService()) {
                    LogEntryServerStream stream = logging.tailLogEntries(
                        Logging.TailOption.project(projectId),
                        Logging.TailOption.filter(filter)
                    );

                    for (LogEntry logEntry : stream) {
                        LogTailService.log(logger, logEntry);

                        if (stopSignal.get()) {
                            if (stream.isReceiveReady()) {
                                stream.iterator().forEachRemaining(l -> LogTailService.log(logger, l));
                            }

                            stream.cancel();
                        }
                    }
                }
            })
        );

        thread.setUncaughtExceptionHandler((t, e) ->
        {
            if (!(e.getCause() instanceof InterruptedException)) {
                logger.error("Failed to capture log", e);
            }
        });

        return thread;
    }

    private static void tailProxied(Logger logger, String projectId, GcpConnection conn, String filter, AtomicBoolean stopSignal) throws IOException {
        var settings = GcpClientProxy.applyGrpc(LoggingSettings.newBuilder(), conn)
            .setCredentialsProvider(GcpClientProxy.credentials(conn))
            .build();

        try (var client = LoggingClient.create(settings)) {
            var stream = client.tailLogEntriesCallable().call();
            stream.send(
                TailLogEntriesRequest.newBuilder()
                    .addResourceNames("projects/" + projectId)
                    .setFilter(filter)
                    .build()
            );

            var responses = stream.iterator();
            while (responses.hasNext()) {
                responses.next().getEntriesList().forEach(entry -> log(logger, LogEntry.fromPb(entry)));

                if (stopSignal.get()) {
                    if (stream.isReceiveReady()) {
                        responses.forEachRemaining(response -> response.getEntriesList().forEach(entry -> log(logger, LogEntry.fromPb(entry))));
                    }

                    stream.cancel();
                }
            }
        }
    }

    private static void log(Logger logger, LogEntry logEntry) {
        switch (logEntry.getSeverity()) {
            case DEBUG:
                logger.debug("{}", logEntry.toStructuredJsonString());
                break;
            case WARNING:
                logger.warn("{}", logEntry.toStructuredJsonString());
                break;
            case ERROR:
            case CRITICAL:
            case ALERT:
            case EMERGENCY:
                logger.error("{}", logEntry.toStructuredJsonString());
                break;
            default:
                logger.info("{}", logEntry.toStructuredJsonString());
        }
    }
}
