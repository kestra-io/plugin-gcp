package io.kestra.plugin.gcp;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * In-process HTTP proxy that answers 407 until it receives the expected {@code Proxy-Authorization}.
 * Once authenticated, absolute-form requests get a canned OAuth2 token (so a service account can
 * refresh through it) and every {@code CONNECT} tunnel is refused with 403: the request is never
 * forwarded, so no test reaches the real network. The proxy itself listens on loopback, which is fine:
 * only the targets are ever bypassed by the plugin.
 */
public final class TestProxy implements AutoCloseable {
    public record Attempt(String request, String authorization, int status) {
    }

    private final ServerSocket serverSocket;
    private final ExecutorService executor = Executors.newCachedThreadPool(runnable ->
    {
        var thread = new Thread(runnable, "test-proxy");
        thread.setDaemon(true);
        return thread;
    });
    private final List<Attempt> attempts = new CopyOnWriteArrayList<>();
    private final AtomicInteger connections = new AtomicInteger();
    private final String expectedAuthorization;

    public TestProxy(String username, String password) throws IOException {
        this.expectedAuthorization = basic(username, password);
        this.serverSocket = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
        executor.submit(this::acceptLoop);
    }

    public static String basic(String username, String password) {
        return "Basic " + Base64.getEncoder().encodeToString((username + ":" + password).getBytes(StandardCharsets.UTF_8));
    }

    public String host() {
        return serverSocket.getInetAddress().getHostAddress();
    }

    public int port() {
        return serverSocket.getLocalPort();
    }

    public List<Attempt> attempts() {
        return attempts;
    }

    public int connections() {
        return connections.get();
    }

    public boolean sawAuthenticatedConnect(String target) {
        return attempts.stream().anyMatch(
            attempt -> attempt.request().startsWith("CONNECT " + target + " ")
                && expectedAuthorization.equals(attempt.authorization())
        );
    }

    @Override
    public void close() throws IOException {
        serverSocket.close();
        executor.shutdownNow();
    }

    private void acceptLoop() {
        while (!serverSocket.isClosed()) {
            try {
                var socket = serverSocket.accept();
                connections.incrementAndGet();
                executor.submit(() ->
                {
                    try (socket) {
                        handle(socket);
                    } catch (IOException ignored) {
                        // the client may hang up at any time
                    }
                });
            } catch (IOException e) {
                return;
            }
        }
    }

    private void handle(Socket socket) throws IOException {
        var in = socket.getInputStream();
        var requestLine = readLine(in);
        if (requestLine == null || requestLine.isEmpty()) {
            return;
        }
        String authorization = null;
        var contentLength = 0;
        String line;
        while ((line = readLine(in)) != null && !line.isEmpty()) {
            var lower = line.toLowerCase();
            if (lower.startsWith("proxy-authorization:")) {
                authorization = line.substring(line.indexOf(':') + 1).strip();
            } else if (lower.startsWith("content-length:")) {
                contentLength = Integer.parseInt(line.substring(line.indexOf(':') + 1).strip());
            }
        }
        in.readNBytes(contentLength);

        String response;
        int status;
        if (!expectedAuthorization.equals(authorization)) {
            status = 407;
            response = "HTTP/1.1 407 Proxy Authentication Required\r\nProxy-Authenticate: Basic realm=\"test\"\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
        } else if (requestLine.startsWith("CONNECT ")) {
            status = 403;
            response = "HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
        } else {
            status = 200;
            var body = "{\"access_token\":\"test-token\",\"expires_in\":3600,\"token_type\":\"Bearer\"}";
            response = "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: " + body.length() + "\r\nConnection: close\r\n\r\n" + body;
        }
        attempts.add(new Attempt(requestLine, authorization, status));
        socket.getOutputStream().write(response.getBytes(StandardCharsets.UTF_8));
        socket.getOutputStream().flush();
    }

    private static String readLine(InputStream in) throws IOException {
        var buffer = new ByteArrayOutputStream();
        int read;
        while ((read = in.read()) != -1) {
            if (read == '\n') {
                break;
            }
            if (read != '\r') {
                buffer.write(read);
            }
        }
        return read == -1 && buffer.size() == 0 ? null : buffer.toString(StandardCharsets.UTF_8);
    }
}
