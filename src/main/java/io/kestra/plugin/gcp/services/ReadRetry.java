package io.kestra.plugin.gcp.services;

import java.io.IOException;

import com.google.api.client.http.HttpBackOffIOExceptionHandler;
import com.google.api.client.http.HttpBackOffUnsuccessfulResponseHandler;
import com.google.api.client.http.HttpIOExceptionHandler;
import com.google.api.client.http.HttpMethods;
import com.google.api.client.http.HttpRequest;
import com.google.api.client.http.HttpResponse;
import com.google.api.client.http.HttpUnsuccessfulResponseHandler;
import com.google.api.client.util.ExponentialBackOff;

// Retries GET on 5xx, IO errors and read timeouts; other methods are never replayed.
public final class ReadRetry {
    private static final int MAX_RETRIES = 5;
    // Only a safety net: a read timeout alone can take minutes, so the retry count is the real bound.
    private static final int MAX_ELAPSED_MILLIS = 3_600_000;

    private ReadRetry() {
    }

    public static void apply(HttpRequest request) {
        apply(request, MAX_ELAPSED_MILLIS);
    }

    // maxElapsedMillis also counts the time spent in failed attempts, so a slow call cannot be replayed past it.
    public static void apply(HttpRequest request, long maxElapsedMillis) {
        var handler = new Handler(
            request.getUnsuccessfulResponseHandler(),
            request.getIOExceptionHandler(),
            new HttpBackOffUnsuccessfulResponseHandler(backOff(maxElapsedMillis))
                .setBackOffRequired(HttpBackOffUnsuccessfulResponseHandler.BackOffRequired.ON_SERVER_ERROR),
            new HttpBackOffIOExceptionHandler(backOff(maxElapsedMillis))
        );

        request.setNumberOfRetries(MAX_RETRIES);
        handler.install(request);
    }

    private static ExponentialBackOff backOff(long maxElapsedMillis) {
        return new ExponentialBackOff.Builder().setInitialIntervalMillis(200).setMaxElapsedTimeMillis((int) Math.max(1, Math.min(maxElapsedMillis, MAX_ELAPSED_MILLIS))).build();
    }

    // Earlier handlers (token refresh) run first; the adapter re-installs itself on refresh, so we put this back.
    private static final class Handler implements HttpUnsuccessfulResponseHandler, HttpIOExceptionHandler {
        private final HttpUnsuccessfulResponseHandler existingResponse;
        private final HttpIOExceptionHandler existingIo;
        private final HttpBackOffUnsuccessfulResponseHandler retryResponse;
        private final HttpBackOffIOExceptionHandler retryIo;

        private Handler(
            HttpUnsuccessfulResponseHandler existingResponse,
            HttpIOExceptionHandler existingIo,
            HttpBackOffUnsuccessfulResponseHandler retryResponse,
            HttpBackOffIOExceptionHandler retryIo
        ) {
            this.existingResponse = existingResponse;
            this.existingIo = existingIo;
            this.retryResponse = retryResponse;
            this.retryIo = retryIo;
        }

        private void install(HttpRequest request) {
            request.setUnsuccessfulResponseHandler(this);
            request.setIOExceptionHandler(this);
        }

        @Override
        public boolean handleResponse(HttpRequest request, HttpResponse response, boolean supportsRetry) throws IOException {
            if (existingResponse != null && existingResponse.handleResponse(request, response, supportsRetry)) {
                install(request);
                return true;
            }
            return isRead(request) && retryResponse.handleResponse(request, response, supportsRetry);
        }

        @Override
        public boolean handleIOException(HttpRequest request, boolean supportsRetry) throws IOException {
            if (existingIo != null && existingIo.handleIOException(request, supportsRetry)) {
                install(request);
                return true;
            }
            return isRead(request) && retryIo.handleIOException(request, supportsRetry);
        }

        private static boolean isRead(HttpRequest request) {
            return HttpMethods.GET.equals(request.getRequestMethod());
        }
    }
}
