package io.kestra.plugin.gcp.services;

import com.google.api.client.http.HttpBackOffIOExceptionHandler;
import com.google.api.client.http.HttpBackOffUnsuccessfulResponseHandler;
import com.google.api.client.http.HttpMethods;
import com.google.api.client.http.HttpRequest;
import com.google.api.client.util.ExponentialBackOff;

// Retries 5xx and IO errors with a bounded backoff on GET only: create, start and stop calls must never be replayed blindly.
public final class ReadRetry {
    private static final int MAX_RETRIES = 5;
    private static final int MAX_ELAPSED_MILLIS = 30_000;

    private ReadRetry() {
    }

    // The request method is only set after the initializer runs, so it is checked when a failure is handled.
    public static void apply(HttpRequest request) {
        var responseHandler = new HttpBackOffUnsuccessfulResponseHandler(backOff())
            .setBackOffRequired(HttpBackOffUnsuccessfulResponseHandler.BackOffRequired.ON_SERVER_ERROR);
        var ioHandler = new HttpBackOffIOExceptionHandler(backOff());

        request.setNumberOfRetries(MAX_RETRIES);
        request.setUnsuccessfulResponseHandler(
            (failed, response, supportsRetry) -> isRead(failed) && responseHandler.handleResponse(failed, response, supportsRetry)
        );
        request.setIOExceptionHandler((failed, supportsRetry) -> isRead(failed) && ioHandler.handleIOException(failed, supportsRetry));
    }

    private static boolean isRead(HttpRequest request) {
        return HttpMethods.GET.equals(request.getRequestMethod());
    }

    private static ExponentialBackOff backOff() {
        return new ExponentialBackOff.Builder().setInitialIntervalMillis(200).setMaxElapsedTimeMillis(MAX_ELAPSED_MILLIS).build();
    }
}
