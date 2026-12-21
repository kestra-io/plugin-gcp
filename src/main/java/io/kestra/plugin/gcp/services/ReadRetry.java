package io.kestra.plugin.gcp.services;

import com.google.api.client.http.HttpBackOffIOExceptionHandler;
import com.google.api.client.http.HttpBackOffUnsuccessfulResponseHandler;
import com.google.api.client.http.HttpMethods;
import com.google.api.client.http.HttpRequest;
import com.google.api.client.util.ExponentialBackOff;

// Retries 5xx and IO errors with a bounded backoff on GET only (non-GET failures still reach the handlers installed before, such as the token refresh): create, start and stop calls must never be replayed blindly.
public final class ReadRetry {
    private static final int MAX_RETRIES = 5;
    // Only a safety net: a read timeout alone can take minutes, so the retry count is the real bound.
    private static final int MAX_ELAPSED_MILLIS = 3_600_000;

    private ReadRetry() {
    }

    // The request method is only set after the initializer runs, so it is checked when a failure is handled.
    public static void apply(HttpRequest request) {
        var responseHandler = new HttpBackOffUnsuccessfulResponseHandler(backOff())
            .setBackOffRequired(HttpBackOffUnsuccessfulResponseHandler.BackOffRequired.ON_SERVER_ERROR);
        var ioHandler = new HttpBackOffIOExceptionHandler(backOff());

        // HttpCredentialsAdapter installs its own handlers to refresh the token on a 401, they must run first.
        var existingResponseHandler = request.getUnsuccessfulResponseHandler();
        var existingIoHandler = request.getIOExceptionHandler();

        request.setNumberOfRetries(MAX_RETRIES);
        request.setUnsuccessfulResponseHandler(
            (failed, response, supportsRetry) -> (existingResponseHandler != null && existingResponseHandler.handleResponse(failed, response, supportsRetry))
                || (isRead(failed) && responseHandler.handleResponse(failed, response, supportsRetry))
        );
        request.setIOExceptionHandler(
            (failed, supportsRetry) -> (existingIoHandler != null && existingIoHandler.handleIOException(failed, supportsRetry))
                || (isRead(failed) && ioHandler.handleIOException(failed, supportsRetry))
        );
    }

    private static boolean isRead(HttpRequest request) {
        return HttpMethods.GET.equals(request.getRequestMethod());
    }

    private static ExponentialBackOff backOff() {
        return new ExponentialBackOff.Builder().setInitialIntervalMillis(200).setMaxElapsedTimeMillis(MAX_ELAPSED_MILLIS).build();
    }
}
