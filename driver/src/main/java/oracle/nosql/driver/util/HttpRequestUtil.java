/*-
 * Copyright (c) 2011, 2026 Oracle and/or its affiliates. All rights reserved.
 *
 * Licensed under the Universal Permissive License v 1.0 as shown at
 *  https://oss.oracle.com/licenses/upl/
 */

package oracle.nosql.driver.util;

import static oracle.nosql.driver.util.LogUtil.formatHeadersForLog;
import static oracle.nosql.driver.util.LogUtil.logHeaders;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import java.util.logging.Logger;

import oracle.nosql.driver.HttpHeaders;
import oracle.nosql.driver.NoSQLException;
import oracle.nosql.driver.RequestTimeoutException;
import oracle.nosql.driver.httpclient.HttpClient;

/**
 * Utility to issue HTTP request using {@link HttpClient}.
 */
public class HttpRequestUtil {
    private static final int DEFAULT_DELAY_MS = 200;
    private static final int RETRY_UNTIL_TIMEOUT = -1;

    /**
     * Issue HTTP GET request using given HTTP client with retries and general
     * error handling. This method is re-entrant.
     *
     * It retries upon seeing following exceptions and response codes:
     * <ul>
     * <li>IOException</li>
     * <li>HTTP response with status code of 500 or greater</li>
     * </ul>
     *
     * The transport supplies the Host and User-Agent headers.
     *
     * @param httpClient a HTTP client
     *
     * @param uri the request URI
     *
     * @param headers HTTP headers of this request
     *
     * @param timeoutMs request timeout in milliseconds
     *
     * @param logger logger
     *
     * @return HTTP response, a object encapsulate status code and response
     */
    public static HttpResponse doGetRequest(HttpClient httpClient,
                                            String uri,
                                            HttpHeaders headers,
                                            int timeoutMs,
                                            Logger logger) {

        return doRequest(httpClient, uri, headers, "GET",
                         null /* no payload */, timeoutMs, logger,
                         RETRY_UNTIL_TIMEOUT);
    }

    /**
     * Issues one HTTP GET request without retrying transport failures or
     * server-error responses.
     *
     * @hidden
     *
     * @param httpClient a HTTP client
     * @param uri the request URI
     * @param headers HTTP headers of this request
     * @param timeoutMs request timeout in milliseconds
     * @param logger logger
     * @return HTTP response
     */
    public static HttpResponse doGetRequestOnce(HttpClient httpClient,
                                                String uri,
                                                HttpHeaders headers,
                                                int timeoutMs,
                                                Logger logger) {

        return doRequest(httpClient, uri, headers, "GET",
                         null /* no payload */, timeoutMs, logger,
                         0 /* no retries */);
    }

    /**
     * Issue HTTP POST request using given HTTP client with retries and general
     * error handling. This method is re-entrant.
     *
     * It retries upon seeing following exceptions and response codes:
     * <ul>
     * <li>IOException</li>
     * <li>HTTP response with status code of 500 or greater</li>
     * </ul>
     *
     * The transport supplies the Host and User-Agent headers.
     *
     * @param httpClient a HTTP client
     *
     * @param uri the request URI
     *
     * @param headers HTTP headers of this request
     *
     * @param payload payload in byte array
     *
     * @param timeoutMs request timeout in milliseconds
     *
     * @param logger logger
     *
     * @return HTTP response, a object encapsulate status code and response
     */
    public static HttpResponse doPostRequest(HttpClient httpClient,
                                             String uri,
                                             HttpHeaders headers,
                                             byte[] payload,
                                             int timeoutMs,
                                             Logger logger) {

        return doRequest(httpClient, uri, headers, "POST",
                         payload, timeoutMs, logger, RETRY_UNTIL_TIMEOUT);
    }

    /**
     * Issue HTTP PUT request using given HTTP client with retries and general
     * error handling. This method is re-entrant.
     *
     * It retries upon seeing following exceptions and response codes:
     * <ul>
     * <li>IOException</li>
     * <li>HTTP response with status code of 500 or greater</li>
     * </ul>
     *
     * The transport supplies the Host and User-Agent headers.
     *
     * @param httpClient a HTTP client
     *
     * @param uri the request URI
     *
     * @param headers HTTP headers of this request
     *
     * @param payload payload in byte array
     *
     * @param timeoutMs request timeout in milliseconds
     *
     * @param logger logger
     *
     * @return HTTP response, a object encapsulate status code and response
     */
    public static HttpResponse doPutRequest(HttpClient httpClient,
                                            String uri,
                                            HttpHeaders headers,
                                            byte[] payload,
                                            int timeoutMs,
                                            Logger logger) {

        return doRequest(httpClient, uri, headers, "PUT",
                         payload, timeoutMs, logger, RETRY_UNTIL_TIMEOUT);
    }

    /**
     * Issue HTTP DELETE request using given HTTP client with retries and
     * general error handling. This method is re-entrant.
     *
     * It retries upon seeing following exceptions and response codes:
     * <ul>
     * <li>IOException</li>
     * <li>HTTP response with status code of 500 or greater</li>
     * </ul>
     *
     * The transport supplies the Host and User-Agent headers.
     *
     * @param httpClient a HTTP client
     *
     * @param uri the request URI
     *
     * @param headers HTTP headers of this request
     *
     * @param timeoutMs request timeout in milliseconds
     *
     * @param logger logger
     *
     * @return HTTP response, a object encapsulate status code and response
     */
    public static HttpResponse doDeleteRequest(HttpClient httpClient,
                                               String uri,
                                               HttpHeaders headers,
                                               int timeoutMs,
                                               Logger logger) {

        return doRequest(httpClient, uri, headers, "DELETE", null,
                         timeoutMs, logger, RETRY_UNTIL_TIMEOUT);
    }

    private static HttpResponse doRequest(HttpClient httpClient,
                                          String uri,
                                          HttpHeaders headers,
                                          String method,
                                          byte[] payload,
                                          int timeoutMs,
                                          Logger logger,
                                          int maxRetries) {

        long deadline = System.nanoTime() +
            TimeUnit.MILLISECONDS.toNanos(timeoutMs);
        int retries = 0;
        Throwable failure = null;
        int remaining = timeoutMs;
        while (remaining > 0) {
            try {
                logHeaders(logger, "Request headers", headers);
                var response = httpClient.send(method, uri, headers, payload, remaining);
                var result = new HttpResponse(response.statusCode(),
                    new String(response.body(), StandardCharsets.UTF_8), HttpHeaders.from(response.headers()));
                if (result.getStatusCode() < 500 || !canRetry(retries, maxRetries)) {
                    return result;
                }
            } catch (IOException e) {
                if (!canRetry(retries, maxRetries)) {
                    throw requestFailed(e);
                }
                failure = e;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw requestFailed(e);
            }
            ++retries;
            try {
                long nanos = deadline - System.nanoTime();
                if (nanos > 0) {
                    Thread.sleep(Duration.ofNanos(Math.min(nanos,
                        TimeUnit.MILLISECONDS.toNanos(DEFAULT_DELAY_MS))));
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw requestFailed(e);
            }
            remaining = (int) TimeUnit.NANOSECONDS.toMillis(
                deadline - System.nanoTime());
        }
        throw new RequestTimeoutException(timeoutMs, "HTTP request timed out", failure);
    }

    private static boolean canRetry(int numRetries, int maxRetries) {
        return maxRetries == RETRY_UNTIL_TIMEOUT || numRetries < maxRetries;
    }

    private static NoSQLException requestFailed(Throwable cause) {
        return new NoSQLException("Unable to execute HTTP request", cause);
    }

    /**
     * Class to package HTTP response output and status code.
     */
    public static class HttpResponse {
        private final int statusCode;
        private final String output;
        private final HttpHeaders headers;

        public HttpResponse(int statusCode, String output, HttpHeaders headers) {
            this.statusCode = statusCode;
            this.output = output;
            this.headers = headers;
        }

        public int getStatusCode() {
            return statusCode;
        }

        public String getOutput() {
            return output;
        }

        public HttpHeaders getHeaders() {
            return headers;
        }

        @Override
        public String toString() {
            return "HttpResponse [statusCode=" + statusCode + "," +
                   "output=" + output + "," + "headers=" +
                    formatHeadersForLog(headers) +  "]";
        }
    }
}
