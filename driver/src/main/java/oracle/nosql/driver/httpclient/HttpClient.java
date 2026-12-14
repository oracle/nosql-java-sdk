/*-
 * Copyright (c) 2011, 2026 Oracle and/or its affiliates. All rights reserved.
 *
 * Licensed under the Universal Permissive License v 1.0 as shown at
 *  https://oss.oracle.com/licenses/upl/
 */

package oracle.nosql.driver.httpclient;

import java.io.IOException;
import java.net.Authenticator;
import java.net.InetSocketAddress;
import java.net.PasswordAuthentication;
import java.net.ProxySelector;
import java.net.URI;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLParameters;

import oracle.nosql.driver.HttpHeaders;
import oracle.nosql.driver.NoSQLHandleConfig;
import oracle.nosql.driver.util.HttpConstants;

/** Shared HTTP/1.1 transport. The JDK owns connection pooling. */
public class HttpClient {
    private final java.net.http.HttpClient client;
    private final int maxContentLength;

    public HttpClient(NoSQLHandleConfig config, SSLContext context, int timeoutMs) {
        var builder = java.net.http.HttpClient.newBuilder()
            .version(java.net.http.HttpClient.Version.HTTP_1_1)
            .proxy(java.net.http.HttpClient.Builder.NO_PROXY)
            .connectTimeout(Duration.ofMillis(timeoutMs > 0 ? timeoutMs : 3000));
        if (context != null) {
            builder.sslContext(context);
            if (config != null) {
                SSLParameters params = context.getDefaultSSLParameters();
                if (config.getSSLCipherSuites() != null) {
                    params.setCipherSuites(config.getSSLCipherSuites().toArray(String[]::new));
                }
                if (config.getSSLProtocols() != null) {
                    params.setProtocols(config.getSSLProtocols());
                }
                if (config.getSSLGroups() != null) {
                    params.setNamedGroups(config.getSSLGroups());
                }
                builder.sslParameters(params);
            }
        }
        if (config != null && config.getProxyHost() != null) {
            var address = InetSocketAddress.createUnresolved(
                config.getProxyHost(), config.getProxyPort());
            if (address.getPort() == 0) {
                throw new IllegalArgumentException("Proxy port is required");
            }
            builder.proxy(ProxySelector.of(address));
            String user = config.getProxyUsername();
            String password = config.getProxyPassword();
            if ((user == null) != (password == null)) {
                throw new IllegalArgumentException("Proxy username and password must be supplied together");
            }
            if (user != null) {
                builder.authenticator(new Authenticator() {
                    @Override
                    protected PasswordAuthentication getPasswordAuthentication() {
                        if (getRequestorType() == RequestorType.PROXY &&
                            getRequestingPort() == address.getPort() &&
                            address.getHostString().equalsIgnoreCase(getRequestingHost())) {
                            return new PasswordAuthentication(user, password.toCharArray());
                        }
                        return null;
                    }
                });
            }
        }
        maxContentLength = config != null && config.getMaxContentLength() > 0 ?
            config.getMaxContentLength() : 32 * 1024 * 1024;
        client = builder.build();
    }

    public int getMaxContentLength() { return maxContentLength; }

    public HttpResponse<byte[]> send(String method, String uri,
            HttpHeaders headers, byte[] body, int timeoutMs)
        throws IOException, InterruptedException {

        var builder = HttpRequest.newBuilder(URI.create(uri))
            .timeout(Duration.ofMillis(timeoutMs));
        if (headers.get(HttpConstants.USER_AGENT) == null) {
            builder.header(HttpConstants.USER_AGENT, HttpConstants.userAgent);
        }
        for (var header : headers) {
            String name = header.getKey();
            // The JDK derives these fields from the URI and body publisher.
            if (!name.equalsIgnoreCase("Host") &&
                !name.equalsIgnoreCase("Content-Length")) {
                builder.header(name, header.getValue());
            }
        }
        var request = builder.method(method, body == null ?
            HttpRequest.BodyPublishers.noBody() :
            HttpRequest.BodyPublishers.ofByteArray(body)).build();
        return client.send(request, HttpResponse.BodyHandlers.limiting(
            HttpResponse.BodyHandlers.ofByteArray(), maxContentLength));
    }

    public void shutdown() { client.shutdownNow(); }
}
