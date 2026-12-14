/*-
 * Copyright (c) 2011, 2026 Oracle and/or its affiliates. All rights reserved.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl/
 */
package oracle.nosql.driver.http;

import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import com.sun.net.httpserver.HttpServer;
import oracle.nosql.driver.AuthorizationProvider;
import oracle.nosql.driver.NoSQLHandleConfig;
import oracle.nosql.driver.NoSQLHandleFactory;
import oracle.nosql.driver.Nson;
import oracle.nosql.driver.ops.GetRequest;
import oracle.nosql.driver.ops.Request;
import oracle.nosql.driver.util.ArrayByteOutputStream;
import oracle.nosql.driver.util.HttpConstants;
import oracle.nosql.driver.values.MapValue;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

public class VirtualThreadTransportTest {
    @Test
    public void concurrentGetsShareHandle() throws Exception {
        var server = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
        var output = new ArrayByteOutputStream();
        Nson.writeFieldValue(output, new MapValue());
        byte[] reply = output.toByteArray();
        Set<String> ids = ConcurrentHashMap.newKeySet();
        server.createContext("/" + HttpConstants.NOSQL_DATA_PATH, exchange -> {
            try (exchange) {
                String id = exchange.getRequestHeaders().getFirst(HttpConstants.REQUEST_ID_HEADER);
                if (!"POST".equals(exchange.getRequestMethod()) ||
                    !"test-token".equals(exchange.getRequestHeaders().getFirst("Authorization")) ||
                    exchange.getRequestBody().readAllBytes().length == 0 ||
                    id == null || !ids.add(id)) {
                    exchange.sendResponseHeaders(400, -1);
                    return;
                }
                exchange.getResponseHeaders().set(HttpConstants.REQUEST_ID_HEADER, id);
                exchange.sendResponseHeaders(200, reply.length);
                exchange.getResponseBody().write(reply);
            }
        });
        var config = new NoSQLHandleConfig("http://localhost:" + server.getAddress().getPort())
            .setAuthorizationProvider(new AuthorizationProvider() {
                public String getAuthorizationString(Request request) {
                    assertTrue(Thread.currentThread().isVirtual());
                    return "test-token";
                }
                public void close() {}
            });
        server.start();
        try (var handle = NoSQLHandleFactory.createNoSQLHandle(config);
             var threads = Executors.newVirtualThreadPerTaskExecutor()) {
            var reads = new ArrayList<Future<?>>();
            for (int i = 0; i < 32; i++) {
                var request = new GetRequest().setTableName("test")
                    .setKey(new MapValue().put("id", i));
                reads.add(threads.submit(() -> handle.get(request)));
            }
            for (var read : reads) {
                assertNotNull(read.get(10, TimeUnit.SECONDS));
            }
            assertEquals(reads.size(), ids.size());
        } finally {
            server.stop(0);
        }
    }

    @Test
    public void interruptDuringResponseBodyCancelsExchange() throws Exception {
        var receiving = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var server = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
        server.createContext("/", exchange -> {
            try (exchange) {
                exchange.sendResponseHeaders(200, 2);
                exchange.getResponseBody().write(1);
                exchange.getResponseBody().flush();
                receiving.countDown();
                release.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        var client = new oracle.nosql.driver.httpclient.HttpClient(null, null, 0);
        String uri = "http://localhost:" + server.getAddress().getPort();
        var failure = new AtomicReference<Throwable>();
        server.start();
        Thread caller = Thread.startVirtualThread(() -> {
            try {
                client.send("GET", uri, new oracle.nosql.driver.HttpHeaders(), null, 10_000);
            } catch (Throwable e) {
                failure.set(e);
            }
        });
        try {
            assertTrue(receiving.await(5, TimeUnit.SECONDS));
            caller.interrupt();
            assertTrue(caller.join(java.time.Duration.ofSeconds(5)));
            assertTrue(failure.get() instanceof InterruptedException);
        } finally {
            release.countDown();
            client.shutdown();
            server.stop(0);
        }
    }
}
