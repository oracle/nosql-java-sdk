/*-
 * Copyright (c) 2011, 2026 Oracle and/or its affiliates. All rights reserved.
 *
 * Licensed under the Universal Permissive License v 1.0 as shown at
 *  https://oss.oracle.com/licenses/upl/
 */

package oracle.nosql.driver;

import static oracle.nosql.driver.ops.serde.nson.NsonProtocol.COMPARTMENT_OCID;
import static oracle.nosql.driver.ops.serde.nson.NsonProtocol.EVENT_BUNDLE;
import static oracle.nosql.driver.ops.serde.nson.NsonProtocol.EVENT_EVENTS;
import static oracle.nosql.driver.ops.serde.nson.NsonProtocol.EVENT_ID;
import static oracle.nosql.driver.ops.serde.nson.NsonProtocol.EVENT_RECORDS;
import static oracle.nosql.driver.ops.serde.nson.NsonProtocol.EVENT_REGION_NAME;
import static oracle.nosql.driver.ops.serde.nson.NsonProtocol.EVENT_TABLE_OCID;
import static oracle.nosql.driver.ops.serde.nson.NsonProtocol.FORCE_RESET;
import static oracle.nosql.driver.ops.serde.nson.NsonProtocol.TABLE_OCID;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.assertThrows;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import com.sun.net.httpserver.HttpServer;

import oracle.nosql.driver.Nson.NsonSerializer;
import oracle.nosql.driver.changestream.Consumer;
import oracle.nosql.driver.changestream.ConsumerBuilder;
import oracle.nosql.driver.changestream.EventBundle;
import oracle.nosql.driver.changestream.Image;
import oracle.nosql.driver.changestream.StartLocation;
import oracle.nosql.driver.ops.Request;
import oracle.nosql.driver.ops.RetryStats;
import oracle.nosql.driver.ops.GetTableRequest;
import oracle.nosql.driver.ops.ListTablesRequest;
import oracle.nosql.driver.ops.ListTablesResult;
import oracle.nosql.driver.ops.serde.BinarySerializerFactory;
import oracle.nosql.driver.ops.serde.nson.NsonSerializerFactory.ListTablesRequestSerializer;
import oracle.nosql.driver.ops.TableRequest;
import oracle.nosql.driver.ops.TableResult;
import oracle.nosql.driver.ops.serde.nson.NsonSerializerFactory.TableRequestSerializer;
import oracle.nosql.driver.util.BinaryProtocol;
import oracle.nosql.driver.util.BinaryProtocol.OpCode;
import oracle.nosql.driver.values.MapValue;
import oracle.nosql.driver.changestream.PollRequest;
import oracle.nosql.driver.changestream.PollResult;
import oracle.nosql.driver.changestream.Record;
import oracle.nosql.driver.ops.serde.nson.NsonSerializerFactory.PollRequestSerializer;
import oracle.nosql.driver.util.NettyByteInputStream;
import oracle.nosql.driver.util.NettyByteOutputStream;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;

import org.junit.Test;

public class ChangeStreamProtocolTest {

    private static final String INTERNAL_PARENT_OCID =
        "ocid1_nosqltable_oc1_us_phoenix_1_parent";
    private static final String EXTERNAL_PARENT_OCID =
        "ocid1.nosqltable.oc1.us-phoenix-1.parent";
    private static final String INTERNAL_CHILD_OCID =
        "ocid1_nosqltable_oc1_us_phoenix_1_child";
    private static final String EXTERNAL_CHILD_OCID =
        "ocid1.nosqltable.oc1.us-phoenix-1.child";
    private static final String EXTERNAL_REGION_NAME = "us-phoenix-1";

    @Test
    public void testListTablesChangeStreamingFilter() throws IOException {
        ListTablesRequest request = new ListTablesRequest().setStartIndex(2)
            .setLimit(1);
        ListTablesRequestSerializer serializer =
            new ListTablesRequestSerializer();
        ByteBuf buffer = Unpooled.buffer();
        try {
            NettyByteOutputStream out = new NettyByteOutputStream(buffer);
            for (Boolean enabled : new Boolean[] {true, false, null}) {
                request.setChangeStreamingFilter(enabled);
                buffer.clear();
                serializer.serialize(request, (short) 4, out);
                MapValue payload = Nson.readNsonMap(
                    new NettyByteInputStream(buffer)).get("p").asMap();
                assertEquals(2, payload.getInt("ls"));
                assertEquals(1, payload.getInt("lx"));
                if (enabled == null) {
                    assertFalse(payload.contains("ce"));
                    continue;
                }
                assertEquals(enabled.booleanValue(), payload.getBoolean("ce"));
                assertThrows(OperationNotSupportedException.class, () ->
                    request.createSerializer(new BinarySerializerFactory())
                        .serialize(request, (short) 3, out));
            }
        } finally {
            buffer.release();
        }
    }

    @Test
    public void testListTablesRequiresAppliedFilter() throws IOException {
        ListTablesRequest request = new ListTablesRequest();
        MapValue response = new MapValue().put("e", 0).put("li", 3);
        assertEquals(3, readListTablesResult(request, response)
                     .getLastReturnedIndex());

        request.setChangeStreamingFilter(false);
        assertThrows(OperationNotSupportedException.class, () ->
            readListTablesResult(request, response));
        response.put("ce", true);
        assertThrows(OperationNotSupportedException.class, () ->
            readListTablesResult(request, response));
        response.put("ce", false);
        assertEquals(3, readListTablesResult(request, response)
                     .getLastReturnedIndex());
    }

    private static ListTablesResult readListTablesResult(
        ListTablesRequest request, MapValue response) throws IOException {

        ByteBuf buffer = Unpooled.buffer();
        try {
            Nson.writeFieldValue(new NettyByteOutputStream(buffer), response);
            return (ListTablesResult) new ListTablesRequestSerializer()
                .deserialize(request, new NettyByteInputStream(buffer), (short) 4);
        } finally {
            buffer.release();
        }
    }

    @Test
    public void testInternalRecordTableOcidIsConvertedToExternalFormat()
        throws IOException {

        /*
         * The proxy embeds record data as binary NSON and uses its internal
         * table OCID format there. The SDK must expose only the public form.
         */
        byte[] response = createPollResponse(
            createEvent("event-1", INTERNAL_CHILD_OCID),
            createEvent("event-2", INTERNAL_PARENT_OCID));
        PollRequest request = new PollRequest(new byte[] {1}, 2);
        PollResult result = (PollResult)new PollRequestSerializer().deserialize(
            request, NettyByteInputStream.createFromBytes(response), (short)4);

        Record childRecord = result.bundle.getEvents().get(0)
            .getRecords().get(0);
        assertEquals(EXTERNAL_CHILD_OCID, childRecord.getTableOcid());
        assertEquals("event-1", childRecord.getEventId());

        Record legacyRecord = result.bundle.getEvents().get(1)
            .getRecords().get(0);
        assertEquals(EXTERNAL_PARENT_OCID, legacyRecord.getTableOcid());
        assertEquals("event-2", legacyRecord.getEventId());
    }

    @Test
    public void testImageConstructorRetainsValueAndMetadata() {
        MapValue value = new MapValue().put("name", "Alice");
        MapValue metadata = new MapValue().put("version", 1);
        Image image = new Image(value, metadata);

        assertSame(value, image.getValue());
        assertSame(metadata, image.getMetadata());
        assertFalse(image.isEmpty());
    }

    @Test
    public void testConsumerRetainsMetadataFromCreate()
        throws Exception {

        try (ConsumerServer server = new ConsumerServer();
             NoSQLHandle handle = server.createHandle()) {
            Consumer consumer = new ConsumerBuilder()
                .handle(handle)
                .groupId("metadata-test")
                .addTable(EXTERNAL_PARENT_OCID, null, StartLocation.earliest())
                .maxPollInterval(Duration.ofHours(1))
                .build();
            try {
                assertEquals(1, consumer.getMetaData().getInt("revision"));
            } finally {
                consumer.close();
            }
            server.assertHealthy();
        }
    }

    @Test
    public void testBundleCommitUsesItsCursorAfterAnotherPoll()
        throws Exception {

        try (ConsumerServer server = new ConsumerServer();
             NoSQLHandle handle = server.createHandle()) {
            Consumer consumer = new ConsumerBuilder()
                .handle(handle)
                .groupId("bundle-test")
                .addTable(EXTERNAL_PARENT_OCID, null, StartLocation.earliest())
                .commitManual()
                .maxPollInterval(Duration.ofHours(1))
                .build();
            try {
                EventBundle first = consumer.poll(2, Duration.ofSeconds(1));
                EventBundle second = consumer.poll(2, Duration.ofSeconds(1));
                assertFalse(Arrays.equals(first.getCursor(), second.getCursor()));

                first.commit(Duration.ofSeconds(1));
                assertArrayEquals(first.getCursor(), server.committedCursor);
                EventBundle third = consumer.poll(2, Duration.ofSeconds(1));
                assertArrayEquals(second.getCursor(), server.lastPollCursor);
                consumer.commit(Duration.ofSeconds(1));
                assertArrayEquals(third.getCursor(), server.committedCursor);
            } finally {
                consumer.close();
            }
            server.assertHealthy();
        }
    }

    @Test
    public void testPollRetryUsesRemainingTimeout() throws Exception {
        try (ConsumerServer server = new ConsumerServer();
             NoSQLHandle handle = server.createHandle()) {
            Consumer consumer = new ConsumerBuilder().handle(handle)
                .addTable(EXTERNAL_PARENT_OCID, null, StartLocation.earliest())
                .maxPollInterval(Duration.ofHours(1)).build();
            try {
                server.emptyFirstPoll = true;
                EventBundle bundle = consumer.poll(2, Duration.ofSeconds(2),
                                                    Duration.ofMillis(300));
                assertFalse(bundle.isEmpty());
                assertEquals(2, bundle.getMetadata().getInt("pollRequests"));
                assertEquals(2, server.pollTimeouts.size());
                assertTrue(server.pollTimeouts.get(0) <= 2000);
                assertTrue(server.pollTimeouts.get(1) <= 1700);
                assertNull(bundle.getRetryStats());
            } finally {
                consumer.close();
            }
            server.assertHealthy();
        }
    }

    @Test
    public void testPollAccumulatesRequestRetryStats() throws Exception {
        try (ConsumerServer server = new ConsumerServer();
             NoSQLHandle handle = server.createHandle()) {
            Consumer consumer = new ConsumerBuilder().handle(handle)
                .addTable(EXTERNAL_PARENT_OCID, null, StartLocation.earliest())
                .maxPollInterval(Duration.ofHours(1)).build();
            try {
                server.emptyFirstPoll = true;
                server.failedPollAttempts = Arrays.asList(1, 3);
                EventBundle bundle = consumer.poll(2, Duration.ofSeconds(5));
                assertFalse(bundle.isEmpty());
                assertEquals(2, bundle.getMetadata().getInt("pollRequests"));
                RetryStats stats = bundle.getRetryStats();
                assertEquals(2, stats.getRetries());
                assertEquals(2, stats.getNumExceptions(SystemException.class));
                assertTrue(stats.getDelayMs() > 0);
                assertNull(consumer.poll(2, Duration.ofSeconds(1))
                           .getRetryStats());
            } finally {
                consumer.close();
            }
            server.assertHealthy();
        }
    }

    @Test
    public void testPollTimesOutWhileCommitHoldsLock() throws Exception {
        try (ConsumerServer server = new ConsumerServer();
             NoSQLHandle handle = server.createHandle()) {
            Consumer consumer = new ConsumerBuilder().handle(handle)
                .addTable(EXTERNAL_PARENT_OCID, null, StartLocation.earliest())
                .commitManual().maxPollInterval(Duration.ofHours(1)).build();
            server.releaseCommit = new CountDownLatch(1);
            FutureTask<Void> commit = new FutureTask<>(() -> {
                consumer.commit(null);
                return null;
            });
            new Thread(commit).start();
            try {
                assertTrue(server.commitStarted.await(2, TimeUnit.SECONDS));
                assertThrows(RequestTimeoutException.class,
                             () -> consumer.poll(1, Duration.ofMillis(50)));
                assertTrue(server.pollTimeouts.isEmpty());
            } finally {
                server.releaseCommit.countDown();
                try {
                    commit.get(5, TimeUnit.SECONDS);
                } finally {
                    consumer.close();
                }
            }
            server.assertHealthy();
        }
    }

    @Test
    public void testConsumerCreateCommitMode() throws Exception {
        for (boolean manual : new boolean[] {true, false}) {
            try (ConsumerServer server = new ConsumerServer();
                 NoSQLHandle handle = server.createHandle()) {
                ConsumerBuilder builder = new ConsumerBuilder().handle(handle)
                    .addTable(EXTERNAL_PARENT_OCID, null, StartLocation.earliest())
                    .maxPollInterval(Duration.ofHours(1));
                if (manual) {
                    builder.commitManual();
                }
                Consumer consumer = builder.build();
                try {
                    assertEquals(manual, server.created.get("ma") != null &&
                                 server.created.getBoolean("ma"));
                } finally {
                    consumer.close();
                }
                server.assertHealthy();
            }
        }
    }

    @Test
    public void testConsumerBuilderPayloadCompartment() throws Exception {
        String handleCompartment = "ocid1.compartment.handle";
        String tableCompartment = "ocid1.compartment.table";
        String groupCompartment = "ocid1.compartment.group";
        try (ConsumerServer server = new ConsumerServer();
             NoSQLHandle handle = server.createHandle(null, handleCompartment)) {
            ConsumerBuilder builder = new ConsumerBuilder().handle(handle)
                .addTable(EXTERNAL_PARENT_OCID, tableCompartment,
                          StartLocation.earliest());
            builder.build().close();
            assertEquals(tableCompartment, server.created.getString(COMPARTMENT_OCID));

            builder.compartmentOcid(groupCompartment).build().close();
            assertEquals(groupCompartment, server.created.getString(COMPARTMENT_OCID));

            new ConsumerBuilder().handle(handle)
                .addTable(EXTERNAL_PARENT_OCID, null, StartLocation.earliest())
                .build().close();
            assertEquals(handleCompartment, server.created.getString(COMPARTMENT_OCID));

            assertEquals(5, new ConsumerBuilder().handle(handle)
                .addTable("table1", null, null).getMaximumConsumers());
            MapValue table = server.maximumConsumers.get("ct").asArray()
                .get(0).asMap();
            assertEquals(EXTERNAL_PARENT_OCID, table.getString(TABLE_OCID));
            assertFalse(server.maximumConsumers.contains("tfr"));
            assertThrows(IllegalArgumentException.class,
                () -> new ConsumerBuilder().handle(handle).getMaximumConsumers());
            assertEquals(handleCompartment,
                         server.maximumConsumers.getString(COMPARTMENT_OCID));
            server.assertHealthy();
        }
    }

    @Test
    public void testExplicitCompartmentSurvivesAllConsumerOperations() throws Exception {
        String compartment = "ocid1.compartment.consumer";
        try (ConsumerServer server = new ConsumerServer();
             NoSQLHandle handle = server.createHandle(compartment)) {
            Consumer consumer = new ConsumerBuilder().handle(handle)
                .compartmentOcid(compartment)
                .addTable(EXTERNAL_PARENT_OCID, null, StartLocation.earliest())
                .maxPollInterval(Duration.ofSeconds(2)).build();
            try {
                assertTrue("keepalive did not reach server", server.keepalive.await(5, TimeUnit.SECONDS));
                consumer.poll(2, Duration.ofSeconds(1)).commit(null);
                consumer.commit(null);
                consumer.reset();
                assertEquals(5, new ConsumerBuilder().handle(handle)
                    .compartmentOcid(compartment)
                    .addTable(EXTERNAL_PARENT_OCID, null, null)
                    .getMaximumConsumers());
            } finally {
                consumer.close();
            }
            Consumer.deleteGroup(handle, "g", compartment);
            server.assertHealthy();
        }
    }

    @Test
    public void testEpochStartTimeIsSerialized() throws Exception {
        try (ConsumerServer server = new ConsumerServer();
             NoSQLHandle handle = server.createHandle()) {
            Consumer consumer = new ConsumerBuilder().handle(handle)
                .addTable(EXTERNAL_PARENT_OCID, null, StartLocation.atTime(0))
                .build();
            try {
                MapValue table = server.created.get("ct").asArray().get(0).asMap();
                assertEquals(0L, table.getLong("se"));
                assertEquals(4, table.getInt("so"));
                byte[] body = server.createBody;
                String wire = new String(body, java.nio.charset.StandardCharsets.ISO_8859_1);
                assertTrue(wire.indexOf("se") < wire.indexOf("so"));
            } finally {
                consumer.close();
            }
            server.assertHealthy();
        }
    }

    private static class ConsumerServer implements AutoCloseable {
        private final HttpServer server;
        private final AtomicReference<Throwable> failure = new AtomicReference<>();
        private volatile boolean streaming;
        private volatile boolean grouped;
        private volatile boolean streamMetadata = true;
        private volatile boolean hierarchyMetadata = true;
        private volatile MapValue tableRequest;
        private int revision;
        private int pollCount;
        private final List<Integer> pollTimeouts = new CopyOnWriteArrayList<>();
        private volatile boolean emptyFirstPoll;
        private volatile List<Integer> failedPollAttempts = List.of();
        private final CountDownLatch commitStarted = new CountDownLatch(1);
        private volatile CountDownLatch releaseCommit;
        private volatile byte[] committedCursor;
        private volatile byte[] lastPollCursor;
        private volatile MapValue created;
        private volatile MapValue maximumConsumers;
        private volatile byte[] createBody;
        private final CountDownLatch keepalive = new CountDownLatch(1);

        ConsumerServer() throws IOException {
            server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.createContext("/V2/nosql/data", exchange -> {
                try {
                    byte[] body = exchange.getRequestBody().readAllBytes();
                    MapValue request = Nson.readNsonMap(
                        NettyByteInputStream.createFromBytes(
                            Arrays.copyOfRange(body, 2, body.length)));
                    MapValue header = request.get("h").asMap();
                    MapValue payload = request.get("p").asMap();
                    MapValue response = new MapValue().put("e", 0);
                    if (header.getInt("o") == OpCode.TABLE_REQUEST.ordinal()) {
                        tableRequest = payload;
                        streaming = payload.getBoolean("ce");
                        if (streaming) {
                            grouped = payload.getBoolean("cgh");
                        }
                        // Return stale flags until getTable completes the DDL.
                        response.put("n", "table1")
                            .put("as", BinaryProtocol.UPDATING)
                            .put("od", "operation1")
                            .put("ce", false).put("cgh", false);
                    } else if (header.getInt("o") == OpCode.GET_TABLE.ordinal()) {
                        response.put("n", "table1")
                            .put(TABLE_OCID, EXTERNAL_PARENT_OCID)
                            .put("as", BinaryProtocol.ACTIVE);
                        if (streamMetadata) {
                            response.put("ce", streaming);
                            if (hierarchyMetadata) {
                                response.put("cgh", grouped);
                            }
                        }
                    } else if (header.getInt("o") == 44) {
                        lastPollCursor = payload.getBinary("cu");
                        if (payload.getInt("me") == 0) {
                            keepalive.countDown();
                        }
                        pollTimeouts.add(header.getInt("t"));
                        if (failedPollAttempts.contains(pollTimeouts.size())) {
                            response.put("e", BinaryProtocol.SERVICE_UNAVAILABLE)
                                .put("x", "Service temporarily unavailable");
                        } else {
                            if (!emptyFirstPoll || pollCount > 0) {
                                response = Nson.readNsonMap(
                                    NettyByteInputStream.createFromBytes(
                                        createPollResponse(
                                            createEvent("event-1", EXTERNAL_PARENT_OCID),
                                            createEvent("event-2", EXTERNAL_CHILD_OCID))));
                            }
                            response.put("e", 0);
                            response.put("cu", new byte[] {(byte)++pollCount});
                        }
                    } else {
                        int mode = payload.getInt("mm");
                        if (mode == 1) {
                            created = payload;
                            createBody = body;
                            response.put("cu", new byte[] {0});
                            response.put("cm", new MapValue()
                                         .put("revision", ++revision));
                        } else if (mode == 5) {
                            if (releaseCommit != null) {
                                commitStarted.countDown();
                                assertTrue(releaseCommit.await(3, TimeUnit.SECONDS));
                            }
                            committedCursor = payload.getBinary("cu");
                            response.put("cu", committedCursor);
                        } else if (mode == 6) {
                            response.put("cu", new byte[] {0});
                        } else if (mode == 7) {
                            maximumConsumers = payload;
                            response.put("mxc", 5);
                        } else if (mode == 4) {
                            assertFalse(payload.contains(FORCE_RESET));
                        } else if (mode != 3) {
                            throw new AssertionError("Unexpected mode: " + mode);
                        }
                    }
                    byte[] bytes;
                    ByteBuf buffer = Unpooled.buffer();
                    try {
                        Nson.writeFieldValue(new NettyByteOutputStream(buffer),
                                             response);
                        bytes = copyBytes(buffer);
                    } finally {
                        buffer.release();
                    }
                    String requestId = exchange.getRequestHeaders()
                        .getFirst("x-nosql-request-id");
                    if (requestId != null) {
                        exchange.getResponseHeaders()
                            .set("x-nosql-request-id", requestId);
                    }
                    exchange.sendResponseHeaders(200, bytes.length);
                    exchange.getResponseBody().write(bytes);
                } catch (Throwable t) {
                    failure.compareAndSet(null, t);
                    exchange.sendResponseHeaders(500, -1);
                } finally {
                    exchange.close();
                }
            });
            server.start();
        }

        NoSQLHandle createHandle() {
            return createHandle(null);
        }

        NoSQLHandle createHandle(String expectedCompartment) {
            return createHandle(expectedCompartment, null);
        }

        NoSQLHandle createHandle(String expectedCompartment,
                                 String defaultCompartment) {
            NoSQLHandleConfig config = new NoSQLHandleConfig(
                "http://127.0.0.1:" + server.getAddress().getPort());
            config.setDefaultCompartment(defaultCompartment);
            config.setAuthorizationProvider(new AuthorizationProvider() {
                @Override
                public String getAuthorizationString(Request request) {
                    if (expectedCompartment != null) {
                        // Principal authentication requires this request field.
                        assertEquals(expectedCompartment, request.getCompartment());
                    }
                    return "test";
                }
                @Override
                public void close() {}
            });
            return NoSQLHandleFactory.createNoSQLHandle(config);
        }

        void assertHealthy() {
            if (failure.get() != null) {
                throw new AssertionError("Mock server failed", failure.get());
            }
        }

        @Override
        public void close() {
            server.stop(0);
        }
    }

    private static byte[] createEvent(String eventId, String tableOcid)
        throws IOException {

        ByteBuf buffer = Unpooled.buffer();
        try {
            NsonSerializer ns = new NsonSerializer(
                new NettyByteOutputStream(buffer));
            ns.startMap(0);
            startArrayField(ns, EVENT_RECORDS);
            ns.startMap(0);
            writeStringField(ns, EVENT_ID, eventId);
            if (tableOcid != null) {
                writeStringField(ns, EVENT_TABLE_OCID, tableOcid);
            }
            ns.endMap(0);
            ns.endArrayField(0);
            endArrayField(ns, EVENT_RECORDS);
            ns.endMap(0);
            return copyBytes(buffer);
        } finally {
            buffer.release();
        }
    }

    private static byte[] createPollResponse(byte[] firstEvent,
                                             byte[] secondEvent)
        throws IOException {

        ByteBuf buffer = Unpooled.buffer();
        try {
            NsonSerializer ns = new NsonSerializer(
                new NettyByteOutputStream(buffer));
            ns.startMap(0);
            writeStringField(ns, EVENT_REGION_NAME, EXTERNAL_REGION_NAME);
            startArrayField(ns, EVENT_BUNDLE);
            ns.startMap(0);
            startArrayField(ns, EVENT_EVENTS);
            ns.binaryValue(firstEvent);
            ns.endArrayField(0);
            ns.binaryValue(secondEvent);
            ns.endArrayField(0);
            endArrayField(ns, EVENT_EVENTS);
            ns.endMap(0);
            ns.endArrayField(0);
            endArrayField(ns, EVENT_BUNDLE);
            ns.endMap(0);
            return copyBytes(buffer);
        } finally {
            buffer.release();
        }
    }

    private static void startArrayField(NsonSerializer ns, String name)
        throws IOException {

        ns.startMapField(name);
        ns.startArray(0);
    }

    private static void endArrayField(NsonSerializer ns, String name)
        throws IOException {

        ns.endArray(0);
        ns.endMapField(name);
    }

    private static void writeStringField(NsonSerializer ns,
                                         String name,
                                         String value)
        throws IOException {

        ns.startMapField(name);
        ns.stringValue(value);
        ns.endMapField(name);
    }

    private static byte[] copyBytes(ByteBuf buffer) {
        byte[] bytes = new byte[buffer.readableBytes()];
        buffer.getBytes(0, bytes);
        return bytes;
    }
}
