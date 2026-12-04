package com.starrocks.connector.datax.plugin.reader.starrocksreader;

import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.plugin.RecordSender;
import com.alibaba.datax.common.util.Configuration;
import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import org.apache.arrow.flight.Action;
import org.apache.arrow.flight.CallStatus;
import org.apache.arrow.flight.FlightDescriptor;
import org.apache.arrow.flight.FlightEndpoint;
import org.apache.arrow.flight.FlightInfo;
import org.apache.arrow.flight.FlightRuntimeException;
import org.apache.arrow.flight.FlightServer;
import org.apache.arrow.flight.FlightStatusCode;
import org.apache.arrow.flight.Location;
import org.apache.arrow.flight.Result;
import org.apache.arrow.flight.Ticket;
import org.apache.arrow.flight.auth2.BasicCallHeaderAuthenticator;
import org.apache.arrow.flight.auth2.CallHeaderAuthenticator;
import org.apache.arrow.flight.auth2.GeneratedBearerTokenAuthenticator;
import org.apache.arrow.flight.sql.NoOpFlightSqlProducer;
import org.apache.arrow.flight.sql.impl.FlightSql;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.Test;

import java.net.InetSocketAddress;
import java.net.Socket;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class FlightQueryTest {
    private static final Location LOOPBACK = Location.forGrpcInsecure("127.0.0.1", 0);
    private static final long MEMORY = 16L << 20;
    private static final String SQL = "SELECT id FROM db.table1";
    private static final Schema SCHEMA = new Schema(Collections.singletonList(
            Field.nullable("id", new ArrowType.Int(32, true))));

    @Test
    public void readsAllEndpointsAndBatchesWithoutDuplicatingReplicas() throws Exception {
        try (BufferAllocator allocator = new RootAllocator(MEMORY)) {
            Producer coordinator = new Producer(allocator);
            Producer worker = new Producer(allocator);
            try (FlightServer fe = start(coordinator, feAuth());
                 FlightServer be = start(worker, headers -> {
                     if (headers.get("authorization") != null) {
                         throw CallStatus.UNAUTHORIZED.withDescription("Unexpected FE credential").toRuntimeException();
                     }
                     return () -> "worker";
                 })) {
                coordinator.endpoints = Arrays.asList(
                        endpoint(1), endpoint(2, new Location("arrow-flight-reuse-connection://?")),
                        endpoint(3, be.getLocation(), fe.getLocation()),
                        replayable(4, new Location("grpc://127.0.0.1:" + fe.getPort()), be.getLocation()));
                coordinator.unavailableTicket = 4;
                ArrowBatchRecordsTest.CapturingSender sender = new ArrowBatchRecordsTest.CapturingSender();
                FlightQuery.read(fe.getLocation(), "reader", "secret", SQL, MEMORY, sender);

                assertEquals(Collections.singletonList(SQL), coordinator.statements);
                assertEquals(Arrays.asList(1, 2, 4), coordinator.streams);
                assertEquals(Arrays.asList(3, 4), worker.streams);
                assertEquals(Arrays.asList(10L, 11L, 20L, 21L, 30L, 31L, 40L, 41L),
                        sender.records.stream().map(r -> r.getColumn(0).asLong()).collect(Collectors.toList()));
                assertEquals(Collections.singletonList("reader"), coordinator.closedSessions);
            }
        }
    }

    @Test
    public void fetchesReplayableAliasTicketViaConfiguredFeWithoutSharingCredentials() throws Exception {
        try (BufferAllocator allocator = new RootAllocator(MEMORY)) {
            Producer coordinator = new Producer(allocator);
            Producer alias = new Producer(allocator);
            List<String> aliasAuthorization = new CopyOnWriteArrayList<>();
            try (FlightServer fe = start(coordinator, feAuth());
                 FlightServer other = start(alias, headers -> {
                     aliasAuthorization.add(headers.get("authorization"));
                     throw CallStatus.UNAUTHENTICATED.toRuntimeException();
                 })) {
                coordinator.endpoints = Collections.singletonList(replayable(1, other.getLocation()));
                ArrowBatchRecordsTest.CapturingSender sender = new ArrowBatchRecordsTest.CapturingSender();
                FlightQuery.read(fe.getLocation(), "reader", "secret", SQL, MEMORY, sender);

                assertEquals(Collections.singletonList(null), aliasAuthorization);
                assertEquals(Collections.singletonList(SQL), coordinator.statements);
                assertEquals(Collections.singletonList(1), coordinator.streams);
                assertEquals(2, sender.records.size());

                coordinator.unavailableTicket = 1;
                FlightRuntimeException failure = assertThrows(FlightRuntimeException.class,
                        () -> FlightQuery.read(fe.getLocation(), "reader", "secret", SQL, MEMORY, sender));
                assertEquals(FlightStatusCode.UNAUTHENTICATED, failure.status().code());
                assertTrue(Arrays.stream(failure.getSuppressed()).anyMatch(error ->
                        error instanceof FlightRuntimeException
                                && ((FlightRuntimeException) error).status().code() == FlightStatusCode.UNAVAILABLE));
                assertEquals(2, sender.records.size());

                coordinator.unavailableTicket = -1;
                coordinator.failAfterFirstRow = new CountDownLatch(1);
                ArrowBatchRecordsTest.CapturingSender partial = signalFirstRow(coordinator.failAfterFirstRow);
                FlightRuntimeException partialFailure = assertThrows(FlightRuntimeException.class,
                        () -> FlightQuery.read(fe.getLocation(), "reader", "secret", SQL, MEMORY, partial));
                assertEquals(1, partial.records.size());
                assertEquals(FlightStatusCode.UNAVAILABLE, partialFailure.status().code());
                assertTrue(Arrays.stream(partialFailure.getSuppressed()).anyMatch(error ->
                        error instanceof FlightRuntimeException
                                && ((FlightRuntimeException) error).status().code() == FlightStatusCode.UNAUTHENTICATED));
                assertEquals(Arrays.asList(1, 1, 1), coordinator.streams);
                assertEquals(Arrays.asList(SQL, SQL, SQL), coordinator.statements);
            }
        }
    }

    @Test
    public void triesAllAdvertisedReplicasBeforeCoordinatorFallback() throws Exception {
        try (BufferAllocator allocator = new RootAllocator(MEMORY)) {
            Producer coordinator = new Producer(allocator);
            Producer healthy = new Producer(allocator);
            // Binding a client socket reserves a local TCP port without listening on it.
            try (FlightServer fe = start(coordinator, feAuth());
                 Socket unavailable = new Socket();
                 FlightServer be = start(healthy, CallHeaderAuthenticator.NO_OP)) {
                unavailable.bind(new InetSocketAddress("127.0.0.1", 0));
                Location refused = Location.forGrpcInsecure("127.0.0.1", unavailable.getLocalPort());
                coordinator.endpoints = Arrays.asList(endpoint(1, refused, be.getLocation()), endpoint(2, refused));
                ArrowBatchRecordsTest.CapturingSender sender = new ArrowBatchRecordsTest.CapturingSender();
                FlightQuery.read(fe.getLocation(), "reader", "secret", SQL, MEMORY, sender);

                assertEquals(Collections.singletonList(SQL), coordinator.statements);
                assertEquals(Collections.singletonList(1), healthy.streams);
                assertEquals(Collections.singletonList(2), coordinator.streams);
                assertEquals(Arrays.asList(10L, 11L, 20L, 21L),
                        sender.records.stream().map(r -> r.getColumn(0).asLong()).collect(Collectors.toList()));
            }
        }
    }

    @Test
    public void neverReplaysConsumedSingleUseTicketsAfterRemoteFailures() throws Exception {
        try (BufferAllocator allocator = new RootAllocator(MEMORY)) {
            Queue<Integer> rows = new ConcurrentLinkedQueue<>();
            QueueProducer coordinator = new QueueProducer(allocator, rows);
            QueueProducer worker = new QueueProducer(allocator, rows);
            QueueProducer replica = new QueueProducer(allocator, rows);
            try (FlightServer fe = start(coordinator, feAuth());
                 FlightServer be = start(worker, CallHeaderAuthenticator.NO_OP);
                 FlightServer alternative = start(replica, CallHeaderAuthenticator.NO_OP)) {
                coordinator.endpoints = Collections.singletonList(endpoint(1, be.getLocation(), alternative.getLocation()));
                for (CallStatus status : Arrays.asList(CallStatus.UNAVAILABLE, CallStatus.UNAUTHENTICATED)) {
                    rows.clear();
                    rows.addAll(Arrays.asList(10, 11));
                    // An exception description sent over the wire is not evidence of a local connect failure.
                    worker.afterDequeue = status.withDescription("Connection refused");
                    ArrowBatchRecordsTest.CapturingSender sender = new ArrowBatchRecordsTest.CapturingSender();
                    FlightRuntimeException failure = assertThrows(FlightRuntimeException.class,
                            () -> FlightQuery.read(fe.getLocation(), "reader", "secret", SQL, MEMORY, sender));
                    assertEquals(status.code(), failure.status().code());
                    assertEquals(Collections.singletonList(11), new ArrayList<>(rows));
                    assertTrue(sender.records.isEmpty());
                    assertTrue(coordinator.streams.isEmpty());
                    assertTrue(replica.streams.isEmpty());
                }
                assertEquals(Arrays.asList(1, 1), worker.streams);
                assertEquals(Arrays.asList(SQL, SQL), coordinator.statements);
            }
        }
    }

    private static class QueueProducer extends Producer {
        private final Queue<Integer> rows;
        private volatile CallStatus afterDequeue;

        QueueProducer(BufferAllocator allocator, Queue<Integer> rows) {
            super(allocator);
            this.rows = rows;
        }

        @Override
        public void getStreamStatement(FlightSql.TicketStatementQuery ticket, CallContext context,
                                       ServerStreamListener listener) {
            streams.add((int) ticket.getStatementHandle().byteAt(0));
            Integer row = rows.poll();
            if (afterDequeue != null) {
                listener.error(afterDequeue.toRuntimeException());
                return;
            }
            try (VectorSchemaRoot root = VectorSchemaRoot.create(schema, allocator)) {
                listener.start(root);
                IntVector ids = (IntVector) root.getVector(0);
                while (row != null) {
                    ids.allocateNew(1);
                    ids.set(0, row);
                    root.setRowCount(1);
                    listener.putNext();
                    row = rows.poll();
                }
                listener.completed();
            }
        }
    }

    @Test
    public void fetchesFilteredEndpointsOnlyViaConfiguredCoordinator() throws Exception {
        try (BufferAllocator allocator = new RootAllocator(MEMORY)) {
            Producer coordinator = new Producer(allocator);
            Producer worker = new Producer(allocator);
            try (FlightServer fe = start(coordinator, feAuth());
                 FlightServer be = start(worker, CallHeaderAuthenticator.NO_OP)) {
                Location unsupported = new Location("https://127.0.0.1:" + be.getPort());
                assertFalse(FlightQuery.canReadLocation(fe.getLocation(), unsupported));
                assertFalse(FlightQuery.canReadLocation(Location.forGrpcTls("127.0.0.1", fe.getPort()),
                        be.getLocation()));
                coordinator.endpoints = Collections.singletonList(endpoint(1, unsupported));
                ArrowBatchRecordsTest.CapturingSender sender = new ArrowBatchRecordsTest.CapturingSender();
                FlightQuery.read(fe.getLocation(), "reader", "secret", SQL, MEMORY, sender);

                assertTrue(worker.streams.isEmpty());
                assertEquals(Collections.singletonList(SQL), coordinator.statements);
                assertEquals(Collections.singletonList(1), coordinator.streams);
                assertEquals(2, sender.records.size());
            }
        }
    }

    @Test
    public void validatesTheSchemaWhenTheStreamContainsNoBatches() throws Exception {
        try (BufferAllocator allocator = new RootAllocator(MEMORY)) {
            Producer producer = new Producer(allocator);
            producer.schemaOnly = true;
            try (FlightServer fe = start(producer, feAuth())) {
                producer.endpoints = Collections.singletonList(endpoint(1));
                ArrowBatchRecordsTest.CapturingSender sender = new ArrowBatchRecordsTest.CapturingSender();
                FlightQuery.read(fe.getLocation(), "reader", "secret", SQL, MEMORY, sender);
                assertTrue(sender.records.isEmpty());

                producer.schema = new Schema(Collections.singletonList(Field.nullable("items", ArrowType.Struct.INSTANCE)));
                IllegalArgumentException failure = assertThrows(IllegalArgumentException.class,
                        () -> FlightQuery.read(fe.getLocation(), "reader", "secret", SQL, MEMORY, sender));
                assertTrue(failure.getMessage(), failure.getMessage().contains("items"));
                assertTrue(failure.getMessage(), failure.getMessage().contains("CAST"));
                assertTrue(sender.records.isEmpty());
                assertEquals(2, producer.closedSessions.size());
            }
        }
    }

    @Test
    public void interruptedStreamFailsWithoutReplayingRows() throws Exception {
        try (BufferAllocator allocator = new RootAllocator(MEMORY)) {
            Producer coordinator = new Producer(allocator);
            Producer replica = new Producer(allocator);
            try (FlightServer fe = start(coordinator, feAuth());
                 FlightServer be = start(replica, CallHeaderAuthenticator.NO_OP)) {
                coordinator.endpoints = Collections.singletonList(replayable(1, be.getLocation()));
                CountDownLatch firstRow = new CountDownLatch(1);
                replica.failAfterFirstRow = firstRow;
                ArrowBatchRecordsTest.CapturingSender sender = signalFirstRow(firstRow);

                FlightRuntimeException failure = assertThrows(FlightRuntimeException.class,
                        () -> FlightQuery.read(fe.getLocation(), "reader", "secret", SQL, MEMORY, sender));
                assertEquals(FlightStatusCode.UNAVAILABLE, failure.status().code());
                assertEquals(1, sender.records.size());
                assertEquals(Collections.singletonList(1), replica.streams);
                assertTrue(coordinator.streams.isEmpty());
                assertEquals(Collections.singletonList(SQL), coordinator.statements);
                assertEquals(Collections.singletonList("reader"), coordinator.closedSessions);
            }
        }
    }

    @Test
    public void rejectsFailedAuthenticationBeforeSubmittingSql() throws Exception {
        try (BufferAllocator allocator = new RootAllocator(MEMORY)) {
            Producer producer = new Producer(allocator);
            try (FlightServer fe = start(producer, feAuth())) {
                FlightRuntimeException failure = assertThrows(FlightRuntimeException.class,
                        () -> FlightQuery.read(fe.getLocation(), "reader", "wrong", SQL, MEMORY,
                                new ArrowBatchRecordsTest.CapturingSender()));
                assertEquals(FlightStatusCode.UNAUTHENTICATED, failure.status().code());
                assertTrue(producer.statements.isEmpty());
            }
        }
    }

    @Test
    public void rejectsTlsDowngradeAndUnsupportedLocations() throws Exception {
        Location tls = Location.forGrpcTls("coordinator", 9408);
        assertFalse(FlightQuery.canReadLocation(tls, Location.forGrpcInsecure("worker", 9409)));
        assertFalse(FlightQuery.canReadLocation(tls, new Location("grpc://worker:9409")));
        assertFalse(FlightQuery.canReadLocation(tls, new Location("https://worker:9409")));
        assertTrue(FlightQuery.canReadLocation(tls, Location.forGrpcTls("worker", 9409)));
        assertTrue(FlightQuery.canReadLocation(tls, new Location("arrow-flight-reuse-connection://?")));
    }

    @Test(timeout = 15000)
    public void firstBatchTimeoutDoesNotReplaySingleUseOrExpiredTicket() throws Exception {
        try (BufferAllocator allocator = new RootAllocator(MEMORY)) {
            Producer coordinator = new Producer(allocator);
            Producer worker = new Producer(allocator);
            try (FlightServer fe = start(coordinator, feAuth()); FlightServer be = start(worker, CallHeaderAuthenticator.NO_OP)) {
                for (Instant expiration : Arrays.asList(null, Instant.now().minusSeconds(1))) {
                    worker.awaitingCancel = new CountDownLatch(1);
                    coordinator.endpoints = Collections.singletonList(new FlightEndpoint(endpoint(1).getTicket(), expiration, be.getLocation()));
                    ArrowBatchRecordsTest.CapturingSender sender = new ArrowBatchRecordsTest.CapturingSender();
                    TimeoutException timeout = assertThrows(TimeoutException.class,
                            () -> readWithTimeout(fe, 1, sender));
                    assertTrue(timeout.getMessage().contains("firstBatchTimeoutSeconds=1"));
                    assertTrue(worker.awaitingCancel.await(3, TimeUnit.SECONDS));
                    assertTrue(sender.records.isEmpty());
                }
                assertTrue(coordinator.streams.isEmpty());
                assertEquals(Arrays.asList(1, 1), worker.streams);
                assertEquals(Arrays.asList(SQL, SQL), coordinator.statements);
            }
        }
    }

    @Test(timeout = 15000)
    public void replaysTimedOutTicketDuringValidityAndPreservesFallbackFailure() throws Exception {
        try (BufferAllocator allocator = new RootAllocator(MEMORY)) {
            Producer coordinator = new Producer(allocator);
            Producer worker = new Producer(allocator);
            try (FlightServer fe = start(coordinator, feAuth()); FlightServer be = start(worker, CallHeaderAuthenticator.NO_OP)) {
                coordinator.endpoints = Collections.singletonList(new FlightEndpoint(endpoint(1).getTicket(),
                        Instant.now().plusSeconds(60), be.getLocation()));
                // A schema and an empty batch must not disarm the first-data timeout.
                worker.schemaOnly = true;
                worker.awaitingCancel = new CountDownLatch(1);
                ArrowBatchRecordsTest.CapturingSender sender = new ArrowBatchRecordsTest.CapturingSender();
                readWithTimeout(fe, 1, sender);
                assertTrue(worker.awaitingCancel.await(3, TimeUnit.SECONDS));
                assertEquals(Arrays.asList(10L, 11L),
                        sender.records.stream().map(r -> r.getColumn(0).asLong()).collect(Collectors.toList()));

                coordinator.unavailableTicket = 1;
                worker.awaitingCancel = new CountDownLatch(1);
                TimeoutException failure = assertThrows(TimeoutException.class,
                        () -> readWithTimeout(fe, 1, sender));
                assertTrue(Arrays.stream(failure.getSuppressed()).anyMatch(error ->
                        error instanceof FlightRuntimeException && ((FlightRuntimeException) error).status().code() == FlightStatusCode.UNAVAILABLE));
                assertEquals(2, sender.records.size());
                assertEquals(Arrays.asList(1, 1), coordinator.streams);
                assertEquals(Arrays.asList(SQL, SQL), coordinator.statements);
            }
        }
    }

    @Test(timeout = 10000)
    public void allowsLongStreamsAfterTheirFirstBatch() throws Exception {
        try (BufferAllocator allocator = new RootAllocator(MEMORY)) {
            Producer coordinator = new Producer(allocator);
            try (FlightServer fe = start(coordinator, feAuth())) {
                coordinator.endpoints = Collections.singletonList(endpoint(1));
                coordinator.delaySecondBatch = true;
                ArrowBatchRecordsTest.CapturingSender sender = new ArrowBatchRecordsTest.CapturingSender();
                readWithTimeout(fe, 1, sender);
                assertEquals(2, sender.records.size());
                assertEquals(Collections.singletonList(1), coordinator.streams);
            }
        }
    }

    @Test
    public void upstreamCancellationIsNotAFirstBatchTimeout() throws Exception {
        try (BufferAllocator allocator = new RootAllocator(MEMORY)) {
            Producer coordinator = new Producer(allocator);
            try (FlightServer fe = start(coordinator, feAuth());
                 FlightServer be = start(new Producer(allocator), headers -> {
                     throw CallStatus.CANCELLED.withDescription("Query cancelled").toRuntimeException();
                 })) {
                coordinator.endpoints = Collections.singletonList(new FlightEndpoint(endpoint(1).getTicket(),
                        Instant.now().plusSeconds(60), be.getLocation()));
                FlightRuntimeException failure = assertThrows(FlightRuntimeException.class,
                        () -> readWithTimeout(fe, 5,
                                new ArrowBatchRecordsTest.CapturingSender()));
                assertEquals(FlightStatusCode.CANCELLED, failure.status().code());
                assertTrue(coordinator.streams.isEmpty());
            }
        }
    }

    private static void readWithTimeout(FlightServer fe, long seconds, RecordSender sender) throws Exception {
        Configuration config = Configuration.newDefault();
        config.set("maxMemoryBytes", MEMORY);
        config.set("firstBatchTimeoutSeconds", seconds);
        FlightQuery.read(fe.getLocation(), "reader", "secret", SQL, new StarRocksReader.Options(config), sender, ZoneOffset.UTC);
    }

    static FlightServer start(Producer producer, CallHeaderAuthenticator auth) throws Exception {
        return FlightServer.builder(producer.allocator, LOOPBACK, producer).headerAuthenticator(auth).build().start();
    }

    private static ArrowBatchRecordsTest.CapturingSender signalFirstRow(CountDownLatch firstRow) {
        return new ArrowBatchRecordsTest.CapturingSender() {
            @Override
            public void sendToWriter(Record record) {
                super.sendToWriter(record);
                firstRow.countDown();
            }
        };
    }

    static CallHeaderAuthenticator feAuth() {
        return new GeneratedBearerTokenAuthenticator(new BasicCallHeaderAuthenticator((username, password) -> {
            if (!"reader".equals(username) || !"secret".equals(password)) {
                throw CallStatus.UNAUTHENTICATED.toRuntimeException();
            }
            return () -> username;
        }));
    }

    static FlightEndpoint endpoint(int id, Location... locations) {
        FlightSql.TicketStatementQuery ticket = FlightSql.TicketStatementQuery.newBuilder()
                .setStatementHandle(ByteString.copyFrom(new byte[]{(byte) id})).build();
        return new FlightEndpoint(new Ticket(Any.pack(ticket).toByteArray()), locations);
    }

    private static FlightEndpoint replayable(int id, Location... locations) {
        return new FlightEndpoint(endpoint(id).getTicket(), Instant.now().plusSeconds(60), locations);
    }

    static class Producer extends NoOpFlightSqlProducer {
        final BufferAllocator allocator;
        final List<String> statements = new CopyOnWriteArrayList<>();
        final List<Integer> streams = new CopyOnWriteArrayList<>();
        final List<String> closedSessions = new CopyOnWriteArrayList<>();
        volatile List<FlightEndpoint> endpoints = Collections.emptyList();
        volatile Schema schema = SCHEMA;
        volatile boolean schemaOnly;
        volatile int unavailableTicket = -1;
        volatile CountDownLatch failAfterFirstRow;
        volatile CountDownLatch awaitingCancel;
        volatile boolean delaySecondBatch;

        Producer(BufferAllocator allocator) {
            this.allocator = allocator;
        }

        @Override
        public FlightInfo getFlightInfoStatement(FlightSql.CommandStatementQuery query, CallContext context,
                                                FlightDescriptor descriptor) {
            statements.add(query.getQuery());
            return new FlightInfo(schema, descriptor, endpoints, -1, -1);
        }

        @Override
        public void getStreamStatement(FlightSql.TicketStatementQuery ticket, CallContext context,
                                       ServerStreamListener listener) {
            int id = ticket.getStatementHandle().byteAt(0);
            streams.add(id);
            if (id == unavailableTicket) {
                listener.error(CallStatus.UNAVAILABLE.toRuntimeException());
                return;
            }
            try (VectorSchemaRoot root = VectorSchemaRoot.create(schema, allocator)) {
                if (awaitingCancel != null) {
                    listener.setOnCancelHandler(awaitingCancel::countDown);
                    if (schemaOnly) {
                        listener.start(root);
                        root.allocateNew();
                        root.setRowCount(0);
                        listener.putNext();
                    }
                    return;
                }
                listener.start(root);
                if (schemaOnly) {
                    listener.completed();
                    return;
                }
                IntVector ids = (IntVector) root.getVector(0);
                for (int batch = 0; batch < 2; batch++) {
                    if (batch == 1 && delaySecondBatch) {
                        Thread.sleep(1500);
                    }
                    ids.allocateNew(1);
                    ids.set(0, id * 10 + batch);
                    root.setRowCount(1);
                    listener.putNext();
                    if (failAfterFirstRow != null) {
                        boolean delivered = failAfterFirstRow.await(10, TimeUnit.SECONDS);
                        listener.error((delivered ? CallStatus.UNAVAILABLE : CallStatus.INTERNAL).toRuntimeException());
                        return;
                    }
                }
                listener.completed();
            } catch (Exception e) {
                listener.error(e);
            }
        }

        @Override
        public void doAction(CallContext context, Action action, StreamListener<Result> listener) {
            if ("CloseSession".equals(action.getType()) && action.getBody().length == 0) {
                closedSessions.add(context.peerIdentity());
                listener.onNext(new Result(new byte[0]));
                listener.onCompleted();
            } else {
                super.doAction(context, action, listener);
            }
        }
    }
}
