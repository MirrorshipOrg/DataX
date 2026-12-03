package com.starrocks.connector.datax.plugin.reader.starrocksreader;

import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.exception.CommonErrorCode;
import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.util.Configuration;
import org.apache.arrow.flight.FlightDescriptor;
import org.apache.arrow.flight.FlightEndpoint;
import org.apache.arrow.flight.FlightInfo;
import org.apache.arrow.flight.FlightServer;
import org.apache.arrow.flight.FlightStream;
import org.apache.arrow.flight.Location;
import org.apache.arrow.flight.NoOpFlightProducer;
import org.apache.arrow.flight.Ticket;
import org.apache.arrow.flight.auth2.BasicCallHeaderAuthenticator;
import org.apache.arrow.flight.auth2.GeneratedBearerTokenAuthenticator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.Test;

import java.util.Collections;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.*;

public class FlightCancellationTest {
    @Test
    public void interruptedClientCloseReleasesChildAllocatorAndPreservesInterrupt() {
        try (RootAllocator root = new RootAllocator()) {
            FlightQuery.ClientResource resource = new FlightQuery.ClientResource(root,
                    Location.forGrpcInsecure("127.0.0.1", 1));
            Thread.currentThread().interrupt();
            try {
                assertThrows(InterruptedException.class, resource::close);
                assertTrue(Thread.currentThread().isInterrupted());
                assertTrue(root.getChildAllocators().isEmpty());
            } finally {
                Thread.interrupted();
            }
        }
    }

    @Test(timeout = 20000)
    public void stoppingTaskBlockedInNextReportsShutdownAndRestoresInterrupt() throws Exception {
        CountDownLatch streamRequested = new CountDownLatch(1);
        NoOpFlightProducer producer = new NoOpFlightProducer() {
            @Override
            public FlightInfo getFlightInfo(CallContext context, FlightDescriptor descriptor) {
                return new FlightInfo(new Schema(Collections.emptyList()), descriptor,
                        Collections.singletonList(new FlightEndpoint(new Ticket(new byte[]{1}))), -1, -1);
            }

            @Override
            public void getStream(CallContext context, Ticket ticket, ServerStreamListener listener) {
                // Leave the RPC open without sending any batches until the reader cancels it.
                streamRequested.countDown();
            }
        };
        try (RootAllocator allocator = new RootAllocator();
             FlightServer server = start(allocator, producer)) {
            StarRocksReader.Task task = task(server);
            AtomicReference<DataXException> failure = new AtomicReference<>();
            AtomicBoolean interrupted = new AtomicBoolean();
            Thread reader = new Thread(() -> {
                try {
                    task.startRead(new ArrowBatchRecordsTest.CapturingSender());
                } catch (DataXException e) {
                    failure.set(e);
                    interrupted.set(Thread.currentThread().isInterrupted());
                }
            });
            reader.start();
            try {
                assertTrue(streamRequested.await(5, TimeUnit.SECONDS));
                awaitBlockedInNext(reader);
            } finally {
                reader.interrupt();
                reader.join(5000);
            }
            assertFalse(reader.isAlive());
            assertNotNull(failure.get());
            assertEquals(CommonErrorCode.SHUT_DOWN_TASK, failure.get().getErrorCode());
            assertTrue(interrupted.get());
        }
    }

    @Test(timeout = 20000)
    public void interruptedSenderRetainsItsFailureAndReleasesLoadedBatch() throws Exception {
        Schema schema = new Schema(Collections.singletonList(Field.nullable("id", new ArrowType.Int(32, true))));
        try (RootAllocator allocator = new RootAllocator()) {
            NoOpFlightProducer producer = new NoOpFlightProducer() {
                @Override
                public FlightInfo getFlightInfo(CallContext context, FlightDescriptor descriptor) {
                    return new FlightInfo(schema, descriptor,
                            Collections.singletonList(new FlightEndpoint(new Ticket(new byte[]{1}))), -1, -1);
                }

                @Override
                public void getStream(CallContext context, Ticket ticket, ServerStreamListener listener) {
                    try (VectorSchemaRoot batch = VectorSchemaRoot.create(schema, allocator)) {
                        IntVector ids = (IntVector) batch.getVector(0);
                        ids.allocateNew(1);
                        ids.set(0, 17);
                        batch.setRowCount(1);
                        listener.start(batch);
                        listener.putNext();
                        listener.completed();
                    }
                }
            };
            try (FlightServer server = start(allocator, producer)) {
                IllegalStateException senderFailure = new IllegalStateException("sender stopped");
                ArrowBatchRecordsTest.CapturingSender sender = new ArrowBatchRecordsTest.CapturingSender() {
                    @Override
                    public void sendToWriter(Record record) {
                        assertEquals(Long.valueOf(17), record.getColumn(0).asLong());
                        Thread.currentThread().interrupt();
                        throw senderFailure;
                    }
                };
                StarRocksReader.Task task = task(server);
                try {
                    DataXException failure = assertThrows(DataXException.class, () -> task.startRead(sender));
                    assertEquals(CommonErrorCode.SHUT_DOWN_TASK, failure.getErrorCode());
                    assertSame(senderFailure, failure.getCause());
                    assertTrue(Thread.currentThread().isInterrupted());
                    // A retained vector makes the enclosing Flight client/root allocator close fail here.
                    for (Throwable cleanupFailure : senderFailure.getSuppressed()) {
                        assertTrue(cleanupFailure.toString(), cleanupFailure instanceof InterruptedException);
                    }
                } finally {
                    Thread.interrupted();
                }
            }
        }
    }

    @Test(timeout = 10000)
    public void interruptWhileStreamClosesWaitsForRelease() throws Exception {
        CountDownLatch closing = new CountDownLatch(1);
        CountDownLatch finish = new CountDownLatch(1);
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try (RootAllocator allocator = new RootAllocator()) {
            FlightStream stream = new FlightStream(allocator, 1, null, ignored -> {}) {
                @Override
                public void close() throws Exception {
                    closing.countDown();
                    assertTrue(finish.await(5, TimeUnit.SECONDS));
                    super.close();
                }
            };
            FlightQuery.StreamResource resource = new FlightQuery.StreamResource(stream, executor);
            AtomicReference<Throwable> failure = new AtomicReference<>();
            AtomicBoolean interrupted = new AtomicBoolean();
            Thread reader = new Thread(() -> {
                try {
                    resource.close();
                } catch (Throwable e) {
                    failure.set(e);
                    interrupted.set(Thread.currentThread().isInterrupted());
                }
            });
            reader.start();
            try {
                assertTrue(closing.await(5, TimeUnit.SECONDS));
                reader.interrupt();
            } finally {
                finish.countDown();
                reader.join(5000);
            }
            assertFalse(reader.isAlive());
            assertTrue(String.valueOf(failure.get()), failure.get() instanceof InterruptedException);
            assertTrue(interrupted.get());
        } finally {
            executor.shutdownNow();
        }
    }

    private static FlightServer start(RootAllocator allocator, NoOpFlightProducer producer) throws Exception {
        return FlightServer.builder(allocator, Location.forGrpcInsecure("127.0.0.1", 0), producer)
                .headerAuthenticator(new GeneratedBearerTokenAuthenticator(
                        new BasicCallHeaderAuthenticator((user, password) -> () -> user)))
                .build().start();
    }

    private static StarRocksReader.Task task(FlightServer server) {
        Configuration config = Configuration.newDefault();
        config.set("flightUri", server.getLocation().getUri().toString());
        config.set("username", "reader");
        config.set("querySql", "SELECT 1");
        StarRocksReader.Task task = new StarRocksReader.Task();
        task.setPluginJobConf(config);
        task.setTaskPluginCollector(new FlightTimestampTest.ConfiguredCollector("UTC"));
        task.init();
        return task;
    }

    private static void awaitBlockedInNext(Thread reader) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (System.nanoTime() < deadline && reader.isAlive()) {
            if (reader.getState() == Thread.State.WAITING) {
                for (StackTraceElement frame : reader.getStackTrace()) {
                    if (FlightStream.class.getName().equals(frame.getClassName()) && "next".equals(frame.getMethodName())) {
                        return;
                    }
                }
            }
            Thread.sleep(5);
        }
        fail("Reader did not block in FlightStream.next()");
    }
}
