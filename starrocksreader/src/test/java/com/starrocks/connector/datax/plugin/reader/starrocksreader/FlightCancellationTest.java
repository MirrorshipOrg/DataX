package com.starrocks.connector.datax.plugin.reader.starrocksreader;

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
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.Test;

import java.util.Collections;
import java.util.concurrent.CountDownLatch;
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
             FlightServer server = FlightServer.builder(allocator, Location.forGrpcInsecure("127.0.0.1", 0), producer)
                     .headerAuthenticator(new GeneratedBearerTokenAuthenticator(
                             new BasicCallHeaderAuthenticator((user, password) -> () -> user)))
                     .build().start()) {
            Configuration config = Configuration.newDefault();
            config.set("flightUri", server.getLocation().getUri().toString());
            config.set("username", "reader");
            config.set("querySql", "SELECT 1");
            StarRocksReader.Task task = new StarRocksReader.Task();
            task.setPluginJobConf(config);
            task.init();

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
