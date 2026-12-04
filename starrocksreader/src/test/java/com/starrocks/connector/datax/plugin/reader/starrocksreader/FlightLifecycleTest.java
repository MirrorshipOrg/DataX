package com.starrocks.connector.datax.plugin.reader.starrocksreader;

import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.util.Configuration;
import org.apache.arrow.flight.Action;
import org.apache.arrow.flight.CallStatus;
import org.apache.arrow.flight.FlightDescriptor;
import org.apache.arrow.flight.FlightInfo;
import org.apache.arrow.flight.FlightRuntimeException;
import org.apache.arrow.flight.FlightServer;
import org.apache.arrow.flight.FlightStatusCode;
import org.apache.arrow.flight.Result;
import org.apache.arrow.flight.sql.impl.FlightSql;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.junit.Test;

import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.Collections;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static com.starrocks.connector.datax.plugin.reader.starrocksreader.FlightQueryTest.*;
import static org.junit.Assert.*;

public class FlightLifecycleTest {
    private static final long MEMORY = 16L << 20;
    private static final String SQL = "SELECT id FROM source_table";

    @Test
    public void normalPreparationAndDryRunAuthenticateWithoutSubmittingTheQuery() throws Exception {
        try (BufferAllocator allocator = new RootAllocator(MEMORY)) {
            Producer producer = new Producer(allocator);
            try (FlightServer fe = start(producer, feAuth())) {
                Configuration config = config(fe);
                StarRocksReader.Job job = new StarRocksReader.Job();
                job.setPluginJobConf(config);
                job.init();
                job.prepare();
                job.preCheck();
                assertEquals(Arrays.asList("reader", "reader"), producer.closedSessions);
                assertTrue(producer.statements.isEmpty());

                config.set("password", "wrong");
                assertThrows(DataXException.class, job::prepare);
                assertThrows(DataXException.class, job::preCheck);
                assertTrue(producer.statements.isEmpty());
            }
        }
    }

    @Test(timeout = 12000)
    public void boundedHandshakeOnJobAndTask() throws Exception {
        try (BufferAllocator allocator = new RootAllocator(MEMORY)) {
            Producer producer = new Producer(allocator);
            CountDownLatch releaseAuth = new CountDownLatch(1);
            try (FlightServer fe = start(producer, headers -> {
                awaitRelease(releaseAuth);
                return () -> "reader";
            })) {
                Configuration config = config(fe);
                config.set("authTimeoutSeconds", 1);
                StarRocksReader.Job job = new StarRocksReader.Job();
                job.setPluginJobConf(config);
                try {
                    DataXException precheck = assertThrows(DataXException.class, job::preCheck);
                    assertEquals(FlightStatusCode.TIMED_OUT, ((FlightRuntimeException) precheck.getCause()).status().code());
                    assertEquals(FlightStatusCode.TIMED_OUT,
                            assertThrows(FlightRuntimeException.class, () -> read(fe, config)).status().code());
                    assertTrue(producer.statements.isEmpty());
                } finally {
                    releaseAuth.countDown();
                }
            }
        }
    }

    @Test(timeout = 10000)
    public void getFlightInfoDeadlineDoesNotResubmitSql() throws Exception {
        try (BufferAllocator allocator = new RootAllocator(MEMORY)) {
            CountDownLatch releaseInfo = new CountDownLatch(1);
            Producer producer = new Producer(allocator) {
                @Override
                public FlightInfo getFlightInfoStatement(FlightSql.CommandStatementQuery query, CallContext context,
                                                         FlightDescriptor descriptor) {
                    FlightInfo info = super.getFlightInfoStatement(query, context, descriptor);
                    awaitRelease(releaseInfo);
                    return info;
                }
            };
            try (FlightServer fe = start(producer, feAuth())) {
                Configuration config = config(fe);
                config.set("flightInfoTimeoutSeconds", 1);
                try {
                    assertEquals(FlightStatusCode.TIMED_OUT,
                            assertThrows(FlightRuntimeException.class, () -> read(fe, config)).status().code());
                    assertEquals(Collections.singletonList(SQL), producer.statements);
                    assertTrue(producer.streams.isEmpty());
                    assertEquals(Collections.singletonList("reader"), producer.closedSessions);
                } finally {
                    releaseInfo.countDown();
                }
            }
        }
    }

    @Test(timeout = 5000)
    public void unfinishedLegacyCloseIsBestEffortOnProbeAndSuccessfulRead() throws Exception {
        try (BufferAllocator allocator = new RootAllocator(MEMORY)) {
            Producer legacy = new Producer(allocator) {
                @Override
                public void doAction(CallContext context, Action action, StreamListener<Result> listener) {
                    if ("CloseSession".equals(action.getType())) {
                        closedSessions.add(context.peerIdentity());
                        return;
                    }
                    super.doAction(context, action, listener);
                }
            };
            legacy.endpoints = Collections.singletonList(endpoint(1));
            try (FlightServer fe = start(legacy, feAuth())) {
                Configuration config = config(fe);
                config.set("closeSessionTimeoutMillis", 100);
                StarRocksReader.Job job = new StarRocksReader.Job();
                job.setPluginJobConf(config);
                job.init();
                job.prepare();
                assertEquals(2, read(fe, config).records.size());
                assertEquals(Arrays.asList("reader", "reader"), legacy.closedSessions);
                assertEquals(Collections.singletonList(SQL), legacy.statements);
            }
        }
    }

    private static ArrowBatchRecordsTest.CapturingSender read(FlightServer fe, Configuration config) throws Exception {
        ArrowBatchRecordsTest.CapturingSender sender = new ArrowBatchRecordsTest.CapturingSender();
        FlightQuery.read(fe.getLocation(), "reader", "secret", SQL, new StarRocksReader.Options(config), sender, ZoneOffset.UTC);
        return sender;
    }

    private static Configuration config(FlightServer fe) {
        Configuration config = Configuration.newDefault();
        config.set("flightUri", fe.getLocation().getUri().toString());
        config.set("username", "reader");
        config.set("password", "secret");
        config.set("querySql", Collections.singletonList(SQL));
        return config;
    }

    private static void awaitRelease(CountDownLatch release) {
        try {
            if (!release.await(15, TimeUnit.SECONDS)) {
                throw new AssertionError("Client did not finish before the test server deadline");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw CallStatus.CANCELLED.withCause(e).toRuntimeException();
        }
    }
}
