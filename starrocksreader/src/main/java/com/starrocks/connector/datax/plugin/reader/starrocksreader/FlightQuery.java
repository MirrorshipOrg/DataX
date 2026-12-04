package com.starrocks.connector.datax.plugin.reader.starrocksreader;

import com.alibaba.datax.common.plugin.RecordSender;
import com.alibaba.datax.common.util.Configuration;
import com.google.common.util.concurrent.Uninterruptibles;
import org.apache.arrow.flight.Action;
import org.apache.arrow.flight.CallOptions;
import org.apache.arrow.flight.FlightClient;
import org.apache.arrow.flight.FlightEndpoint;
import org.apache.arrow.flight.FlightInfo;
import org.apache.arrow.flight.FlightRuntimeException;
import org.apache.arrow.flight.FlightStatusCode;
import org.apache.arrow.flight.FlightStream;
import org.apache.arrow.flight.Location;
import org.apache.arrow.flight.LocationSchemes;
import org.apache.arrow.flight.auth2.BasicAuthCredentialWriter;
import org.apache.arrow.flight.auth2.ClientBearerHeaderHandler;
import org.apache.arrow.flight.auth2.ClientIncomingAuthHeaderMiddleware;
import org.apache.arrow.flight.grpc.CredentialCallOption;
import org.apache.arrow.flight.sql.FlightSqlClient;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.ConnectException;
import java.net.NoRouteToHostException;
import java.net.URI;
import java.net.UnknownHostException;
import java.nio.channels.UnresolvedAddressException;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.List;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

final class FlightQuery {
    private static final Logger LOG = LoggerFactory.getLogger(FlightQuery.class);
    private static final URI REUSE_CONNECTION = URI.create("arrow-flight-reuse-connection://?");

    private FlightQuery() {
    }

    static void read(Location location, String username, String password, String sql,
                     long maxMemoryBytes, RecordSender sender) throws Exception {
        Configuration config = Configuration.newDefault();
        config.set("maxMemoryBytes", maxMemoryBytes);
        read(location, username, password, sql, new StarRocksReader.Options(config), sender, ZoneOffset.UTC);
    }

    static void probe(Location location, String username, String password, StarRocksReader.Options options) throws Exception {
        try (BufferAllocator allocator = new RootAllocator(options.maxMemoryBytes);
             ClientResource connection = new ClientResource(allocator, location)) {
            CredentialCallOption token = connection.authenticate(username, password, options.authTimeoutSeconds);
            closeSession(connection.client, token, options.closeSessionTimeoutMillis);
        }
    }

    static void read(Location location, String username, String password, String sql, StarRocksReader.Options options,
                     RecordSender sender, ZoneId jobTimeZone) throws Exception {
        try (BufferAllocator allocator = new RootAllocator(options.maxMemoryBytes);
             ClientResource connection = new ClientResource(allocator, location)) {
            FlightClient coordinator = connection.client;
            CredentialCallOption token = connection.authenticate(username, password, options.authTimeoutSeconds);
            ScheduledThreadPoolExecutor timer = new ScheduledThreadPoolExecutor(1, task -> {
                Thread thread = new Thread(task, "starrocksreader-first-batch");
                thread.setDaemon(true);
                return thread;
            });
            timer.setRemoveOnCancelPolicy(true);
            try {
                FlightInfo info = new FlightSqlClient(coordinator).execute(sql, token,
                        CallOptions.timeout(options.flightInfoTimeoutSeconds, TimeUnit.SECONDS));
                for (FlightEndpoint endpoint : info.getEndpoints()) {
                    readEndpoint(endpoint, location, coordinator, token, allocator, sender, timer, options, jobTimeZone);
                }
            } finally {
                timer.shutdownNow();
                closeSession(coordinator, token, options.closeSessionTimeoutMillis);
            }
        }
    }

    private static void readEndpoint(FlightEndpoint endpoint, Location coordinatorLocation,
                                     FlightClient coordinator, CredentialCallOption token,
                                     BufferAllocator allocator, RecordSender sender, ScheduledThreadPoolExecutor timer,
                                     StarRocksReader.Options options, ZoneId jobTimeZone) throws Exception {
        List<Location> advertised = endpoint.getLocations();
        boolean triedCoordinator = false;
        Exception firstFailure = null;
        boolean mayHaveConsumedTicket = false;
        for (int i = 0; i <= advertised.size(); i++) {
            // Behind a proxy the advertised workers can be private or use an incompatible transport.
            boolean fallback = i == advertised.size();
            Location location = fallback ? coordinatorLocation : advertised.get(i);
            if (!canReadLocation(coordinatorLocation, location)) {
                continue;
            }
            boolean reuse = isCoordinator(coordinatorLocation.getUri(), location.getUri());
            if (reuse && triedCoordinator) {
                continue;
            }
            triedCoordinator |= reuse;
            boolean startedOutput = false;
            // Other authorities receive the query ticket only. StarRocks BE resolves it to the result fragment.
            try (ClientResource worker = reuse ? null : new ClientResource(allocator, location)) {
                // Check immediately before DoGet, since resolving the next worker may take time.
                if (mayHaveConsumedTicket && !canReplay(endpoint)) {
                    break;
                }
                try (StreamResource resource = new StreamResource(reuse ? coordinator.getStream(endpoint.getTicket(), token)
                        : worker.client.getStream(endpoint.getTicket()), timer)) {
                    FlightStream stream = resource.stream;
                    boolean hasBatch = awaitFirstBatch(stream, timer, options.firstBatchTimeoutSeconds);
                    if (!stream.hasRoot()) {
                        return;
                    }
                    VectorSchemaRoot batch = stream.getRoot();
                    ArrowBatchRecords records = new ArrowBatchRecords(batch, jobTimeZone, options.temporalColumns);
                    while (hasBatch) {
                        if (batch.getRowCount() > 0) {
                            startedOutput = true;
                            records.send(sender);
                        }
                        hasBatch = stream.next();
                    }
                    return;
                }
            } catch (TimeoutException | FlightRuntimeException e) {
                boolean terminal;
                if (e instanceof TimeoutException) {
                    mayHaveConsumedTicket = true;
                    terminal = false;
                } else {
                    FlightRuntimeException failure = (FlightRuntimeException) e;
                    FlightStatusCode code = failure.status().code();
                    boolean retryable = code == FlightStatusCode.UNAVAILABLE || (!reuse && code == FlightStatusCode.UNAUTHENTICATED);
                    // A remote status, including an authentication error from a proxy, cannot prove that
                    // the backend has not dequeued a batch. Only local connection setup failures can.
                    mayHaveConsumedTicket |= !(code == FlightStatusCode.UNAVAILABLE && failedToConnect(failure));
                    terminal = code == FlightStatusCode.CANCELLED || (!fallback && !retryable);
                }
                // After any row reaches DataX, another replica could replay the same rows.
                if (startedOutput || terminal || Thread.currentThread().isInterrupted()
                        || (!fallback && mayHaveConsumedTicket && !canReplay(endpoint))) {
                    if (firstFailure != null) {
                        e.addSuppressed(firstFailure);
                    }
                    throw e;
                }
                if (firstFailure == null) {
                    firstFailure = e;
                } else {
                    firstFailure.addSuppressed(e);
                }
            }
        }
        if (firstFailure != null) {
            throw firstFailure;
        }
        throw new IllegalArgumentException("Flight endpoint has no supported location with compatible transport security");
    }

    private static boolean canReplay(FlightEndpoint endpoint) {
        return endpoint.getExpirationTime().filter(expiry -> expiry.isAfter(Instant.now())).isPresent();
    }

    private static boolean failedToConnect(FlightRuntimeException failure) {
        for (Throwable cause = failure.getCause(); cause != null; cause = cause.getCause()) {
            // Includes Netty's ConnectTimeoutException, which extends ConnectException.
            if (cause instanceof ConnectException || cause instanceof NoRouteToHostException
                    || cause instanceof UnknownHostException || cause instanceof UnresolvedAddressException) {
                return true;
            }
        }
        return false;
    }

    private static boolean awaitFirstBatch(FlightStream stream, ScheduledThreadPoolExecutor timer, long seconds)
            throws TimeoutException {
        FirstBatchWatch watch = new FirstBatchWatch(stream);
        ScheduledFuture<?> alarm = timer.schedule(watch, seconds, TimeUnit.SECONDS);
        boolean hasBatch = false;
        boolean expired;
        FlightRuntimeException failure = null;
        try {
            // Initial metadata and zero-row batches are not evidence that result rows are ready.
            do {
                hasBatch = stream.next();
            } while (hasBatch && (!stream.hasRoot() || stream.getRoot().getRowCount() == 0));
        } catch (FlightRuntimeException e) {
            failure = e;
        } finally {
            expired = watch.finish();
            alarm.cancel(false);
        }
        if (expired) {
            TimeoutException timeout = new TimeoutException("Flight DoGet exceeded firstBatchTimeoutSeconds=" + seconds
                    + " waiting for data or stream completion. Check endpoint reachability and query startup time.");
            timeout.initCause(failure);
            throw timeout;
        }
        if (failure != null) {
            throw failure;
        }
        return hasBatch;
    }

    private static final class FirstBatchWatch implements Runnable {
        private final FlightStream stream;
        private boolean finished;
        private boolean expired;

        FirstBatchWatch(FlightStream stream) {
            this.stream = stream;
        }

        @Override
        public synchronized void run() {
            if (!finished) {
                expired = true;
                stream.cancel("First Flight batch timed out", null);
            }
        }

        synchronized boolean finish() {
            finished = true;
            return expired;
        }
    }

    private static boolean isCoordinator(URI coordinator, URI candidate) {
        boolean sameTransport = LocationSchemes.GRPC_TLS.equals(coordinator.getScheme())
                == LocationSchemes.GRPC_TLS.equals(candidate.getScheme());
        return REUSE_CONNECTION.equals(candidate)
                || (coordinator.getHost().equalsIgnoreCase(candidate.getHost())
                    && coordinator.getPort() == candidate.getPort() && sameTransport);
    }

    static boolean canReadLocation(Location coordinator, Location candidate) {
        URI uri = candidate.getUri();
        if (REUSE_CONNECTION.equals(uri)) {
            return true;
        }
        if (uri.getHost() == null || uri.getPort() <= 0 || uri.getPort() > 65535 || uri.getUserInfo() != null) {
            return false;
        }
        String scheme = uri.getScheme();
        return LocationSchemes.GRPC_TLS.equals(scheme)
                || (!LocationSchemes.GRPC_TLS.equals(coordinator.getUri().getScheme())
                    && (LocationSchemes.GRPC_INSECURE.equals(scheme) || LocationSchemes.GRPC.equals(scheme)));
    }

    static final class StreamResource implements AutoCloseable {
        private final FlightStream stream;
        private final ExecutorService executor;

        StreamResource(FlightStream stream, ExecutorService executor) {
            this.stream = stream;
            this.executor = executor;
        }

        @Override
        public void close() throws Exception {
            // Arrow 15 drains the stream before releasing its vectors. Run close on the now-idle
            // first-batch timer thread: a DataX task interrupt must not abort that drain.
            try {
                Uninterruptibles.getUninterruptibly(executor.submit(() -> {
                    stream.close();
                    return null;
                }));
            } catch (ExecutionException e) {
                Throwable cause = e.getCause();
                if (cause instanceof Error) {
                    throw (Error) cause;
                }
                throw (Exception) cause;
            }
            if (Thread.currentThread().isInterrupted()) {
                throw new InterruptedException("Interrupted during Flight stream cleanup");
            }
        }
    }

    static final class ClientResource implements AutoCloseable {
        private final ClientIncomingAuthHeaderMiddleware.Factory authHeaders =
                new ClientIncomingAuthHeaderMiddleware.Factory(new ClientBearerHeaderHandler());
        private final FlightClient client;

        ClientResource(BufferAllocator allocator, Location location) {
            client = FlightClient.builder(allocator, location).intercept(authHeaders).build();
        }

        CredentialCallOption authenticate(String username, String password, long seconds) {
            // Arrow 15 authenticateBasicToken does not accept RPC options. Use the same handshake and token middleware.
            client.handshake(new CredentialCallOption(new BasicAuthCredentialWriter(username, password)),
                    CallOptions.timeout(seconds, TimeUnit.SECONDS));
            CredentialCallOption token = authHeaders.getCredentialCallOption();
            if (token == null) {
                throw new IllegalStateException("Flight server did not return a bearer token");
            }
            return token;
        }

        @Override
        public void close() throws InterruptedException {
            InterruptedException interrupted = null;
            try {
                while (true) {
                    try {
                        client.close();
                        break;
                    } catch (InterruptedException e) {
                        // Arrow 15 stops before releasing its child allocator when channel shutdown is interrupted.
                        interrupted = e;
                    }
                }
            } finally {
                if (interrupted != null) {
                    Thread.currentThread().interrupt();
                }
            }
            if (interrupted != null) {
                throw interrupted;
            }
        }
    }

    private static void closeSession(FlightClient client, CredentialCallOption token, long timeoutMillis) {
        try {
            // Arrow 15 predates the convenience method. CloseSessionRequest serializes to zero bytes.
            client.doAction(new Action("CloseSession", new byte[0]), token, CallOptions.timeout(timeoutMillis, TimeUnit.MILLISECONDS))
                    .forEachRemaining(result -> { });
        } catch (FlightRuntimeException e) {
            FlightStatusCode code = e.status().code();
            if (code != FlightStatusCode.UNIMPLEMENTED && code != FlightStatusCode.INVALID_ARGUMENT) {
                LOG.warn("Could not close StarRocks Flight session ({}).", code);
            }
        } catch (RuntimeException e) {
            LOG.warn("Could not close StarRocks Flight session.", e);
        }
    }
}
