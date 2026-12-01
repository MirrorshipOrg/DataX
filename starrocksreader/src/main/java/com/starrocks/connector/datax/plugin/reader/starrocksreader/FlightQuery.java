package com.starrocks.connector.datax.plugin.reader.starrocksreader;

import com.alibaba.datax.common.plugin.RecordSender;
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
import org.apache.arrow.flight.grpc.CredentialCallOption;
import org.apache.arrow.flight.sql.FlightSqlClient;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.URI;
import java.util.List;
import java.util.concurrent.TimeUnit;

final class FlightQuery {
    private static final Logger LOG = LoggerFactory.getLogger(FlightQuery.class);
    private static final URI REUSE_CONNECTION = URI.create("arrow-flight-reuse-connection://?");

    private FlightQuery() {
    }

    static void read(Location location, String username, String password, String sql,
                     long maxMemoryBytes, RecordSender sender) throws Exception {
        try (BufferAllocator allocator = new RootAllocator(maxMemoryBytes);
             ClientResource connection = new ClientResource(allocator, location)) {
            FlightClient coordinator = connection.client;
            CredentialCallOption token = coordinator.authenticateBasicToken(username, password)
                    .orElseThrow(() -> new IllegalStateException("Flight server did not return a bearer token"));
            try {
                FlightInfo info = new FlightSqlClient(coordinator).execute(sql, token);
                for (FlightEndpoint endpoint : info.getEndpoints()) {
                    readEndpoint(endpoint, location, coordinator, token, allocator, sender);
                }
            } finally {
                closeSession(coordinator, token);
            }
        }
    }

    private static void readEndpoint(FlightEndpoint endpoint, Location coordinatorLocation,
                                     FlightClient coordinator, CredentialCallOption token,
                                     BufferAllocator allocator, RecordSender sender) throws Exception {
        List<Location> advertised = endpoint.getLocations();
        boolean triedCoordinator = false;
        FlightRuntimeException firstFailure = null;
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
            try (ClientResource worker = reuse ? null : new ClientResource(allocator, location);
                 FlightStream stream = reuse ? coordinator.getStream(endpoint.getTicket(), token)
                         : worker.client.getStream(endpoint.getTicket())) {
                // getRoot() can block forever when a producer completes without sending a schema.
                boolean hasBatch = stream.next();
                while (hasBatch && !stream.hasRoot()) {
                    hasBatch = stream.next();
                }
                if (!stream.hasRoot()) {
                    return;
                }
                VectorSchemaRoot batch = stream.getRoot();
                ArrowBatchRecords records = new ArrowBatchRecords(batch);
                while (hasBatch) {
                    if (batch.getRowCount() > 0) {
                        startedOutput = true;
                        records.send(sender);
                    }
                    hasBatch = stream.next();
                }
                return;
            } catch (FlightRuntimeException e) {
                // After any row reaches DataX, another replica could replay the same rows.
                FlightStatusCode code = e.status().code();
                boolean retryable = code == FlightStatusCode.UNAVAILABLE || (!reuse && code == FlightStatusCode.UNAUTHENTICATED);
                if (startedOutput || (!fallback && !retryable)) {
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

    static final class ClientResource implements AutoCloseable {
        private final FlightClient client;

        ClientResource(BufferAllocator allocator, Location location) {
            client = FlightClient.builder(allocator, location).build();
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

    private static void closeSession(FlightClient client, CredentialCallOption token) {
        try {
            // Arrow 15 predates the convenience method. CloseSessionRequest serializes to zero bytes.
            client.doAction(new Action("CloseSession", new byte[0]), token, CallOptions.timeout(5, TimeUnit.SECONDS))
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
