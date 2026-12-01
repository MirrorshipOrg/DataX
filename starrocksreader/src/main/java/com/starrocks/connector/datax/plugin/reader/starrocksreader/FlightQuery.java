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
import java.util.ArrayList;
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
             FlightClient coordinator = FlightClient.builder(allocator, location).build()) {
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
        List<Location> locations = new ArrayList<>(endpoint.getLocations());
        if (locations.isEmpty()) {
            locations.add(coordinatorLocation);
        }
        boolean triedCoordinator = false;
        FlightRuntimeException previousFailure = null;
        for (int i = 0; i < locations.size(); i++) {
            Location location = locations.get(i);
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
            try (FlightClient worker = reuse ? null : FlightClient.builder(allocator, location).build();
                 FlightStream stream = reuse ? coordinator.getStream(endpoint.getTicket(), token)
                         : worker.getStream(endpoint.getTicket())) {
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
                if (previousFailure != null) {
                    e.addSuppressed(previousFailure);
                }
                // After any row reaches DataX, another replica could replay the same rows.
                if (startedOutput) {
                    throw e;
                }
                FlightStatusCode code = e.status().code();
                if (!reuse && code == FlightStatusCode.UNAUTHENTICATED) {
                    // An FE/proxy may advertise an alias. Only the originally configured FE gets its token.
                    if (!triedCoordinator && !locations.contains(coordinatorLocation)) {
                        locations.add(coordinatorLocation);
                    }
                } else if (code != FlightStatusCode.UNAVAILABLE) {
                    throw e;
                }
                previousFailure = e;
            }
        }
        if (previousFailure != null) {
            throw previousFailure;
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
        }
    }
}
