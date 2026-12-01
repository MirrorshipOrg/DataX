package com.starrocks.connector.datax.plugin.reader.starrocksreader;

import com.alibaba.datax.common.exception.CommonErrorCode;
import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.plugin.RecordSender;
import com.alibaba.datax.common.spi.Reader;
import com.alibaba.datax.common.util.Configuration;
import org.apache.arrow.flight.Location;

import java.net.URI;
import java.util.ArrayList;
import java.util.List;

public class StarRocksReader extends Reader {
    private static final long DEFAULT_MEMORY_BYTES = 256L * 1024 * 1024;

    private static Location location(Configuration config) {
        String value = config.getNecessaryValue("flightUri", CommonErrorCode.CONFIG_ERROR);
        URI uri;
        try {
            uri = URI.create(value);
        } catch (IllegalArgumentException e) {
            throw invalidUri();
        }
        if (!("grpc+tcp".equals(uri.getScheme()) || "grpc+tls".equals(uri.getScheme()))
                || uri.getHost() == null || uri.getPort() < 1 || uri.getPort() > 65535
                || uri.getUserInfo() != null || !uri.getPath().isEmpty()
                || uri.getQuery() != null || uri.getFragment() != null) {
            throw invalidUri();
        }
        return new Location(uri);
    }

    private static DataXException invalidUri() {
        return DataXException.asDataXException(CommonErrorCode.CONFIG_ERROR,
                "flightUri must be grpc+tcp://host:port or grpc+tls://host:port");
    }

    public static class Job extends Reader.Job {
        private final List<String> queries = new ArrayList<>();

        @Override
        public void init() {
            Configuration config = getPluginJobConf();
            location(config);
            config.getNecessaryValue("username", CommonErrorCode.CONFIG_ERROR);
            if (config.getLong("maxMemoryBytes", DEFAULT_MEMORY_BYTES) <= 0) {
                throw DataXException.asDataXException(CommonErrorCode.CONFIG_ERROR,
                        "maxMemoryBytes must be positive");
            }
            Object sql = config.get("querySql");
            if (!(sql instanceof List) || ((List<?>) sql).isEmpty()) {
                throw DataXException.asDataXException(CommonErrorCode.CONFIG_ERROR,
                        "querySql must be a non-empty array of queries");
            }
            queries.clear();
            for (Object query : (List<?>) sql) {
                if (!(query instanceof String) || ((String) query).trim().isEmpty()) {
                    throw DataXException.asDataXException(CommonErrorCode.CONFIG_ERROR,
                            "Each querySql entry must be a non-blank SQL string");
                }
                queries.add((String) query);
            }
        }

        @Override
        public void preCheck() {
            init();
        }

        @Override
        public List<Configuration> split(int adviceNumber) {
            Configuration template = getPluginJobConf().clone();
            template.set("querySql", "");
            List<Configuration> slices = new ArrayList<>(queries.size());
            for (String sql : queries) {
                Configuration slice = template.clone();
                slice.set("querySql", sql);
                slices.add(slice);
            }
            return slices;
        }

        @Override
        public void destroy() {
        }
    }

    public static class Task extends Reader.Task {
        private Configuration slice;

        @Override
        public void init() {
            slice = getPluginJobConf();
        }

        @Override
        public void startRead(RecordSender sender) {
            try {
                FlightQuery.read(location(slice), slice.getString("username"), slice.getString("password", ""),
                        slice.getString("querySql"), slice.getLong("maxMemoryBytes", DEFAULT_MEMORY_BYTES), sender);
            } catch (Exception e) {
                if (Thread.currentThread().isInterrupted() || causedByInterrupt(e)) {
                    Thread.currentThread().interrupt();
                    DataXException shutdown = new DataXException(CommonErrorCode.SHUT_DOWN_TASK, "Flight read interrupted");
                    shutdown.initCause(e);
                    throw shutdown;
                }
                throw DataXException.asDataXException(CommonErrorCode.RUNTIME_ERROR, "StarRocks Flight read failed", e);
            }
        }

        private static boolean causedByInterrupt(Throwable failure) {
            for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
                if (cause instanceof InterruptedException) {
                    return true;
                }
            }
            return false;
        }

        @Override
        public void destroy() {
        }
    }
}
