package com.starrocks.connector.datax.plugin.reader.starrocksreader;

import com.alibaba.datax.common.element.DateColumn.DateType;
import com.alibaba.datax.common.exception.CommonErrorCode;
import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.plugin.RecordSender;
import com.alibaba.datax.common.plugin.TaskPluginCollector;
import com.alibaba.datax.common.spi.Reader;
import com.alibaba.datax.common.util.Configuration;
import org.apache.arrow.flight.Location;

import java.net.URI;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TimeZone;

public class StarRocksReader extends Reader {
    private static final long DEFAULT_MEMORY_BYTES = 256L * 1024 * 1024;
    static final long DEFAULT_FIRST_BATCH_TIMEOUT_SECONDS = 60;

    static final class Options {
        final long maxMemoryBytes;
        final long firstBatchTimeoutSeconds;
        final long authTimeoutSeconds;
        final long flightInfoTimeoutSeconds;
        final long closeSessionTimeoutMillis;
        final Map<Integer, DateType> temporalColumns;

        Options(Configuration config) {
            maxMemoryBytes = positive(config, "maxMemoryBytes", DEFAULT_MEMORY_BYTES);
            firstBatchTimeoutSeconds = positive(config, "firstBatchTimeoutSeconds", DEFAULT_FIRST_BATCH_TIMEOUT_SECONDS);
            authTimeoutSeconds = positive(config, "authTimeoutSeconds", 15);
            flightInfoTimeoutSeconds = positive(config, "flightInfoTimeoutSeconds", 300);
            closeSessionTimeoutMillis = positive(config, "closeSessionTimeoutMillis", 250);
            temporalColumns = temporalColumns(config);
        }

        private static long positive(Configuration config, String key, long defaultValue) {
            long value = config.getLong(key, defaultValue);
            if (value <= 0) {
                throw DataXException.asDataXException(CommonErrorCode.CONFIG_ERROR, key + " must be positive");
            }
            return value;
        }

        private static Map<Integer, DateType> temporalColumns(Configuration config) {
            Map<Integer, DateType> hints = new HashMap<>();
            Object temporal = config.get("temporalColumns");
            if (temporal != null) {
                if (!(temporal instanceof Map)) {
                    throw DataXException.asDataXException(CommonErrorCode.CONFIG_ERROR,
                            "temporalColumns must map 1-based column positions to DATE, DATETIME or TIME");
                }
                for (Map.Entry<?, ?> entry : ((Map<?, ?>) temporal).entrySet()) {
                    try {
                        String key = String.valueOf(entry.getKey());
                        int ordinal = Integer.parseInt(key);
                        if (ordinal <= 0 || !Integer.toString(ordinal).equals(key)) {
                            throw new IllegalArgumentException();
                        }
                        DateType type = DateType.valueOf(String.valueOf(entry.getValue()));
                        hints.put(ordinal, type);
                    } catch (IllegalArgumentException e) {
                        throw DataXException.asDataXException(CommonErrorCode.CONFIG_ERROR,
                                "temporalColumns must map positive integer positions to DATE, DATETIME or TIME");
                    }
                }
            }
            Object times = config.get("timeColumns");
            if (times != null) {
                if (!(times instanceof List)) {
                    throw DataXException.asDataXException(CommonErrorCode.CONFIG_ERROR, "timeColumns must be an array");
                }
                for (Object entry : (List<?>) times) {
                    if (!(entry instanceof Integer || entry instanceof Long)
                            || ((Number) entry).longValue() <= 0 || ((Number) entry).longValue() > Integer.MAX_VALUE
                            || hints.put(((Number) entry).intValue(), DateType.TIME) != null) {
                        throw DataXException.asDataXException(CommonErrorCode.CONFIG_ERROR,
                                "timeColumns requires distinct positive integer positions not declared in temporalColumns");
                    }
                }
            }
            return Collections.unmodifiableMap(hints);
        }

    }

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
        private Options options;

        @Override
        public void init() {
            Configuration config = getPluginJobConf();
            location(config);
            config.getNecessaryValue("username", CommonErrorCode.CONFIG_ERROR);
            options = new Options(config);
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
            prepare();
        }

        @Override
        public void prepare() {
            Configuration config = getPluginJobConf();
            try {
                FlightQuery.probe(location(config), config.getString("username"), config.getString("password", ""), options);
            } catch (Exception e) {
                throw readFailure("StarRocks Flight connection check failed", e);
            }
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
        private ZoneId jobTimeZone;
        private Options options;

        @Override
        public void init() {
            slice = getPluginJobConf();
            options = new Options(slice);
            jobTimeZone = jobTimeZone(getTaskPluginCollector());
        }

        static ZoneId jobTimeZone(TaskPluginCollector collector) {
            if (collector != null) {
                try {
                    // DataX core exposes the merged job configuration on the concrete collector.
                    // Use its public method so the standalone plugin needs only the datax-common SPI.
                    Object config = collector.getClass().getMethod("getConfiguration").invoke(collector);
                    if (config instanceof Configuration) {
                        String id = ((Configuration) config).getString("common.column.timeZone", "GMT+8");
                        return TimeZone.getTimeZone(id).toZoneId();
                    }
                } catch (ReflectiveOperationException e) {
                    throw DataXException.asDataXException(CommonErrorCode.CONFIG_ERROR,
                            "Cannot obtain DataX common.column.timeZone from the task collector", e);
                }
            }
            throw DataXException.asDataXException(CommonErrorCode.CONFIG_ERROR,
                    "The DataX task collector must provide the merged job configuration");
        }

        @Override
        public void startRead(RecordSender sender) {
            try {
                FlightQuery.read(location(slice), slice.getString("username"), slice.getString("password", ""),
                        slice.getString("querySql"), options, sender, jobTimeZone);
            } catch (Exception e) {
                throw readFailure("StarRocks Flight read failed", e);
            }
        }

        @Override
        public void destroy() {
        }
    }

    private static DataXException readFailure(String message, Exception failure) {
        boolean interrupted = Thread.currentThread().isInterrupted();
        for (Throwable cause = failure; !interrupted && cause != null; cause = cause.getCause()) {
            interrupted = cause instanceof InterruptedException;
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
            DataXException shutdown = new DataXException(CommonErrorCode.SHUT_DOWN_TASK, "Flight read interrupted");
            shutdown.initCause(failure);
            return shutdown;
        }
        return DataXException.asDataXException(CommonErrorCode.RUNTIME_ERROR, message, failure);
    }
}
