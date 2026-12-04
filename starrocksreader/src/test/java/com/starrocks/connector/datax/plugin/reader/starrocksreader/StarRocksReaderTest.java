package com.starrocks.connector.datax.plugin.reader.starrocksreader;

import com.alibaba.datax.common.element.DateColumn.DateType;
import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.util.Configuration;
import org.junit.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.junit.Assert.*;

public class StarRocksReaderTest {
    private StarRocksReader.Job job() {
        Configuration config = Configuration.newDefault();
        config.set("flightUri", "grpc+tcp://localhost:9408");
        config.set("username", "reader");
        config.set("querySql", Arrays.asList("SELECT 1", "SELECT 2"));
        StarRocksReader.Job job = new StarRocksReader.Job();
        job.setPluginJobConf(config);
        return job;
    }

    @Test
    public void assignsEachQueryOnceRegardlessOfChannelCount() {
        StarRocksReader.Job job = job();
        job.getPluginJobConf().set("firstBatchTimeoutSeconds", 120);
        job.getPluginJobConf().set("timeColumns", Arrays.asList(1, 3));
        job.init();
        List<Configuration> slices = job.split(8);
        assertEquals(2, slices.size());
        assertEquals("SELECT 1", slices.get(0).getString("querySql"));
        assertEquals("SELECT 2", slices.get(1).getString("querySql"));
        assertEquals("reader", slices.get(0).getString("username"));
        assertEquals(Long.valueOf(120), slices.get(0).getLong("firstBatchTimeoutSeconds"));
        assertEquals(Arrays.asList(1, 3), slices.get(0).getList("timeColumns"));
        assertEquals(2, job.getPluginJobConf().getList("querySql").size());
    }

    @Test
    public void resolvesAndValidatesTemporalHints() {
        Configuration config = Configuration.from("{\"temporalColumns\":{\"1\":\"DATE\",\"2\":\"DATETIME\",\"3\":\"TIME\"},"
                + "\"timeColumns\":[4]}");
        StarRocksReader.Options options = new StarRocksReader.Options(config);
        assertEquals(DateType.DATE, options.temporalColumns.get(1));
        assertEquals(DateType.DATETIME, options.temporalColumns.get(2));
        assertEquals(DateType.TIME, options.temporalColumns.get(3));
        assertEquals(DateType.TIME, options.temporalColumns.get(4));
        config.set("timeColumns", Collections.singletonList(1));
        assertThrows(DataXException.class, () -> new StarRocksReader.Options(config));
        config.set("timeColumns", Collections.emptyList());
        for (Object hints : Arrays.asList(1, Collections.emptyList(), Collections.singletonMap("0", "TIME"),
                Collections.singletonMap("01", "DATE"), Collections.singletonMap("x", "DATE"),
                Collections.singletonMap("2147483648", "TIME"), Collections.singletonMap("1", "DOUBLE"))) {
            config.set("temporalColumns", hints);
            assertThrows(DataXException.class, () -> new StarRocksReader.Options(config));
        }
    }

    @Test
    public void rejectsInvalidQueriesAndConnectionParametersBeforeExecution() {
        for (Object invalid : Arrays.asList("SELECT 1", Collections.emptyList(), Arrays.asList(" ", "SELECT 1"),
                Arrays.asList(12), Arrays.asList((String) null))) {
            StarRocksReader.Job job = job();
            job.getPluginJobConf().set("querySql", invalid);
            assertThrows(DataXException.class, job::init);
        }
        for (String uri : Arrays.asList("jdbc:mysql://db:9030", "grpc+tcp://db", "grpc+tls://db:99999",
                "grpc+tcp://user:secret@db:9408", "grpc+tcp://db:9408/schema")) {
            StarRocksReader.Job job = job();
            job.getPluginJobConf().set("flightUri", uri);
            assertThrows(DataXException.class, job::init);
        }
        StarRocksReader.Job job = job();
        job.getPluginJobConf().set("maxMemoryBytes", 0);
        assertThrows(DataXException.class, job::init);
        for (String key : Arrays.asList("firstBatchTimeoutSeconds", "authTimeoutSeconds", "flightInfoTimeoutSeconds",
                "closeSessionTimeoutMillis")) {
            for (Object timeout : Arrays.asList(0, -1, 1.5, "invalid")) {
                StarRocksReader.Job invalidTimeout = job();
                invalidTimeout.getPluginJobConf().set(key, timeout);
                assertThrows(DataXException.class, invalidTimeout::preCheck);
            }
        }
        for (Object invalid : Arrays.asList(1, Arrays.asList(0), Arrays.asList(-1), Arrays.asList(1, 1),
                Arrays.asList("2"), Arrays.asList(1.5), Arrays.asList(2147483648L))) {
            StarRocksReader.Job invalidOrdinals = job();
            invalidOrdinals.getPluginJobConf().set("timeColumns", invalid);
            assertThrows(DataXException.class, invalidOrdinals::init);
        }
    }
}
