package com.starrocks.connector.datax.plugin.reader.starrocksreader;

import com.alibaba.datax.common.element.Column;
import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.plugin.TaskPluginCollector;
import com.alibaba.datax.common.util.Configuration;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.TimeStampMicroTZVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.junit.Test;

import java.time.Instant;
import java.time.ZoneId;
import java.util.List;

import static org.junit.Assert.*;

public class FlightTimestampTest {
    @Test
    public void preservesMicrosecondTextAndBindsMillisecondsInTheConfiguredTimezone() {
        long[] micros = {123456, 100000, -1};
        List<Record> utc = read(micros, "UTC");
        assertEquals("1970-01-01 00:00:00.123456", utc.get(0).getColumn(0).asString());
        assertEquals("1970-01-01 00:00:00.1", utc.get(1).getColumn(0).asString());
        assertEquals("1969-12-31 23:59:59.999999", utc.get(2).getColumn(0).asString());
        List<Record> east = read(micros, "GMT+8");
        long[] millis = {123, 100, -1};
        for (int i = 0; i < millis.length; i++) {
            Column utcValue = utc.get(i).getColumn(0);
            Column eastValue = east.get(i).getColumn(0);
            assertEquals(Column.Type.STRING, eastValue.getType());
            assertEquals(utcValue.asString(), eastValue.asString());
            assertEquals(millis[i], utcValue.asDate().getTime());
            assertEquals(millis[i] - 8 * 3600000L, eastValue.asDate().getTime());
        }
        assertNull(utc.get(3).getColumn(0).asDate());
        assertNull(utc.get(3).getColumn(0).asString());
    }

    @Test
    public void repeatedLocalTimeUsesTheLaterOffsetLikeDataxCalendar() {
        long micros = Instant.parse("2024-11-03T01:30:00Z").getEpochSecond() * 1_000_000L;
        Column value = read(new long[]{micros}, "America/New_York").get(0).getColumn(0);
        assertEquals(Instant.parse("2024-11-03T06:30:00Z"), value.asDate().toInstant());
    }

    @Test
    public void missingTaskCollectorFailsWithConfigurationError() {
        assertThrows(DataXException.class, () -> StarRocksReader.Task.jobTimeZone(null));
    }

    private static List<Record> read(long[] micros, String zone) {
        ZoneId jobZone = StarRocksReader.Task.jobTimeZone(new ConfiguredCollector(zone));
        ArrowBatchRecordsTest.CapturingSender sender = new ArrowBatchRecordsTest.CapturingSender();
        try (RootAllocator allocator = new RootAllocator();
             VectorSchemaRoot batch = VectorSchemaRoot.of(new TimeStampMicroTZVector("dt", allocator, "UTC"))) {
            batch.allocateNew();
            TimeStampMicroTZVector vector = (TimeStampMicroTZVector) batch.getVector(0);
            for (int i = 0; i < micros.length; i++) {
                vector.setSafe(i, micros[i]);
            }
            batch.setRowCount(micros.length + 1);
            new ArrowBatchRecords(batch, jobZone).send(sender);
        }
        return sender.records;
    }

    public static class ConfiguredCollector extends TaskPluginCollector {
        private final Configuration config = Configuration.newDefault();

        ConfiguredCollector(String zone) {
            config.set("common.column.timeZone", zone);
        }

        public Configuration getConfiguration() {
            return config;
        }

        @Override
        public void collectMessage(String key, String value) {}

        @Override
        public void collectDirtyRecord(Record record, Throwable cause, String message) {
            throw new AssertionError(message, cause);
        }
    }
}
