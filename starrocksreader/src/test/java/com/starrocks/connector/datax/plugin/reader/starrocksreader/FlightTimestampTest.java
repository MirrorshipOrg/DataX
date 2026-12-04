package com.starrocks.connector.datax.plugin.reader.starrocksreader;

import com.alibaba.datax.common.element.Column;
import com.alibaba.datax.common.element.ColumnCast;
import com.alibaba.datax.common.element.DateColumn;
import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.plugin.TaskPluginCollector;
import com.alibaba.datax.common.util.Configuration;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.TimeStampMicroTZVector;
import org.apache.arrow.vector.DateDayVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.junit.Test;

import java.sql.Types;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.List;
import java.util.TimeZone;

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
            assertEquals(Column.Type.DATE, eastValue.getType());
            assertEquals(DateColumn.DateType.DATETIME, ((DateColumn) eastValue).getSubType());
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
    public void date32UsesTheJdbcCalendarDateWithDifferentJobZoneAndCustomDateFormat() {
        TimeZone previous = TimeZone.getDefault();
        try {
            TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
            Configuration cfg = Configuration.newDefault();
            cfg.set("common.column.dateFormat", "dd/MM/yyyy");
            cfg.set("common.column.timeZone", "GMT+8");
            ColumnCast.bind(cfg);
            try (RootAllocator allocator = new RootAllocator();
                 VectorSchemaRoot batch = VectorSchemaRoot.of(new DateDayVector("day", allocator))) {
                batch.allocateNew();
                LocalDate day = LocalDate.of(2026, 12, 3);
                ((DateDayVector) batch.getVector(0)).setSafe(0, (int) day.toEpochDay());
                batch.setRowCount(2);
                ArrowBatchRecordsTest.CapturingSender sender = new ArrowBatchRecordsTest.CapturingSender();
                new ArrowBatchRecords(batch, ZoneId.of("GMT+8")).send(sender);
                Column value = sender.records.get(0).getColumn(0);
                assertEquals(DateColumn.DateType.DATE, ((DateColumn) value).getSubType());
                assertEquals("2026-12-03", value.asString());
                assertEquals(day.atStartOfDay(java.time.ZoneOffset.UTC).toInstant(), value.asDate().toInstant());
                assertEquals(day, value.asJdbcCivilTime(Types.DATE).toLocalDate());
                TimeZone.setDefault(TimeZone.getTimeZone("America/Los_Angeles"));
                assertEquals(day.atStartOfDay(java.time.ZoneOffset.UTC).toInstant(), value.asDate().toInstant());
                assertEquals(day, value.asJdbcCivilTime(Types.DATE).toLocalDate());
                assertNull(sender.records.get(1).getColumn(0).asDate());
                assertEquals(Column.Type.DATE, sender.records.get(1).getColumn(0).getType());
            }
        } finally {
            TimeZone.setDefault(previous);
            Configuration cfg = Configuration.newDefault();
            cfg.set("common.column.dateFormat", "yyyy-MM-dd");
            ColumnCast.bind(cfg);
        }
    }

    @Test
    public void historicalTimestampProvidesJdbcWallClockFieldsAndAnIsoInstant() {
        TimeZone previous = TimeZone.getDefault();
        try {
            TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
            LocalDateTime historical = LocalDateTime.parse("1000-01-01T12:00:00.123456");
            long micros = historical.toEpochSecond(java.time.ZoneOffset.UTC) * 1_000_000L + 123456;
            Column value = read(new long[]{micros}, "UTC").get(0).getColumn(0);
            assertEquals("1000-01-01 12:00:00.123456", value.asString());
            long isoMillis = historical.toInstant(java.time.ZoneOffset.UTC).toEpochMilli();
            assertEquals(isoMillis, value.getRawData());
            assertEquals(isoMillis, value.asLong().longValue());
            assertEquals(isoMillis, value.asDate().getTime());
            assertEquals(LocalDateTime.parse("1000-01-01T12:00:00.123"), value.asJdbcCivilTime(Types.TIMESTAMP));
        } finally {
            TimeZone.setDefault(previous);
        }
    }

    @Test
    public void cutoverGapRetainsWallClockAndEpochValues() {
        LocalDate day = LocalDate.of(1582, 10, 10);
        long micros = day.toEpochDay() * 86400L * 1_000_000L;
        Column stamp = read(new long[]{micros}, "UTC").get(0).getColumn(0);
        assertEquals("1582-10-10 00:00:00", stamp.asString());
        assertEquals(micros / 1000, stamp.getRawData());
        assertEquals(micros / 1000, stamp.asDate().getTime());
        assertEquals(day.atStartOfDay(), stamp.asJdbcCivilTime(Types.TIMESTAMP));
        Column date = StarRocksDateColumn.date((int) day.toEpochDay());
        assertEquals("1582-10-10", date.asString());
        assertEquals(micros / 1000, date.getRawData());
        assertEquals(micros / 1000, date.asDate().getTime());
        assertEquals(day.atStartOfDay(), date.asJdbcCivilTime(Types.DATE));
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
