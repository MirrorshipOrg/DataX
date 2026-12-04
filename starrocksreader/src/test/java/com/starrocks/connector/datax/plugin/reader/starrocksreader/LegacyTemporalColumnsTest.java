package com.starrocks.connector.datax.plugin.reader.starrocksreader;

import com.alibaba.datax.common.element.Column;
import com.alibaba.datax.common.element.ColumnCast;
import com.alibaba.datax.common.element.DateColumn;
import com.alibaba.datax.common.element.DateColumn.DateType;
import com.alibaba.datax.common.element.StringColumn;
import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.util.Configuration;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.DateDayVector;
import org.apache.arrow.vector.Float8Vector;
import org.apache.arrow.vector.TimeStampMicroTZVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.junit.Test;

import java.nio.charset.StandardCharsets;
import java.sql.Time;
import java.time.LocalTime;
import java.time.ZoneOffset;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import static org.junit.Assert.*;

public class LegacyTemporalColumnsTest {
    @Test
    public void typedLegacyTextPreservesOriginalPrecisionAndNullSubtype() {
        String[] texts = {"1970-01-01 00:00:00.123456", "1970-01-01 00:00:00.100000",
                "1969-12-31 23:59:59.999999"};
        long[] millis = {123, 100, -1};
        for (int i = 0; i < texts.length; i++) {
            Column value = readText(texts[i], Collections.singletonMap(1, DateType.DATETIME));
            assertTrue(value instanceof DateColumn);
            assertEquals(DateType.DATETIME, ((DateColumn) value).getSubType());
            assertEquals(texts[i], value.asString());
            assertEquals(millis[i], value.asDate().getTime());
        }
        Column day = readText("2024-02-29", Collections.singletonMap(1, DateType.DATE));
        assertEquals(DateType.DATE, ((DateColumn) day).getSubType());
        assertEquals("2024-02-29", day.asJdbcCivilTime(java.sql.Types.DATE).toLocalDate().toString());

        for (DateType type : new DateType[]{DateType.DATE, DateType.DATETIME}) {
            Column missing = readText(null, Collections.singletonMap(1, type));
            assertEquals(type, ((DateColumn) missing).getSubType());
            assertNull(missing.asDate());
            assertNull(missing.asString());
            assertNull(missing.getRawData());
        }
    }

    @Test
    public void rejectsMalformedTextForExplicitTemporalHints() {
        for (String text : new String[]{"2024-02-30", "+01970-01-01", "1970-01-01 00:00:00"}) {
            assertThrows(DataXException.class, () -> readText(text, Collections.singletonMap(1, DateType.DATE)));
        }
        for (String text : new String[]{"1970-01-01 00:00:00.1234567", "1970-01-01 00:00:00.",
                "2024-02-29", "2024-02-29 12:00:00junk", "free text"}) {
            assertThrows(DataXException.class, () -> readText(text, Collections.singletonMap(1, DateType.DATETIME)));
        }
    }

    @Test
    public void unhintedTextUsesDataxFormatsEvenWhenItLooksLikeAnIsoDate() {
        Configuration options = Configuration.newDefault();
        options.set("common.column.timeZone", "UTC");
        options.set("common.column.dateFormat", "yyyy-dd-MM");
        try {
            ColumnCast.bind(options);
            String text = "2024-03-04";
            Column varchar = readText(text, Collections.<Integer, DateType>emptyMap());
            assertEquals(StringColumn.class, varchar.getClass());
            assertEquals(text, varchar.asString());
            assertEquals("2024-04-03", varchar.asDate().toInstant().atOffset(ZoneOffset.UTC).toLocalDate().toString());
            Column hintedDate = readText(text, Collections.singletonMap(1, DateType.DATE));
            assertEquals("2024-03-04", hintedDate.asJdbcCivilTime(java.sql.Types.DATE).toLocalDate().toString());
        } finally {
            options.set("common.column.dateFormat", "yyyy-MM-dd");
            options.set("common.column.timeZone", "GMT+8");
            ColumnCast.bind(options);
        }
    }

    private static Column readText(String text, Map<Integer, DateType> hints) {
        ArrowBatchRecordsTest.CapturingSender sender = new ArrowBatchRecordsTest.CapturingSender();
        try (RootAllocator allocator = new RootAllocator();
             VectorSchemaRoot batch = VectorSchemaRoot.of(new VarCharVector("value", allocator))) {
            batch.allocateNew();
            if (text != null) {
                ((VarCharVector) batch.getVector(0)).setSafe(0, text.getBytes(StandardCharsets.UTF_8));
            }
            batch.setRowCount(1);
            new ArrowBatchRecords(batch, ZoneOffset.UTC, hints).send(sender);
        }
        return sender.records.get(0).getColumn(0);
    }

    @Test
    public void bindsOnlyTheHintedFloat64OrdinalAsJdbcTime() {
        double[] seconds = {3723.0, 3723.125999, -1, 86400, Double.NaN, Double.POSITIVE_INFINITY};
        ArrowBatchRecordsTest.CapturingSender sender = new ArrowBatchRecordsTest.CapturingSender();
        try (RootAllocator allocator = new RootAllocator();
             VectorSchemaRoot batch = VectorSchemaRoot.of(new Float8Vector("same", allocator),
                     new Float8Vector("same", allocator))) {
            batch.allocateNew();
            Float8Vector duration = (Float8Vector) batch.getVector(1);
            for (int i = 0; i < seconds.length; i++) {
                duration.setSafe(i, seconds[i]);
            }
            ((Float8Vector) batch.getVector(0)).setSafe(0, 3723);
            batch.setRowCount(seconds.length + 1);
            new ArrowBatchRecords(batch, ZoneOffset.UTC, Collections.singletonMap(2, DateType.TIME)).send(sender);
        }
        Column ordinaryDouble = sender.records.get(0).getColumn(0);
        assertThrows(DataXException.class, ordinaryDouble::asDate);
        Column clock = sender.records.get(0).getColumn(1);
        assertEquals(3723.0, clock.asDouble(), 0.0);
        assertEquals(LocalTime.of(1, 2, 3), new Time(clock.asDate().getTime()).toLocalTime());
        assertEquals(125, sender.records.get(1).getColumn(1).asDate().getTime() - clock.asDate().getTime());
        for (int i = 2; i < seconds.length; i++) {
            Column duration = sender.records.get(i).getColumn(1);
            assertEquals(seconds[i], duration.asDouble(), 0.0);
            assertThrows(DataXException.class, duration::asDate);
        }
        assertNull(sender.records.get(seconds.length).getColumn(1).asDate());
    }

    @Test
    public void dateHintsAlsoAcceptMatchingNativeFlightTypes() {
        ArrowBatchRecordsTest.CapturingSender sender = new ArrowBatchRecordsTest.CapturingSender();
        try (RootAllocator allocator = new RootAllocator();
             VectorSchemaRoot batch = VectorSchemaRoot.of(new DateDayVector("day", allocator),
                     new TimeStampMicroTZVector("dt", allocator, "UTC"))) {
            batch.allocateNew();
            ((DateDayVector) batch.getVector(0)).setSafe(0, 0);
            ((TimeStampMicroTZVector) batch.getVector(1)).setSafe(0, 100_000L);
            batch.setRowCount(1);
            Map<Integer, DateType> hints = new HashMap<>();
            hints.put(1, DateType.DATE);
            hints.put(2, DateType.DATETIME);
            new ArrowBatchRecords(batch, ZoneOffset.UTC, hints).send(sender);
            assertEquals("1970-01-01", sender.records.get(0).getColumn(0).asString());
            assertEquals(100L, sender.records.get(0).getColumn(1).asDate().getTime());
            assertThrows(IllegalArgumentException.class, () -> new ArrowBatchRecords(batch, ZoneOffset.UTC,
                    Collections.singletonMap(1, DateType.DATETIME)));
        }
    }

    @Test
    public void rejectsIncompatibleTimeHintsEvenOnAnEmptyResult() {
        try (RootAllocator allocator = new RootAllocator();
             VectorSchemaRoot batch = VectorSchemaRoot.of(new VarCharVector("str", allocator))) {
            IllegalArgumentException wrongType = assertThrows(IllegalArgumentException.class,
                    () -> new ArrowBatchRecords(batch, ZoneOffset.UTC, Collections.singletonMap(1, DateType.TIME)));
            assertTrue(wrongType.getMessage().contains("Temporal hint TIME"));
            IllegalArgumentException missingField = assertThrows(IllegalArgumentException.class,
                    () -> new ArrowBatchRecords(batch, ZoneOffset.UTC, Collections.singletonMap(2, DateType.TIME)));
            assertTrue(missingField.getMessage().contains("ordinal 2"));
        }
    }
}
