package com.starrocks.connector.datax.plugin.reader.starrocksreader;

import com.alibaba.datax.common.element.Column;
import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.plugin.RecordSender;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.BitVector;
import org.apache.arrow.vector.DateDayVector;
import org.apache.arrow.vector.Decimal256Vector;
import org.apache.arrow.vector.DecimalVector;
import org.apache.arrow.vector.Float4Vector;
import org.apache.arrow.vector.Float8Vector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.NullVector;
import org.apache.arrow.vector.SmallIntVector;
import org.apache.arrow.vector.TimeStampMicroTZVector;
import org.apache.arrow.vector.TinyIntVector;
import org.apache.arrow.vector.VarBinaryVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.complex.ListVector;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.DictionaryEncoding;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.junit.Test;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class ArrowBatchRecordsTest {
    @Test
    public void preservesColumnOrderTypesNullsAndValuesAfterTheBatchCloses() {
        CapturingSender sender = new CapturingSender();
        byte[] payload = {0, -1, 42};
        try (RootAllocator allocator = new RootAllocator()) {
            BitVector bool = new BitVector("duplicate", allocator);
            TinyIntVector tiny = new TinyIntVector("duplicate", allocator);
            SmallIntVector small = new SmallIntVector("small", allocator);
            IntVector integer = new IntVector("int", allocator);
            BigIntVector big = new BigIntVector("big", allocator);
            Float4Vector single = new Float4Vector("float", allocator);
            Float8Vector seconds = new Float8Vector("time", allocator);
            VarCharVector utf8 = new VarCharVector("str", allocator);
            VarBinaryVector binary = new VarBinaryVector("bin", allocator);
            try (VectorSchemaRoot batch = VectorSchemaRoot.of(bool, tiny, small, integer, big, single, seconds,
                    utf8, binary, new NullVector("nothing"))) {
                batch.allocateNew();
                bool.setSafe(0, 1);
                tiny.setSafe(0, -128);
                small.setSafe(0, -32768);
                integer.setSafe(0, 37);
                big.setSafe(0, Long.MIN_VALUE);
                single.setSafe(0, 1.25f);
                seconds.setSafe(0, -14400.125);
                utf8.setSafe(0, "数据库".getBytes(StandardCharsets.UTF_8));
                binary.setSafe(0, payload);
                batch.setRowCount(2);
                new ArrowBatchRecords(batch, ZoneOffset.UTC).send(sender);
            }
        }
        assertEquals(2, sender.records.size());
        Record row = sender.records.get(0);
        assertEquals(10, row.getColumnNumber());
        assertEquals(Boolean.TRUE, row.getColumn(0).asBoolean());
        assertEquals(-128L, row.getColumn(1).asLong().longValue());
        assertEquals(-32768L, row.getColumn(2).asLong().longValue());
        assertEquals(37L, row.getColumn(3).asLong().longValue());
        assertEquals(Long.MIN_VALUE, row.getColumn(4).asLong().longValue());
        assertEquals(1.25, row.getColumn(5).asDouble(), 0);
        assertEquals(-14400.125, row.getColumn(6).asDouble(), 0);
        assertEquals("数据库", row.getColumn(7).asString());
        assertArrayEquals(payload, row.getColumn(8).asBytes());
        assertEquals(Column.Type.STRING, row.getColumn(9).getType());
        assertNull(row.getColumn(9).getRawData());
        Record nulls = sender.records.get(1);
        assertEquals(row.getColumnNumber(), nulls.getColumnNumber());
        for (int i = 0; i < nulls.getColumnNumber(); i++) {
            assertNull(nulls.getColumn(i).getRawData());
            assertEquals(row.getColumn(i).getType(), nulls.getColumn(i).getType());
        }
    }

    @Test
    public void preservesDecimal256LargeintAndPreEpochFractionalDateTime() {
        CapturingSender sender = new CapturingSender();
        BigDecimal amount = new BigDecimal("123456789012345678901234567890.12340000");
        BigDecimal largeint = new BigDecimal("-99999999999999999999999999999999999999");
        BigDecimal wide = new BigDecimal("12345678901234567890123456789012345678901234567890.001234560");
        try (RootAllocator allocator = new RootAllocator()) {
            DecimalVector decimal = new DecimalVector("amount", allocator, 38, 8);
            DecimalVector decimalInteger = new DecimalVector("largeint", allocator, 38, 0);
            Decimal256Vector decimal256 = new Decimal256Vector("wide", allocator, 76, 9);
            DateDayVector date = new DateDayVector("date", allocator);
            TimeStampMicroTZVector time = new TimeStampMicroTZVector("dt", allocator, "UTC");
            try (VectorSchemaRoot batch = VectorSchemaRoot.of(decimal, decimalInteger, decimal256, date, time)) {
                batch.allocateNew();
                decimal.setSafe(0, amount);
                decimalInteger.setSafe(0, largeint);
                decimal256.setSafe(0, wide);
                date.setSafe(0, (int) LocalDate.of(1960, 2, 29).toEpochDay());
                time.setSafe(0, -1L);
                time.setSafe(1, 0L);
                batch.setRowCount(3);
                new ArrowBatchRecords(batch, ZoneOffset.UTC).send(sender);
            }
        }
        Record row = sender.records.get(0);
        assertEquals(amount, row.getColumn(0).asBigDecimal());
        assertEquals(largeint.toBigIntegerExact(), row.getColumn(1).asBigInteger());
        assertEquals(wide, row.getColumn(2).asBigDecimal());
        assertEquals("1960-02-29", row.getColumn(3).asString());
        assertEquals("1969-12-31 23:59:59.999999", row.getColumn(4).asString());
        assertEquals("1970-01-01 00:00:00", sender.records.get(1).getColumn(4).asString());
        for (int i = 0; i < row.getColumnNumber(); i++) {
            assertNull(sender.records.get(2).getColumn(i).getRawData());
        }
    }

    @Test
    public void readsSigned128BitBoundaryPayloads() {
        BigInteger min = BigInteger.ONE.shiftLeft(127).negate();
        BigInteger max = BigInteger.ONE.shiftLeft(127).subtract(BigInteger.ONE);
        CapturingSender sender = new CapturingSender();
        try (RootAllocator allocator = new RootAllocator();
             VectorSchemaRoot batch = VectorSchemaRoot.of(new DecimalVector("largeint", allocator, 38, 0))) {
            batch.allocateNew();
            DecimalVector values = (DecimalVector) batch.getVector(0);
            // StarRocks writes the 16-byte integer payload under a Decimal128(38, 0) schema.
            values.setBigEndianSafe(0, min.toByteArray());
            values.setBigEndianSafe(1, max.toByteArray());
            batch.setRowCount(2);
            new ArrowBatchRecords(batch, ZoneOffset.UTC).send(sender);
        }
        assertEquals(min, sender.records.get(0).getColumn(0).asBigInteger());
        assertEquals(max, sender.records.get(1).getColumn(0).asBigInteger());
    }

    @Test
    public void preservesNonFiniteFloatValues() {
        CapturingSender sender = new CapturingSender();
        double[] expected = {Double.NaN, Double.NEGATIVE_INFINITY, Double.POSITIVE_INFINITY};
        try (RootAllocator allocator = new RootAllocator()) {
            Float4Vector singles = new Float4Vector("float", allocator);
            Float8Vector doubles = new Float8Vector("double", allocator);
            try (VectorSchemaRoot batch = VectorSchemaRoot.of(singles, doubles)) {
                batch.allocateNew();
                for (int i = 0; i < expected.length; i++) {
                    singles.setSafe(i, (float) expected[i]);
                    doubles.setSafe(i, expected[i]);
                }
                batch.setRowCount(expected.length);
                new ArrowBatchRecords(batch, ZoneOffset.UTC).send(sender);
            }
        }
        for (int i = 0; i < expected.length; i++) {
            for (int column = 0; column < 2; column++) {
                Column value = sender.records.get(i).getColumn(column);
                assertEquals(Double.toString(expected[i]), value.asString());
                assertEquals(expected[i], value.asDouble(), 0);
            }
        }
    }

    @Test
    public void rejectsUnexpectedDatetimeTimezoneAtSchemaBinding() {
        try (RootAllocator allocator = new RootAllocator();
             VectorSchemaRoot batch = VectorSchemaRoot.of(new TimeStampMicroTZVector("dt", allocator, "Asia/Shanghai"))) {
            IllegalArgumentException failure = org.junit.Assert.assertThrows(IllegalArgumentException.class,
                    () -> new ArrowBatchRecords(batch, ZoneOffset.UTC));
            assertTrue(failure.getMessage(), failure.getMessage().contains("dt"));
            assertTrue(failure.getMessage(), failure.getMessage().contains("Asia/Shanghai"));
        }
    }

    @Test
    public void rejectsDictionaryIndicesBeforeTheyCanBeReadAsIntegers() {
        ArrowType.Int indexType = new ArrowType.Int(32, true);
        FieldType indices = new FieldType(true, indexType, new DictionaryEncoding(1L, false, indexType));
        try (RootAllocator allocator = new RootAllocator();
             VectorSchemaRoot batch = VectorSchemaRoot.of(new IntVector("category", indices, allocator))) {
            IllegalArgumentException failure = org.junit.Assert.assertThrows(IllegalArgumentException.class,
                    () -> new ArrowBatchRecords(batch, ZoneOffset.UTC));
            assertTrue(failure.getMessage(), failure.getMessage().contains("category"));
            assertTrue(failure.getMessage(), failure.getMessage().contains("dictionary"));
        }
    }

    @Test
    public void rejectsComplexSchemaEvenOnAnEmptyBatch() {
        CapturingSender sender = new CapturingSender();
        try (RootAllocator allocator = new RootAllocator();
             VectorSchemaRoot batch = VectorSchemaRoot.of(ListVector.empty("items", allocator))) {
            try {
                new ArrowBatchRecords(batch, ZoneOffset.UTC).send(sender);
                fail("Expected unsupported Arrow type");
            } catch (IllegalArgumentException expected) {
                assertTrue(expected.getMessage(), expected.getMessage().contains("items"));
                assertTrue(expected.getMessage(), expected.getMessage().contains("CAST"));
            }
        }
        assertTrue(sender.records.isEmpty());
    }

    static class CapturingSender implements RecordSender {
        final List<Record> records = new ArrayList<>();

        @Override public Record createRecord() { return new CapturedRecord(); }
        @Override public void sendToWriter(Record record) { records.add(record); }
        @Override public void flush() {}
        @Override public void terminate() {}
        @Override public void shutdown() {}
    }

    private static class CapturedRecord implements Record {
        private final List<Column> columns = new ArrayList<>();

        @Override public void addColumn(Column column) { columns.add(column); }
        @Override public void setColumn(int i, Column column) { columns.set(i, column); }
        @Override public Column getColumn(int i) { return columns.get(i); }
        @Override public int getColumnNumber() { return columns.size(); }
        @Override public int getByteSize() { throw new UnsupportedOperationException(); }
        @Override public int getMemorySize() { throw new UnsupportedOperationException(); }
    }
}
