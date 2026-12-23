package com.starrocks.connector.datax.plugin.reader.starrocksreader;

import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.plugin.RecordSender;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.core.transport.record.DefaultRecord;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.DateDayVector;
import org.apache.arrow.vector.Float8Vector;
import org.apache.arrow.vector.TimeStampMicroVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;

import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.time.ZoneId;
import java.time.ZoneOffset;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public final class FlightTemporalRow {
    private FlightTemporalRow() {}

    public static Record read(String day, String timestamp) {
        try (RootAllocator allocator = new RootAllocator();
             VectorSchemaRoot batch = VectorSchemaRoot.of(new VarCharVector("plain", allocator),
                     new VarCharVector("day", allocator), new VarCharVector("stamp", allocator))) {
            batch.allocateNew();
            String[] values = {day, day, timestamp};
            for (int i = 0; i < values.length; i++) {
                if (values[i] != null) {
                    ((VarCharVector) batch.getVector(i)).setSafe(0, values[i].getBytes(StandardCharsets.UTF_8));
                }
            }
            batch.setRowCount(1);
            StarRocksReader.Options options = new StarRocksReader.Options(
                    Configuration.from("{\"temporalColumns\":{\"2\":\"DATE\",\"3\":\"DATETIME\"}}"));
            return convert(batch, ZoneOffset.UTC, options);
        }
    }

    public static Record nativeRow(ZoneId jobZone, Double seconds) {
        try (RootAllocator allocator = new RootAllocator();
             VectorSchemaRoot batch = VectorSchemaRoot.of(new DateDayVector("day", allocator),
                     new TimeStampMicroVector("dt", allocator), new Float8Vector("clock", allocator))) {
            batch.allocateNew();
            LocalDate day = LocalDate.of(2024, 3, 4);
            ((DateDayVector) batch.getVector(0)).setSafe(0, (int) day.toEpochDay());
            ((TimeStampMicroVector) batch.getVector(1)).setSafe(0,
                    day.atTime(1, 2, 3).toEpochSecond(ZoneOffset.UTC) * 1_000_000L);
            if (seconds != null) {
                ((Float8Vector) batch.getVector(2)).setSafe(0, seconds);
            }
            batch.setRowCount(1);
            return convert(batch, jobZone, new StarRocksReader.Options(Configuration.from("{\"timeColumns\":[3]}")));
        }
    }

    private static Record convert(VectorSchemaRoot batch, ZoneId jobZone, StarRocksReader.Options options) {
        Record row = new DefaultRecord();
        RecordSender sender = mock(RecordSender.class);
        when(sender.createRecord()).thenReturn(row);
        new ArrowBatchRecords(batch, jobZone, options.temporalColumns).send(sender);
        verify(sender).sendToWriter(row);
        return row;
    }
}
