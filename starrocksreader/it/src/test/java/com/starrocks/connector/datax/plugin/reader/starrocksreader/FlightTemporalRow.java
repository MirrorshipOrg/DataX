package com.starrocks.connector.datax.plugin.reader.starrocksreader;

import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.plugin.RecordSender;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.core.transport.record.DefaultRecord;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;

import java.nio.charset.StandardCharsets;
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
            Record row = new DefaultRecord();
            RecordSender sender = mock(RecordSender.class);
            when(sender.createRecord()).thenReturn(row);
            new ArrowBatchRecords(batch, ZoneOffset.UTC, options.temporalColumns).send(sender);
            verify(sender).sendToWriter(row);
            return row;
        }
    }
}
