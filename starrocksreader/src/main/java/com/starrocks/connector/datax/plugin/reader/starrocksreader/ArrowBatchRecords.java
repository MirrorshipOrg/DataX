package com.starrocks.connector.datax.plugin.reader.starrocksreader;

import com.alibaba.datax.common.element.BoolColumn;
import com.alibaba.datax.common.element.BytesColumn;
import com.alibaba.datax.common.element.Column;
import com.alibaba.datax.common.element.DoubleColumn;
import com.alibaba.datax.common.element.LongColumn;
import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.element.StringColumn;
import com.alibaba.datax.common.plugin.RecordSender;
import org.apache.arrow.vector.BaseIntVector;
import org.apache.arrow.vector.BitVector;
import org.apache.arrow.vector.DateDayVector;
import org.apache.arrow.vector.Decimal256Vector;
import org.apache.arrow.vector.DecimalVector;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.Float4Vector;
import org.apache.arrow.vector.Float8Vector;
import org.apache.arrow.vector.TimeStampVector;
import org.apache.arrow.vector.VarBinaryVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.pojo.ArrowType;

import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.temporal.ChronoField;
import java.util.Date;
import java.util.List;
import java.util.Locale;

final class ArrowBatchRecords {
    private static final DateTimeFormatter DATETIME = new DateTimeFormatterBuilder()
            .appendPattern("uuuu-MM-dd HH:mm:ss")
            .appendFraction(ChronoField.NANO_OF_SECOND, 0, 6, true)
            .toFormatter(Locale.ROOT);

    private interface ColumnReader {
        Column read(int row);
    }

    private final VectorSchemaRoot batch;
    private final ColumnReader[] readers;

    ArrowBatchRecords(VectorSchemaRoot batch, ZoneId jobTimeZone) {
        this.batch = batch;
        List<FieldVector> vectors = batch.getFieldVectors();
        readers = new ColumnReader[vectors.size()];
        for (int i = 0; i < readers.length; i++) {
            readers[i] = reader(vectors.get(i), jobTimeZone);
        }
    }

    void send(RecordSender sender) {
        for (int row = 0; row < batch.getRowCount(); row++) {
            Record record = sender.createRecord();
            for (ColumnReader reader : readers) {
                record.addColumn(reader.read(row));
            }
            sender.sendToWriter(record);
        }
    }

    private static ColumnReader reader(FieldVector vector, ZoneId jobTimeZone) {
        if (vector.getField().getDictionary() != null) {
            throw new IllegalArgumentException("Unsupported Arrow dictionary encoding for column '"
                    + vector.getName() + "'. Return an unencoded scalar in the source query.");
        }
        switch (vector.getMinorType()) {
            case NULL:
                return row -> new StringColumn();
            case BIT:
                BitVector bits = (BitVector) vector;
                return row -> new BoolColumn(bits.isNull(row) ? null : bits.get(row) != 0);
            case TINYINT:
            case SMALLINT:
            case INT:
            case BIGINT:
                BaseIntVector ints = (BaseIntVector) vector;
                return row -> new LongColumn(ints.isNull(row) ? null : ints.getValueAsLong(row));
            case FLOAT4:
                Float4Vector floats = (Float4Vector) vector;
                return row -> new DoubleColumn(floats.isNull(row) ? null : Float.toString(floats.get(row)));
            case FLOAT8:
                Float8Vector doubles = (Float8Vector) vector;
                return row -> new DoubleColumn(doubles.isNull(row) ? null : Double.toString(doubles.get(row)));
            case DECIMAL:
                DecimalVector decimals = (DecimalVector) vector;
                return row -> new DoubleColumn(decimals.getObject(row));
            case DECIMAL256:
                Decimal256Vector wideDecimals = (Decimal256Vector) vector;
                return row -> new DoubleColumn(wideDecimals.getObject(row));
            case VARCHAR:
                VarCharVector strings = (VarCharVector) vector;
                return row -> new StringColumn(strings.isNull(row) ? null
                        : new String(strings.get(row), StandardCharsets.UTF_8));
            case VARBINARY:
                VarBinaryVector bytes = (VarBinaryVector) vector;
                return row -> new BytesColumn(bytes.isNull(row) ? null : bytes.get(row));
            case DATEDAY:
                DateDayVector dates = (DateDayVector) vector;
                return row -> new StringColumn(dates.isNull(row) ? null : LocalDate.ofEpochDay(dates.get(row)).toString());
            case TIMESTAMPMICRO:
            case TIMESTAMPMICROTZ:
                String timezone = ((ArrowType.Timestamp) vector.getField().getType()).getTimezone();
                if (timezone != null && !timezone.isEmpty() && !"UTC".equals(timezone)) {
                    throw new IllegalArgumentException("Unsupported timestamp timezone '" + timezone
                            + "' for column '" + vector.getName() + "'. Return a UTC or timezone-free timestamp.");
                }
                TimeStampVector times = (TimeStampVector) vector;
                return row -> times.isNull(row) ? new StringColumn() : new TimestampColumn(times.get(row), jobTimeZone);
            default:
                throw new IllegalArgumentException("Unsupported Arrow type " + vector.getField().getType()
                        + " for column '" + vector.getName() + "'. CAST the column to a supported scalar type"
                        + " or return JSON text in the source query.");
        }
    }

    private static final class TimestampColumn extends StringColumn {
        private final long epochMillis;

        TimestampColumn(long micros, ZoneId jobTimeZone) {
            this(LocalDateTime.ofEpochSecond(Math.floorDiv(micros, 1_000_000L),
                    (int) Math.floorMod(micros, 1_000_000L) * 1000, ZoneOffset.UTC), jobTimeZone);
        }

        private TimestampColumn(LocalDateTime wallClock, ZoneId jobTimeZone) {
            super(DATETIME.format(wallClock));
            // Match DataX's Calendar choice when local time repeats at the end of DST.
            epochMillis = wallClock.atZone(jobTimeZone).withLaterOffsetAtOverlap().toInstant().toEpochMilli();
        }

        @Override
        public Date asDate() {
            return new Date(epochMillis);
        }
    }
}
