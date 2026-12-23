package com.starrocks.connector.datax.plugin.reader.starrocksreader;

import com.alibaba.datax.common.element.BoolColumn;
import com.alibaba.datax.common.element.BytesColumn;
import com.alibaba.datax.common.element.Column;
import com.alibaba.datax.common.element.DateColumn.DateType;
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
import java.time.ZoneId;
import java.util.Collections;
import java.util.List;
import java.util.Map;

final class ArrowBatchRecords {
    private interface ColumnReader {
        Column read(int row);
    }

    private final VectorSchemaRoot batch;
    private final ColumnReader[] readers;

    ArrowBatchRecords(VectorSchemaRoot batch, ZoneId jobTimeZone) {
        this(batch, jobTimeZone, Collections.<Integer, DateType>emptyMap());
    }

    ArrowBatchRecords(VectorSchemaRoot batch, ZoneId jobTimeZone, Map<Integer, DateType> temporalColumns) {
        this.batch = batch;
        List<FieldVector> vectors = batch.getFieldVectors();
        for (int ordinal : temporalColumns.keySet()) {
            if (ordinal < 1 || ordinal > vectors.size()) {
                throw new IllegalArgumentException("Temporal column ordinal " + ordinal + " is outside the "
                        + vectors.size() + "-column projection");
            }
        }
        readers = new ColumnReader[vectors.size()];
        for (int i = 0; i < readers.length; i++) {
            readers[i] = reader(vectors.get(i), jobTimeZone, temporalColumns.get(i + 1));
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

    private static ColumnReader reader(FieldVector vector, ZoneId jobTimeZone, DateType hint) {
        if (vector.getField().getDictionary() != null) {
            throw new IllegalArgumentException("Unsupported Arrow dictionary encoding for column '"
                    + vector.getName() + "'. Return an unencoded scalar in the source query.");
        }
        if (hint != null) {
            checkTemporalType(vector, hint);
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
                if (hint == DateType.TIME) {
                    return row -> new StarRocksTimeColumn(doubles.isNull(row) ? null : Double.toString(doubles.get(row)));
                }
                return row -> new DoubleColumn(doubles.isNull(row) ? null : Double.toString(doubles.get(row)));
            case DECIMAL:
                DecimalVector decimals = (DecimalVector) vector;
                return row -> new DoubleColumn(decimals.getObject(row));
            case DECIMAL256:
                Decimal256Vector wideDecimals = (Decimal256Vector) vector;
                return row -> new DoubleColumn(wideDecimals.getObject(row));
            case VARCHAR:
                VarCharVector strings = (VarCharVector) vector;
                if (hint != null) {
                    return row -> StarRocksDateColumn.fromText(utf8(strings, row), hint, jobTimeZone);
                }
                return row -> new StringColumn(utf8(strings, row));
            case VARBINARY:
                VarBinaryVector bytes = (VarBinaryVector) vector;
                return row -> new BytesColumn(bytes.isNull(row) ? null : bytes.get(row));
            case DATEDAY:
                DateDayVector dates = (DateDayVector) vector;
                return row -> StarRocksDateColumn.date(dates.isNull(row) ? null : dates.get(row));
            case TIMESTAMPMICRO:
            case TIMESTAMPMICROTZ:
                String timezone = ((ArrowType.Timestamp) vector.getField().getType()).getTimezone();
                if (timezone != null && !timezone.isEmpty() && !"UTC".equals(timezone)) {
                    throw new IllegalArgumentException("Unsupported timestamp timezone '" + timezone
                            + "' for column '" + vector.getName() + "'. Return a UTC or timezone-free timestamp.");
                }
                TimeStampVector times = (TimeStampVector) vector;
                return row -> StarRocksDateColumn.timestamp(times.isNull(row) ? null : times.get(row), jobTimeZone);
            default:
                throw new IllegalArgumentException("Unsupported Arrow type " + vector.getField().getType()
                        + " for column '" + vector.getName() + "'. CAST the column to a supported scalar type"
                        + " or return JSON text in the source query.");
        }
    }

    private static String utf8(VarCharVector vector, int row) {
        return vector.isNull(row) ? null : new String(vector.get(row), StandardCharsets.UTF_8);
    }

    private static void checkTemporalType(FieldVector vector, DateType hint) {
        switch (hint) {
            case TIME:
                if (vector instanceof Float8Vector) {
                    return;
                }
                break;
            case DATE:
                if (vector instanceof VarCharVector || vector instanceof DateDayVector) {
                    return;
                }
                break;
            case DATETIME:
                if (vector instanceof VarCharVector || vector instanceof TimeStampVector) {
                    return;
                }
                break;
            default:
                throw new AssertionError(hint);
        }
        throw new IllegalArgumentException("Temporal hint " + hint + " is incompatible with column '"
                + vector.getName() + "' of Arrow type " + vector.getField().getType());
    }
}
