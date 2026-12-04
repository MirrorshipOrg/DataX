package com.starrocks.connector.datax.plugin.reader.starrocksreader;

import com.alibaba.datax.common.element.DoubleColumn;
import com.alibaba.datax.common.exception.CommonErrorCode;
import com.alibaba.datax.common.exception.DataXException;

import java.math.BigDecimal;
import java.sql.Time;
import java.time.LocalTime;
import java.util.Date;

/** Retains the Flight TIME value in seconds; JDBC TIME can only represent a time of day. */
final class StarRocksTimeColumn extends DoubleColumn {
    private static final BigDecimal SECONDS_PER_DAY = BigDecimal.valueOf(86_400);

    StarRocksTimeColumn(String seconds) {
        super(seconds);
    }

    @Override
    public Date asDate() {
        BigDecimal seconds = asBigDecimal();
        if (seconds == null) {
            return null;
        }
        if (seconds.signum() < 0 || seconds.compareTo(SECONDS_PER_DAY) >= 0) {
            throw DataXException.asDataXException(CommonErrorCode.CONVERT_NOT_SUPPORT,
                    "JDBC TIME requires seconds in [0, 86400); use a numeric or text destination for durations");
        }
        long millis = seconds.movePointRight(3).longValue();
        LocalTime clock = LocalTime.ofSecondOfDay(millis / 1000);
        // CommonRdbmsWriter calls setTime without a Calendar, using the JDBC JVM's local clock.
        Time time = Time.valueOf(clock);
        if (!time.toLocalTime().equals(clock)) {
            throw DataXException.asDataXException(CommonErrorCode.CONVERT_NOT_SUPPORT,
                    "JDBC TIME cannot represent this clock time in the JVM timezone");
        }
        return new Date(time.getTime() + millis % 1000);
    }
}
