package com.starrocks.connector.datax.plugin.reader.starrocksreader;

import com.alibaba.datax.common.element.DoubleColumn;
import com.alibaba.datax.common.exception.CommonErrorCode;
import com.alibaba.datax.common.exception.DataXException;

import java.math.BigDecimal;
import java.sql.Time;
import java.sql.Types;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.Date;

/** Retains the Flight TIME value in seconds; JDBC TIME can only represent a time of day. */
final class StarRocksTimeColumn extends DoubleColumn {
    private static final BigDecimal SECONDS_PER_DAY = BigDecimal.valueOf(86_400);

    StarRocksTimeColumn(String seconds) {
        super(seconds);
    }

    private LocalTime clockTime() {
        BigDecimal seconds = asBigDecimal();
        if (seconds == null) {
            return null;
        }
        if (seconds.signum() < 0 || seconds.compareTo(SECONDS_PER_DAY) >= 0) {
            throw DataXException.asDataXException(CommonErrorCode.CONVERT_NOT_SUPPORT,
                    "JDBC TIME requires seconds in [0, 86400); use a numeric or text destination for durations");
        }
        long millis = seconds.movePointRight(3).longValue();
        return LocalTime.ofNanoOfDay(millis * 1_000_000L);
    }

    @Override
    public LocalDateTime asJdbcCivilTime(int jdbcType) {
        if (jdbcType != Types.TIME) {
            return null;
        }
        LocalTime clock = clockTime();
        return clock == null ? null : clock.atDate(LocalDate.ofEpochDay(0));
    }

    @Override
    public Date asDate() {
        // Older DataX writers call setTime without a Calendar and expect a JVM-local clock.
        LocalTime clock = clockTime();
        if (clock == null) {
            return null;
        }
        Time time = Time.valueOf(clock);
        if (!time.toLocalTime().equals(clock.withNano(0))) {
            throw DataXException.asDataXException(CommonErrorCode.CONVERT_NOT_SUPPORT,
                    "JDBC TIME cannot represent this clock time in the JVM timezone");
        }
        return new Date(time.getTime() + clock.getNano() / 1_000_000);
    }
}
