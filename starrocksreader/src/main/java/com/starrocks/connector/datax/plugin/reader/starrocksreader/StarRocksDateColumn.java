package com.starrocks.connector.datax.plugin.reader.starrocksreader;

import com.alibaba.datax.common.element.DateColumn;
import com.alibaba.datax.common.exception.CommonErrorCode;
import com.alibaba.datax.common.exception.DataXException;

import java.sql.Types;
import java.time.DateTimeException;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.format.ResolverStyle;
import java.time.temporal.ChronoField;
import java.time.temporal.ChronoUnit;
import java.util.Locale;

final class StarRocksDateColumn extends DateColumn {
    private static final LocalDate GREGORIAN_CUTOVER = LocalDate.of(1582, 10, 15);
    private static final DateTimeFormatter DATETIME = new DateTimeFormatterBuilder()
            .appendPattern("uuuu-MM-dd HH:mm:ss")
            .appendFraction(ChronoField.NANO_OF_SECOND, 0, 6, true)
            .toFormatter(Locale.ROOT);
    private static final DateTimeFormatter SQL_DATE = new DateTimeFormatterBuilder()
            .appendValue(ChronoField.YEAR, 4).appendPattern("-MM-dd")
            .toFormatter(Locale.ROOT).withResolverStyle(ResolverStyle.STRICT);
    private static final DateTimeFormatter SQL_DATETIME = new DateTimeFormatterBuilder()
            .append(SQL_DATE).appendPattern(" HH:mm:ss")
            .optionalStart().appendFraction(ChronoField.NANO_OF_SECOND, 1, 6, true).optionalEnd()
            .toFormatter(Locale.ROOT).withResolverStyle(ResolverStyle.STRICT);

    private final String text;
    private final LocalDateTime wall;

    private StarRocksDateColumn(DateType type, String text, LocalDateTime wall, ZoneId zone) {
        super(wall == null ? null : wall.atZone(zone).withLaterOffsetAtOverlap().toInstant().toEpochMilli());
        setSubType(type);
        this.text = text;
        this.wall = wall;
    }

    static StarRocksDateColumn date(Integer epochDay) {
        if (epochDay == null) {
            return new StarRocksDateColumn(DateType.DATE, null, null, ZoneOffset.UTC);
        }
        LocalDate day = LocalDate.ofEpochDay(epochDay);
        return new StarRocksDateColumn(DateType.DATE, day.toString(), day.atStartOfDay(), ZoneOffset.UTC);
    }

    static StarRocksDateColumn timestamp(Long micros, ZoneId jobZone) {
        if (micros == null) {
            return new StarRocksDateColumn(DateType.DATETIME, null, null, jobZone);
        }
        LocalDateTime wall = LocalDateTime.ofEpochSecond(Math.floorDiv(micros, 1_000_000L),
                (int) Math.floorMod(micros, 1_000_000L) * 1000, ZoneOffset.UTC);
        return new StarRocksDateColumn(DateType.DATETIME, DATETIME.format(wall), wall, jobZone);
    }

    static StarRocksDateColumn fromText(String text, DateType type, ZoneId jobZone) {
        ZoneId zone = type == DateType.DATE ? ZoneOffset.UTC : jobZone;
        if (text == null) {
            return new StarRocksDateColumn(type, null, null, zone);
        }
        try {
            LocalDateTime value = type == DateType.DATE ? LocalDate.parse(text, SQL_DATE).atStartOfDay()
                    : LocalDateTime.parse(text, SQL_DATETIME);
            return new StarRocksDateColumn(type, text, value, zone);
        } catch (DateTimeException e) {
            throw DataXException.asDataXException(CommonErrorCode.CONVERT_NOT_SUPPORT,
                    "Invalid StarRocks " + type + " value: " + text, e);
        }
    }

    @Override
    public String asString() {
        return text;
    }

    @Override
    public LocalDateTime asJdbcCivilTime(int jdbcType) {
        if (wall == null || (jdbcType != Types.DATE && jdbcType != Types.TIMESTAMP)) {
            return null;
        }
        if ((getSubType() == DateType.DATE && jdbcType == Types.DATE) || wall.toLocalDate().isBefore(GREGORIAN_CUTOVER)) {
            return wall.truncatedTo(ChronoUnit.MILLIS);
        }
        // Modern timestamps retain the instant resolved in the DataX job timezone.
        return null;
    }
}
