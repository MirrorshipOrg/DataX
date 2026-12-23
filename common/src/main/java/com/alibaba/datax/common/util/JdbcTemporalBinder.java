package com.alibaba.datax.common.util;

import com.alibaba.datax.common.element.Column;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.Types;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.temporal.ChronoField;
import java.util.Calendar;
import java.util.GregorianCalendar;
import java.util.Locale;
import java.util.TimeZone;

public final class JdbcTemporalBinder {
    private static final LocalDate CUTOVER = LocalDate.of(1582, 10, 15);
    private static final LocalDate GAP_START = LocalDate.of(1582, 10, 5);
    private static final DateTimeFormatter SQL_TIME = new DateTimeFormatterBuilder()
            .appendPattern("HH:mm:ss").appendFraction(ChronoField.NANO_OF_SECOND, 0, 3, true)
            .toFormatter(Locale.ROOT);
    private static final DateTimeFormatter SQL_TIMESTAMP = new DateTimeFormatterBuilder()
            .appendPattern("uuuu-MM-dd ").append(SQL_TIME).toFormatter(Locale.ROOT);

    private JdbcTemporalBinder() {
    }

    /** Returns true if the column supplied calendar fields and this method bound the parameter. */
    public static boolean bind(PreparedStatement statement, int index, int type, Column column) throws SQLException {
        LocalDateTime wall = column.asJdbcCivilTime(type);
        if (wall == null) {
            return false;
        }
        String cls = statement.getClass().getName();
        boolean mysql = cls.startsWith("com.mysql.jdbc.") || cls.startsWith("com.mysql.cj.jdbc.");
        DatabaseMetaData metadata = null;
        if (!mysql) {
            // A connection pool may wrap the driver's statement.
            Connection connection = statement.getConnection();
            metadata = connection == null ? null : connection.getMetaData();
        }
        String driver = metadata == null ? cls : metadata.getDriverName();
        LocalDate day = wall.toLocalDate();
        if (mysql || (driver != null && driver.startsWith("MySQL"))) {
            // Connector/J 5.1 reinterprets typed strings using its hybrid GregorianCalendar.
            DateTimeFormatter format = type == Types.TIME ? SQL_TIME : SQL_TIMESTAMP;
            statement.setString(index, type == Types.DATE ? day.toString() : format.format(wall));
            return true;
        }
        boolean inGap = type != Types.TIME && !day.isBefore(GAP_START) && day.isBefore(CUTOVER);
        if ((!inGap || (driver != null && driver.startsWith("H2"))) && supportsJavaTime(metadata)) {
            Object value = type == Types.DATE ? day : type == Types.TIME ? wall.toLocalTime() : wall;
            try {
                statement.setObject(index, value, type);
                return true;
            } catch (SQLFeatureNotSupportedException ignored) {
                // Some drivers implement only a subset of JDBC 4.2 temporal conversions.
            }
        }
        if (inGap) {
            throw new SQLException("Cannot safely bind a Gregorian cutover date using " + driver + ": " + day);
        }
        bindLegacy(statement, index, type, wall);
        return true;
    }

    private static boolean supportsJavaTime(DatabaseMetaData metadata) throws SQLException {
        if (metadata == null) {
            return false;
        }
        try {
            int major = metadata.getJDBCMajorVersion();
            return major > 4 || (major == 4 && metadata.getJDBCMinorVersion() >= 2);
        } catch (SQLFeatureNotSupportedException e) {
            return false;
        }
    }

    private static void bindLegacy(PreparedStatement statement, int index, int type, LocalDateTime wall)
            throws SQLException {
        // Construct and bind with the same calendar so neither JVM nor session offsets move the fields.
        Calendar utc = new GregorianCalendar(TimeZone.getTimeZone("UTC"), Locale.ROOT);
        long millis = wall.toLocalTime().toNanoOfDay() / 1_000_000L;
        if (type == Types.TIME) {
            statement.setTime(index, new java.sql.Time(millis), utc);
            return;
        }
        utc.clear();
        utc.set(wall.getYear(), wall.getMonthValue() - 1, wall.getDayOfMonth());
        if (type == Types.DATE) {
            statement.setDate(index, new java.sql.Date(utc.getTimeInMillis()), utc);
        } else {
            statement.setTimestamp(index, new java.sql.Timestamp(utc.getTimeInMillis() + millis), utc);
        }
    }
}
