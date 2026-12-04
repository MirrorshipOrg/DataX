package com.alibaba.datax.common.util;

import com.alibaba.datax.common.element.Column;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Types;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.temporal.ChronoField;
import java.util.Locale;

public final class JdbcTemporalBinder {
    private static final LocalDate CUTOVER = LocalDate.of(1582, 10, 15);
    private static final LocalDate GAP_START = LocalDate.of(1582, 10, 5);
    private static final DateTimeFormatter SQL_TIMESTAMP = new DateTimeFormatterBuilder()
            .appendPattern("uuuu-MM-dd HH:mm:ss").appendFraction(ChronoField.NANO_OF_SECOND, 0, 3, true)
            .toFormatter(Locale.ROOT);

    private JdbcTemporalBinder() {
    }

    /** Returns true if the column supplied calendar fields and this method bound the parameter. */
    public static boolean bind(PreparedStatement statement, int index, int type, Column column) throws SQLException {
        LocalDateTime wall = column.asJdbcCivilTime(type);
        if (wall == null) {
            return false;
        }
        LocalDate day = wall.toLocalDate();
        String driver = driverName(statement);
        if (driver.startsWith("MySQL")) {
            // Connector/J 5.1 reinterprets typed strings using its hybrid GregorianCalendar.
            statement.setString(index, type == Types.DATE ? day.toString() : SQL_TIMESTAMP.format(wall));
        } else {
            if (!day.isBefore(GAP_START) && day.isBefore(CUTOVER) && !driver.startsWith("H2")) {
                throw new SQLException("Cannot safely bind a Gregorian cutover date using " + driver + ": " + day);
            }
            // JDBC 4.2 binds the civil fields directly without java.sql.Date/Timestamp epoch arithmetic.
            statement.setObject(index, type == Types.DATE ? day : wall, type);
        }
        return true;
    }

    private static String driverName(PreparedStatement statement) throws SQLException {
        String cls = statement.getClass().getName();
        if (cls.startsWith("com.mysql.jdbc.") || cls.startsWith("com.mysql.cj.jdbc.")) {
            return "MySQL";
        }
        if (cls.startsWith("org.h2.jdbc.")) {
            return "H2";
        }
        // A pool may wrap the statement; the underlying driver's metadata is still available.
        Connection connection = statement.getConnection();
        DatabaseMetaData metadata = connection == null ? null : connection.getMetaData();
        String name = metadata == null ? null : metadata.getDriverName();
        return name == null ? "unknown JDBC driver" : name;
    }
}
