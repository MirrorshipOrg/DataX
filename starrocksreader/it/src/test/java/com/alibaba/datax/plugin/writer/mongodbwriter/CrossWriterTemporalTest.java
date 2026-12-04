package com.alibaba.datax.plugin.writer.mongodbwriter;

import com.alibaba.datax.common.element.ColumnCast;
import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.common.util.JdbcTemporalBinder;
import com.alibaba.datax.plugin.rdbms.util.DataBaseType;
import com.alibaba.datax.plugin.rdbms.util.DBUtil;
import com.alibaba.datax.plugin.rdbms.writer.CommonRdbmsWriter;
import com.alibaba.fastjson.JSONArray;
import com.mongodb.BasicDBObject;
import com.mongodb.DefaultDBEncoder;
import com.mongodb.client.MongoCollection;
import com.starrocks.connector.datax.plugin.reader.starrocksreader.FlightTemporalRow;
import com.starrocks.connector.datax.plugin.writer.starrockswriter.row.StarRocksCsvSerializer;
import org.bson.BsonType;
import org.bson.RawBsonDocument;
import org.junit.Test;
import org.mockito.ArgumentCaptor;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.time.Instant;
import java.time.ZoneId;
import java.util.Calendar;
import java.util.Collections;
import java.util.List;
import java.util.TimeZone;

import static org.junit.Assert.*;
import static org.mockito.Mockito.*;

public class CrossWriterTemporalTest {
    @Test
    public void bindsTheSameFlightRowToJdbcAndBson() throws Exception {
        TimeZone previous = TimeZone.getDefault();
        try {
            TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
            Configuration config = Configuration.newDefault();
            config.set("common.column.dateFormat", "yyyy-dd-MM");
            config.set("common.column.timeZone", "UTC");
            ColumnCast.bind(config);
            Record row = FlightTemporalRow.read("2024-03-04", "1000-01-01 12:00:00.123456");
            Record missing = FlightTemporalRow.read(null, null);

            try (Connection db = DriverManager.getConnection("jdbc:h2:mem:timestamps;TIME ZONE=UTC");
                 Statement sql = db.createStatement()) {
                sql.execute("CREATE TABLE sink(id INT PRIMARY KEY, plain TIMESTAMP, day_value DATE, stamp TIMESTAMP)");
                try (PreparedStatement insert = db.prepareStatement("INSERT INTO sink(plain, day_value, stamp, id) VALUES(?, ?, ?, ?)")) {
                    JdbcWriter writer = new JdbcWriter(db, "plain, day_value, stamp");
                    writer.insert(insert, row, 1);
                    writer.insert(insert, missing, 2);
                }
                // A JDBC Timestamp round trip can mask a calendar shift. Inspect the SQL values as text.
                try (ResultSet actual = sql.executeQuery("SELECT CAST(plain AS VARCHAR), CAST(day_value AS VARCHAR), " +
                        "CAST(stamp AS VARCHAR) FROM sink ORDER BY id")) {
                    assertTrue(actual.next());
                    assertEquals("2024-04-03 00:00:00", actual.getString(1));
                    assertEquals("2024-03-04", actual.getString(2));
                    assertEquals("1000-01-01 12:00:00.123", actual.getString(3));
                    assertTrue(actual.next());
                    for (int i = 1; i <= 3; i++) {
                        assertNull(actual.getString(i));
                    }
                    assertFalse(actual.next());
                }
            }

            RawBsonDocument bson = toBson(row);
            assertEquals("2024-03-04", bson.getString("plain").getValue());
            assertEquals(Instant.parse("2024-03-04T00:00:00Z").toEpochMilli(), bson.getDateTime("day").getValue());
            assertEquals(Instant.parse("1000-01-01T12:00:00.123Z").toEpochMilli(), bson.getDateTime("stamp").getValue());
            RawBsonDocument nulls = toBson(missing);
            for (String field : new String[]{"plain", "day", "stamp"}) {
                assertEquals(BsonType.NULL, nulls.get(field).getBsonType());
            }
        } finally {
            TimeZone.setDefault(previous);
            Configuration defaults = Configuration.newDefault();
            defaults.set("common.column.dateFormat", "yyyy-MM-dd");
            defaults.set("common.column.timeZone", "GMT+8");
            ColumnCast.bind(defaults);
        }
    }

    @Test
    public void jdbcDateKeepsItsDayAcrossDriverAndJvmTimeZones() throws SQLException {
        assertStoredDates("America/Los_Angeles", "America/Los_Angeles");
        assertStoredDates("Asia/Shanghai", "UTC");
    }

    private static void assertStoredDates(String jvmZone, String databaseZone) throws SQLException {
        TimeZone previous = TimeZone.getDefault();
        try {
            TimeZone.setDefault(TimeZone.getTimeZone(jvmZone));
            Record row = FlightTemporalRow.read("2024-03-04", null);
            try (Connection db = DriverManager.getConnection("jdbc:h2:mem:dates;TIME ZONE=" + databaseZone);
                 Statement sql = db.createStatement()) {
                sql.execute("CREATE TABLE sink(plain VARCHAR, day_value DATE, stamp VARCHAR, id INT)");
                try (PreparedStatement insert = db.prepareStatement("INSERT INTO sink VALUES(?, ?, ?, ?)")) {
                    JdbcWriter writer = new JdbcWriter(db, "plain, day_value, stamp");
                    writer.insert(insert, row, 1);
                    writer.insert(insert, FlightTemporalRow.read("1000-01-01", null), 2);
                }
                try (ResultSet result = sql.executeQuery("SELECT CAST(day_value AS VARCHAR) FROM sink ORDER BY id")) {
                    assertTrue(result.next());
                    assertEquals("2024-03-04", result.getString(1));
                    assertTrue(result.next());
                    assertEquals("1000-01-01", result.getString(1));
                    assertFalse(result.next());
                }
            }
        } finally {
            TimeZone.setDefault(previous);
        }
    }

    @Test
    public void storesCalendarFieldsAcrossJdbcTypesAndTimeZones() throws SQLException {
        assertStoredFields("America/Los_Angeles", "America/Los_Angeles");
        assertStoredFields("Asia/Shanghai", "UTC");
    }

    private static void assertStoredFields(String jvmZone, String sessionZone) throws SQLException {
        TimeZone previous = TimeZone.getDefault();
        try {
            TimeZone.setDefault(TimeZone.getTimeZone(jvmZone));
            ZoneId zone = ZoneId.of(jvmZone);
            try (Connection db = DriverManager.getConnection("jdbc:h2:mem:fields;TIME ZONE=" + sessionZone);
                 Statement sql = db.createStatement()) {
                sql.execute("CREATE TABLE sink(ts TIMESTAMP, d DATE, t TIME(3), id INT)");
                try (PreparedStatement insert = db.prepareStatement("INSERT INTO sink VALUES(?, ?, ?, ?)")) {
                    JdbcWriter writer = new JdbcWriter(db, "ts, d, t");
                    writer.insert(insert, FlightTemporalRow.nativeRow(zone, 3723.125999), 1);
                    writer.insert(insert, FlightTemporalRow.nativeRow(zone, null), 2);
                    assertThrows(SQLException.class, () -> writer.insert(insert, FlightTemporalRow.nativeRow(zone, 86400.0), 3));
                }
                try (ResultSet rs = sql.executeQuery("SELECT CAST(ts AS VARCHAR), CAST(d AS VARCHAR), " +
                        "CAST(t AS VARCHAR) FROM sink ORDER BY id")) {
                    assertTrue(rs.next());
                    assertEquals("2024-03-04 00:00:00", rs.getString(1));
                    assertEquals("2024-03-04", rs.getString(2));
                    assertEquals("01:02:03.125", rs.getString(3));
                    assertTrue(rs.next());
                    assertNull(rs.getString(3));
                    assertFalse(rs.next());
                }
            }
        } finally {
            TimeZone.setDefault(previous);
        }
    }

    @Test
    public void jdbc40BindsTypedParametersWithExplicitCalendar() throws SQLException {
        PreparedStatement insert = mock(PreparedStatement.class);
        Connection db = mock(Connection.class);
        DatabaseMetaData metadata = mock(DatabaseMetaData.class);
        when(insert.getConnection()).thenReturn(db);
        when(db.getMetaData()).thenReturn(metadata);
        when(metadata.getDriverName()).thenReturn("Microsoft JDBC Driver 4.0 for SQL Server");
        when(metadata.getJDBCMajorVersion()).thenReturn(4);
        when(metadata.getJDBCMinorVersion()).thenReturn(0);
        Record row = FlightTemporalRow.nativeRow(ZoneId.of("Asia/Shanghai"), 3723.125);
        assertTrue(JdbcTemporalBinder.bind(insert, 1, Types.DATE, row.getColumn(0)));
        assertTrue(JdbcTemporalBinder.bind(insert, 2, Types.TIMESTAMP, row.getColumn(0)));
        assertTrue(JdbcTemporalBinder.bind(insert, 3, Types.TIME, row.getColumn(2)));
        assertFalse(JdbcTemporalBinder.bind(insert, 4, Types.TIMESTAMP, row.getColumn(1)));
        long midnight = Instant.parse("2024-03-04T00:00:00Z").toEpochMilli();
        ArgumentCaptor<Calendar> calendar = ArgumentCaptor.forClass(Calendar.class);
        verify(insert).setDate(eq(1), eq(new java.sql.Date(midnight)), calendar.capture());
        verify(insert).setTimestamp(eq(2), eq(new java.sql.Timestamp(midnight)), calendar.capture());
        verify(insert).setTime(eq(3), eq(new java.sql.Time(3723125L)), calendar.capture());
        for (Calendar cal : calendar.getAllValues()) {
            assertEquals(0, cal.getTimeZone().getRawOffset());
        }
        Record gap = FlightTemporalRow.read("1582-10-10", null);
        assertThrows(SQLException.class, () -> JdbcTemporalBinder.bind(insert, 1, Types.DATE, gap.getColumn(1)));
    }

    @Test
    public void connectorJ51BindsCalendarFieldsAsSqlText() throws SQLException {
        com.mysql.jdbc.MySQLConnection connection = mock(com.mysql.jdbc.MySQLConnection.class);
        DatabaseMetaData metadata = mock(DatabaseMetaData.class);
        when(metadata.getIdentifierQuoteString()).thenReturn("`");
        when(connection.getMetaData()).thenReturn(metadata);
        when(connection.getConnectionMutex()).thenReturn(connection);
        when(connection.getEncoding()).thenReturn("UTF-8");
        when(connection.getUseLegacyDatetimeCode()).thenReturn(true);
        Record row = FlightTemporalRow.read("1582-10-10", "1000-01-01 12:00:00.123456");
        Record nativeRow = FlightTemporalRow.nativeRow(ZoneId.of("Asia/Shanghai"), 3723.125999);
        com.mysql.jdbc.PreparedStatement insert = new com.mysql.jdbc.PreparedStatement(connection,
                "INSERT INTO sink VALUES (?, ?, ?, ?)", "test");
        assertTrue(JdbcTemporalBinder.bind(insert, 1, Types.DATE, row.getColumn(1)));
        assertTrue(JdbcTemporalBinder.bind(insert, 2, Types.TIMESTAMP, row.getColumn(2)));
        assertTrue(JdbcTemporalBinder.bind(insert, 3, Types.TIMESTAMP, nativeRow.getColumn(0)));
        assertTrue(JdbcTemporalBinder.bind(insert, 4, Types.TIME, nativeRow.getColumn(2)));
        assertEquals("INSERT INTO sink VALUES ('1582-10-10', '1000-01-01 12:00:00.123', " +
                "'2024-03-04 00:00:00', '01:02:03.125')", insert.asSql());
    }

    @Test
    public void csvPreservesDatesInsideTheGregorianCutoverGap() {
        Record row = FlightTemporalRow.read("1582-10-10", "1582-10-10 14:12:13.100000");
        assertEquals("1582-10-10|1582-10-10|1582-10-10 14:12:13.100000",
                new StarRocksCsvSerializer("|").serialize(row));
    }

    private static class JdbcWriter extends CommonRdbmsWriter.Task {
        JdbcWriter(Connection db, String projection) {
            super(DataBaseType.RDBMS);
            resultSetMetaData = DBUtil.getColumnMetaData(db, "sink", projection);
            columnNumber = resultSetMetaData.getMiddle().size();
            assertEquals(Types.DATE, resultSetMetaData.getMiddle().get(1).intValue());
        }

        void insert(PreparedStatement insert, Record row, int id) throws SQLException {
            fillPreparedStatement(insert, row);
            insert.setInt(4, id);
            assertEquals(1, insert.executeUpdate());
        }
    }

    @SuppressWarnings("unchecked")
    private static RawBsonDocument toBson(Record row) {
        MongoCollection<BasicDBObject> collection = mock(MongoCollection.class);
        JSONArray columns = JSONArray.parseArray("[{\"name\":\"plain\",\"type\":\"date\"},"
                + "{\"name\":\"day\",\"type\":\"date\"},{\"name\":\"stamp\",\"type\":\"date\"}]");
        new MongoDBWriter.Task().doBatchInsert(collection, Collections.singletonList(row), columns);
        ArgumentCaptor<List> batch = ArgumentCaptor.forClass(List.class);
        verify(collection).insertMany(batch.capture());
        assertEquals(1, batch.getValue().size());
        BasicDBObject document = (BasicDBObject) batch.getValue().get(0);
        return new RawBsonDocument(new DefaultDBEncoder().encode(document));
    }
}
