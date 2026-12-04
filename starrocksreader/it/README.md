从仓库根目录使用 JDK 8 运行跨 writer 回归测试。

```sh
mvn -Pstarrocks-writer-it -pl starrocksreader/it -am test \
    -Dtest=CrossWriterTemporalTest -Dsurefire.failIfNoSpecifiedTests=false
```

测试在本机运行，无需外部数据库。H2 用 SQL 文本读回实际写入值，覆盖不同时区下的 `DATE`、`TIMESTAMP` 互转和 `TIME`。此外还会检查模拟 JDBC 4.0 驱动收到的参数、Connector/J 5.1.34 生成的 SQL、MongoDB 驱动编码的 BSON 日期和普通字符串，以及 StarRocks CSV 对 1582 年历法切换日期的序列化。
