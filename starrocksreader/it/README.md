从仓库根目录使用 JDK 8 运行跨 writer 回归测试。

```sh
mvn -Pstarrocks-writer-it -pl starrocksreader/it -am test \
    -Dtest=CrossWriterTemporalTest -Dsurefire.failIfNoSpecifiedTests=false
```

同一条 Arrow 记录经 reader 转换后，分别验证 H2 以 SQL 文本读回的落库值、Connector/J 5.1.34 生成的 SQL、MongoDB writer 交给驱动的 BSON 日期，以及 StarRocks CSV 对 1582 年历法切换日期的序列化。测试在本机运行，无需数据库服务。
