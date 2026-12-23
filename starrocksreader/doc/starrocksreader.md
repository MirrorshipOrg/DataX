# StarRocks Arrow Flight SQL Reader

`starrocksreader` 在 StarRocks 执行查询，按 Arrow 批次取数，再按 SELECT 列顺序逐行发送 DataX Record。可以与标准 DataX writer 搭配使用。

## 安装和运行

1. 使用支持 Arrow Flight SQL 的 StarRocks（3.5.1 起），在 FE、BE/CN 上开启相应服务。作业连接 FE 的 `arrow_flight_port`。直连模式下，DataX 主机也需要能访问 FE 返回的 BE/CN 地址和 Flight 端口。启用 FE 代理时，使用集群对外公布的 Flight 地址。[StarRocks 配置说明](https://docs.starrocks.io/docs/unloading/arrow_flight/)
2. 在本仓库运行 `./build.sh starrocksreader`。将生成的 `starrocksreader.tar.gz` 解压到 DataX 安装目录的 `plugin/reader/` 下。阿里上游的 JDBC reader 也使用 `starrocksreader` 这个名字，部署时请选择独立的 DataX 安装目录，或先移走旧插件目录，避免混用两个实现的 JAR。
3. 复制 [job.json](job.json)，按实际集群修改连接地址、账号、密码和查询。示例用 `streamwriter` 打印结果。

如果 TLS 在负载均衡器终止，请让 FE 代理公布 DataX 可达的 TLS 地址。例如，服务端可将 `arrow_flight_proxy` 配置为 `grpcs://flight.example.com:443`，对应的 reader 参数 `flightUri` 为 `grpc+tls://flight.example.com:443`。

FE 可能返回多个取数地址。DataX 会跳过不符合 TLS 要求的地址；如果能确认本机在发出 DoGet 前建连失败（例如 TCP 连接被拒绝），还可以尝试下一个地址或原 FE。仅能由 BE 处理的 ticket 仍需要从 DataX 直连相应的 BE。

DoGet 一旦可能送达，服务端就可能已经从结果队列中取走数据，即使 DataX 还没收到第一行。遇到首批超时或远端返回 `UNAVAILABLE` 等可重试状态时，只有 endpoint 明确提供尚未到期的 `expiration_time`，且当前 ticket 尚未输出任何行，reader 才会重读。缺少重放保证时，作业会报错。通过负载均衡器、代理或 SSH 隧道访问时，应让 FE 公布一个认证和取数均可用的地址。首批生成较慢的查询可调大 `firstBatchTimeoutSeconds`。

```bash
tar -xzf starrocksreader.tar.gz -C "$DATAX_HOME/plugin/reader"
python "$DATAX_HOME/bin/datax.py" job.json
```

JDK 8 可直接运行。在支持较新 JDK 的 DataX 启动环境中，JDK 9 及以上需向 JVM 传入 `--add-opens=java.base/java.nio=ALL-UNNAMED`，供 Arrow 访问堆外内存。

gRPC 的 HTTP/2 帧日志会在 DEBUG 级别记录认证头和查询数据。将独立插件安装到已有 DataX 时，请在该安装的 `conf/logback.xml` 的 `<configuration>` 中加入下面的配置。这样作业开启全局 DEBUG 时，其他组件仍可输出调试日志，gRPC 帧日志保持关闭。本仓库提供的配置已包含此项。

```xml
<logger name="io.grpc.netty" level="INFO" />
```

某些旧版 DataX 的 Engine、JobContainer、TaskGroupContainer 和 JDBC writer 会在 DEBUG 中打印含密码的配置。单独安装 reader 不会更新这些组件。排查这类安装时，保持全局 INFO，只为需要诊断的插件类开启 DEBUG。

## Reader 参数

| 参数 | 含义 |
| --- | --- |
| `flightUri` | 必填，格式为 `grpc+tcp://host:port` 或 `grpc+tls://host:port`。TCP 使用明文传输。TLS 入口需要提供客户端信任且与主机名匹配的证书。 |
| `username`、`password` | StarRocks 用户和密码。用户名必填，密码默认空字符串。 |
| `querySql` | 必填，非空 SQL 字符串数组。使用有读取权限的账户，在 SQL 中明确指定库、表、列和过滤条件。跨 catalog 查询可以使用 `catalog.db.table`。需要语句级变量时，可在 SELECT 后加 `/*+ SET_VAR(...) */` 提示。 |
| `maxMemoryBytes` | 单个 task 的 Arrow allocator 内存上限，默认 268435456 字节（256 MiB）。并行 task 各有自己的上限，JVM 堆和网络缓冲另计。 |
| `authTimeoutSeconds` | 连接 FE 后完成 Flight 握手和认证的 RPC 时限，正整数，默认 15 秒。作业预检和各读取任务均使用此值。 |
| `flightInfoTimeoutSeconds` | 每条 SQL 从提交到取得 FlightInfo 的 RPC 时限，正整数，默认 300 秒。规划或启动较慢的查询可以单独调大。 |
| `firstBatchTimeoutSeconds` | 每次 DoGet 等待首个非空批次或空结果正常结束的秒数，正整数，默认 60。收到首批后，后续批次不受此超时限制。 |
| `closeSessionTimeoutMillis` | 发送 CloseSession 后等待 FE 响应的时限，正整数，默认 250 毫秒。部分旧版 FE 会释放会话但不结束响应；此时等待到期后继续收尾。 |
| `temporalColumns` | 按 SELECT 列序号指定逻辑类型，用于旧版 StarRocks 的 Utf8 DATE/DATETIME 和 Float64 TIME。序号从 1 开始。例如 `{"2":"DATE","3":"DATETIME","4":"TIME"}`。原生 Date32 和微秒 Timestamp 自动识别。多条 SQL 共用此映射；每条 SQL 的对应位置都必须存在且类型匹配。 |
| `timeColumns` | 指定 TIME 列的简写，例如 `[4]`。同一列只能在两个参数之一声明。 |

正常作业在 writer 执行 `preSql` 前先连接 FE 并认证。预检不执行业务 SQL。认证通过后若查询、取数或写入失败，已执行的目标端 `preSql` 不会由 reader 回滚。

每条 SQL 对应一个 task，按顺序消费该查询返回的各个 endpoint。单条 SQL 配置多个 channel 仍只生成一个 task。要并行扫描同一张表，可配置多条范围互斥且覆盖所需数据的 SQL，并提高 `job.setting.speed.channel`。每条 SQL 独立执行，并发更新时各查询可能读到不同版本。多 task 之间没有全局行序保证。

## 类型转换

| StarRocks 返回的 Arrow 类型 | DataX 列 |
| --- | --- |
| Boolean、带符号整数 | BoolColumn、LongColumn |
| Float、Double、Decimal128/256 | DoubleColumn。十进制定点数通过 BigDecimal 转换，保留原始精度和 scale。以 Decimal 编码的 LARGEINT 同样按定点数处理。 |
| Utf8、Binary | StringColumn、BytesColumn。JSON 文本保持原值。 |
| Date32、Timestamp（微秒） | DateColumn。JDBC writer 可按日期类型绑定，MongoDB writer 的 `type=date` 写入 BSON 日期。调用 `asString()` 仍得到 SQL 日期或日期时间文本，保留微秒。支持无时区和 UTC 的微秒时间戳。 |
| Null | 空值。支持类型中的空值保留为对应 DataX 类型的 null。 |

MongoDB writer 把原生日期和显式标注的日期列写入 `type=date` 字段时，会保存为 BSON 日期。普通字符串保留原文，即使目标字段配置为 `date`。如果旧版 StarRocks 以 Utf8 返回日期或时间戳，请用 `temporalColumns` 声明 `DATE` 或 `DATETIME`。要保留日期的文本形式和微秒精度，可在本仓库的 MongoDB writer 中使用 `type=string`；使用旧 writer 时也可在源 SQL 中将该列转换为 VARCHAR。

`DATE` 的毫秒值对应源日期的 UTC 零点。对于 `DATETIME`，`asDate()`、`asLong()` 和 BSON 日期按 `common.column.timeZone` 将源墙钟时间换算为 Unix 毫秒。

本仓库的 JDBC writer 按以下规则处理日期和时间。

- `DATE` 写入 JDBC `DATE` 时保留年月日，写入 `TIMESTAMP` 时使用当天零点。`DATETIME` 写入 `DATE` 时取源值的年月日。
- 标注为 `TIME` 的 Float64 列写入 JDBC `TIME` 时保留时分秒，最多保留毫秒。
- 1582-10-15 之前的 `DATETIME` 按源年月日和时分秒绑定，保留到毫秒。历法切换期间的 1582-10-05 至 1582-10-14 仅对 MySQL 和 H2 启用，其他驱动会报错。
- 现代 `DATETIME` 写入 `TIMESTAMP` 时仍按作业时区换算为时间点。若目标字段无时区且需要保留原时分秒，请让驱动时区与作业时区一致。

对于按日历字段绑定的值，MySQL 驱动使用规范文本参数，支持 JDBC 4.2 的驱动使用 `LocalDate`、`LocalTime` 或 `LocalDateTime`，旧驱动使用带 UTC `Calendar` 的 JDBC 类型参数。请配套更新宿主的 `datax-common` 和目标 JDBC writer。仅替换 reader 时，旧 JDBC writer 仍使用毫秒值和驱动自身的日历绑定。

部分 StarRocks 版本通过 Flight 将 HLL、BITMAP、PERCENTILE 返回为 null 的 Binary 列，此时 reader 也输出 null 的 BytesColumn。需要统计结果时，可在查询中先计算基数或分位数。

插件使用当前 DataX 安装中的 `datax-common`。如果旧版 `DoubleColumn.asDouble()` 无法解析正无穷 `Infinity`，可以通过 `asString()` 读取该值，或升级包含此修复的 DataX。

StarRocks 将 TIME 和普通 DOUBLE 都编码为 Float64。配置 `timeColumns` 后，JDBC TIME 可将指定列的 `3723.0` 秒写为 `01:02:03`。JDBC TIME 只能表示一天内的时刻；负值和满 24 小时的时长请写入数值列以保留秒数。ARRAY、MAP、STRUCT 等嵌套向量需要先在 SQL 中转成标量或 JSON 文本。对不支持的向量类型，reader 会报告列名和类型并使任务失败。

修改类型映射或 writer 绑定方式后，可运行[跨 writer 回归测试](../it/README.md)，检查实际 JDBC 写入、BSON 编码与 CSV 输出。
