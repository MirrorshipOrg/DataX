# StarRocks Arrow Flight SQL Reader

`starrocksreader` 在 StarRocks 执行查询，按 Arrow 批次取数，再按 SELECT 列顺序逐行发送 DataX Record。可以与标准 DataX writer 搭配使用。

## 安装和运行

1. 使用支持 Arrow Flight SQL 的 StarRocks（3.5.1 起），在 FE、BE/CN 上开启相应服务。作业连接 FE 的 `arrow_flight_port`。直连模式下，DataX 主机也需要能访问 FE 返回的 BE/CN 地址和 Flight 端口。启用 FE 代理时，使用集群对外公布的 Flight 地址。[StarRocks 配置说明](https://docs.starrocks.io/docs/unloading/arrow_flight/)
2. 在本仓库运行 `./build.sh starrocksreader`。将生成的 `starrocksreader.tar.gz` 解压到 DataX 安装目录的 `plugin/reader/` 下。阿里上游的 JDBC reader 也使用 `starrocksreader` 这个名字，部署时请选择独立的 DataX 安装目录，或先移走旧插件目录，避免混用两个实现的 JAR。
3. 复制 [job.json](job.json)，按实际集群修改连接地址、账号、密码和查询。示例用 `streamwriter` 打印结果。

如果 TLS 在负载均衡器终止，请让 FE 代理公布 DataX 可达的 TLS 地址。例如，服务端可将 `arrow_flight_proxy` 配置为 `grpcs://flight.example.com:443`，对应的 reader 参数 `flightUri` 为 `grpc+tls://flight.example.com:443`。

通过负载均衡器或 SSH 隧道读取时，FE 可能公布内网地址。如果候选地址均不可达、不能凭 ticket 取数，或不符合 TLS 要求，且当前 ticket 尚未输出任何行，reader 会用原先认证的 FE 连接再取一次同一张 ticket。FE 代理可以处理代理 ticket。仅能由 BE 处理的 ticket 仍需要从 DataX 直连相应的 BE。长查询遇到负载均衡器空闲超时时，请检查该入口的 HTTP/2 空闲超时设置。

如果 DoGet 已发出，但在 `firstBatchTimeoutSeconds` 内未收到首个非空批次或正常结束信号，reader 会取消本次读取。服务端可能已消费结果，只有 Flight endpoint 明确提供仍然有效的 `expiration_time` 时，reader 才会在剩余候选地址或原 FE 重试。其他情况会报告超时，以免第二次取数遗漏已被消费的行。对首批生成较慢的聚合或排序查询，可调大该参数。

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
| `firstBatchTimeoutSeconds` | 每次 DoGet 等待首个非空批次或空结果正常结束的秒数，正整数，默认 60。收到首批后，后续批次不受此超时限制。 |

每条 SQL 对应一个 task，按顺序消费该查询返回的各个 endpoint。单条 SQL 配置多个 channel 仍只生成一个 task。要并行扫描同一张表，可配置多条范围互斥且覆盖所需数据的 SQL，并提高 `job.setting.speed.channel`。每条 SQL 独立执行，并发更新时各查询可能读到不同版本。多 task 之间没有全局行序保证。

## 类型转换

| StarRocks 返回的 Arrow 类型 | DataX 列 |
| --- | --- |
| Boolean、带符号整数 | BoolColumn、LongColumn |
| Float、Double、Decimal128/256 | DoubleColumn。十进制定点数通过 BigDecimal 转换，保留原始精度和 scale。以 Decimal 编码的 LARGEINT 同样按定点数处理。 |
| Utf8、Binary | StringColumn、BytesColumn。JSON 文本保持原值。 |
| Date32、Timestamp（微秒） | StringColumn，使用 SQL 日期或日期时间文本，保留微秒。支持无时区和 UTC 的微秒时间戳。 |
| Null | 空值。支持类型中的空值保留为对应 DataX 类型的 null。 |

对于以 Arrow 微秒时间戳返回的 DATETIME，`asString()` 保留原始微秒，`asDate()` 按作业的 `common.column.timeZone` 将墙钟时间转换为毫秒。JDBC writer 直接使用这个毫秒值绑定 TIMESTAMP。旧版本服务端若将 DATETIME 返回为 Utf8，reader 会按普通文本传递，下游调用 `asDate()` 时仍使用 DataX 的文本日期格式。

部分 StarRocks 版本通过 Flight 将 HLL、BITMAP、PERCENTILE 返回为 null 的 Binary 列，此时 reader 也输出 null 的 BytesColumn。需要统计结果时，可在查询中先计算基数或分位数。

插件使用当前 DataX 安装中的 `datax-common`。如果旧版 `DoubleColumn.asDouble()` 无法解析正无穷 `Infinity`，可以通过 `asString()` 读取该值，或升级包含此修复的 DataX。

映射取决于服务端返回的 Arrow schema。例如服务端以浮点秒数编码的 TIME 会输出 DoubleColumn。ARRAY、MAP、STRUCT 等嵌套向量需要先在 SQL 中转成标量或 JSON 文本。对不支持的向量类型，reader 会报告列名和类型并使任务失败。
