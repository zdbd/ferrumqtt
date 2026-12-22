# ferrumqtt MQTT 协议规范与实现矩阵

`ferrumqtt` 通过 `ferrumqtt-codec` 原生实现 **MQTT v3.1.1（协议级别 4）** 与 **MQTT v5.0（协议级别 5）** 线协议，并严格遵循 OASIS 规范中的关键边界约束。

## 1. 控制报文支持矩阵

| 报文类型 | ID | 固定头标志要求 | v3.1.1 | v5.0 | 说明 |
| --- | :---: | :---: | :---: | :---: | --- |
| `CONNECT` | 1 | `0b0000` | ✅ | ✅ | 自动识别协议名 `MQTT` 与级别 4/5；v5 解析 `Will Properties`（位于 `Will Topic` 之前） |
| `CONNACK` | 2 | `0b0000` | ✅ | ✅ | 返回 `Session Present`、原因码与服务端能力通告属性 |
| `PUBLISH` | 3 | `DUP\|QoS\|RETAIN` | ✅ | ✅ | 严禁 `QoS == 3`；v5 支持空主题配合 `Topic Alias` |
| `PUBACK` | 4 | `0b0000` | ✅ | ✅ | v5 兼容 `remaining_len == 2/3/>=4` 紧凑编码 |
| `PUBREC` | 5 | `0b0000` | ✅ | ✅ | v5 兼容 `remaining_len == 2/3/>=4` 紧凑编码 |
| `PUBREL` | 6 | `0b0010` | ✅ | ✅ | 严格校验标志位必须为 `0x02` |
| `PUBCOMP` | 7 | `0b0000` | ✅ | ✅ | v5 兼容 `remaining_len == 2/3/>=4` 紧凑编码 |
| `SUBSCRIBE` | 8 | `0b0010` | ✅ | ✅ | 解析订阅选项（QoS / NL / RAP / RH）与 `Subscription Identifier` |
| `SUBACK` | 9 | `0b0000` | ✅ | ✅ | v3.1.1 返回 `0x00/0x01/0x02/0x80`；v5 返回细粒度原因码 |
| `UNSUBSCRIBE` | 10 | `0b0010` | ✅ | ✅ | 严格校验标志位必须为 `0x02` |
| `UNSUBACK` | 11 | `0b0000` | ✅ | ✅ | v5 返回每条过滤器的取消原因码（`0x00`/`0x11` 等） |
| `PINGREQ` | 12 | `0b0000` | ✅ | ✅ | 刷新 Keep-Alive 计时器 |
| `PINGRESP` | 13 | `0b0000` | ✅ | ✅ | 立即回复 |
| `DISCONNECT` | 14 | `0b0000` | ✅ | ✅ | v5 兼容 `remaining_len == 0/1/>=2`；支持 `0x04` 触发遗嘱 |
| `AUTH` | 15 | `0b0000` | — | ✅ | 完整编解码支持（增强认证扩展点） |

## 2. MQTT v5.0 属性支持表

| ID | 属性名称 | 类型 | 应用报文 |
| :---: | --- | --- | --- |
| `0x01` | Payload Format Indicator | Byte | PUBLISH, Will |
| `0x02` | Message Expiry Interval | u32 | PUBLISH, Will |
| `0x03` | Content Type | UTF-8 | PUBLISH, Will |
| `0x08` | Response Topic | UTF-8 | PUBLISH, Will |
| `0x09` | Correlation Data | Binary | PUBLISH, Will |
| `0x0B` | Subscription Identifier | VarInt | SUBSCRIBE, PUBLISH |
| `0x11` | Session Expiry Interval | u32 | CONNECT, CONNACK, DISCONNECT |
| `0x12` | Assigned Client Identifier | UTF-8 | CONNACK |
| `0x13` | Server Keep Alive | u16 | CONNACK |
| `0x15` | Authentication Method | UTF-8 | CONNECT, CONNACK, AUTH |
| `0x16` | Authentication Data | Binary | CONNECT, CONNACK, AUTH |
| `0x17` | Request Problem Information | Byte | CONNECT |
| `0x18` | Will Delay Interval | u32 | Will |
| `0x19` | Request Response Information | Byte | CONNECT |
| `0x1A` | Response Information | UTF-8 | CONNACK |
| `0x1C` | Server Reference | UTF-8 | CONNACK, DISCONNECT |
| `0x1F` | Reason String | UTF-8 | CONNACK, PUB*, SUBACK, UNSUBACK, DISCONNECT, AUTH |
| `0x21` | Receive Maximum | u16 | CONNECT, CONNACK |
| `0x22` | Topic Alias Maximum | u16 | CONNECT, CONNACK |
| `0x23` | Topic Alias | u16 | PUBLISH |
| `0x24` | Maximum QoS | Byte | CONNACK（仅允许 `0` 或 `1`；支持 QoS 2 时必须省略） |
| `0x25` | Retain Available | Byte | CONNACK |
| `0x26` | User Property | UTF-8 Pair | 所有带属性报文（可重复） |
| `0x27` | Maximum Packet Size | u32 | CONNECT, CONNACK |
| `0x28` | Wildcard Subscription Available | Byte | CONNACK |
| `0x29` | Subscription Identifier Available | Byte | CONNACK |
| `0x2A` | Shared Subscription Available | Byte | CONNACK |

## 3. 关键规范约束与边界处理

1. **Maximum QoS (`0x24`)**：依据 OASIS MQTT v5.0 §3.2.2.3.4，属性 `0x24` 的值只能是 `0` 或 `1`。当 Broker 支持 QoS 2 时，编码器**绝不**发送 `0x24 = 2`，而是直接省略该属性。
2. **UTF-8 字符串校验**：依据 `[MQTT-1.5.3-2]`，所有 UTF-8 字符串严禁包含空字符 `U+0000`。
3. **变长整数（Variable Byte Integer）**：严格限制最多 4 字节（最大值 `268,435,455`），超长或溢出直接返回 `MalformedPacket (0x81)`。
4. **主题与过滤器校验**：
   - Topic Name：非空、不含 `+` / `#`、不含 `U+0000`。
   - Topic Filter：`+` 必须独占完整层级；`#` 只能出现在末尾且前面是起始位置或 `/`；支持 `$share/{ShareName}/{filter}`，其中 `{ShareName}` 非空且不含 `/` / `+` / `#`。
5. **共享订阅约束**：依据 `[MQTT-3.8.3-4]`，若客户端对 `$share/...` 订阅设置 `No Local = 1`，Broker 返回 `0x82 Protocol Error`。
6. **保留消息处理（Retain Handling）**：
   - `0`：每次订阅均发送匹配的保留消息。
   - `1`：仅在过滤器此前不存在于该会话时发送。
   - `2`：订阅时不发送已有保留消息。
   - `Retain As Published = 1`：转发实时发布消息时保留原始 `RETAIN` 标志；否则清零。
7. **消息过期时间（Message Expiry Interval）**：离线队列消息与保留消息在落盘和转发时均记录存入时间戳，投递时扣减驻留秒数，若剩余时间为 0 则丢弃或清除。
8. **常用 MQTT v5 原因码映射**：
   - `0x00` Success
   - `0x04` Disconnect with Will Message
   - `0x81` Malformed Packet
   - `0x82` Protocol Error
   - `0x86` Bad User Name or Password
   - `0x87` Not Authorized
   - `0x8B` Server shutting down
   - `0x8E` Session taken over
   - `0x90` Topic Name invalid
   - `0x95` Packet too large
   - `0x98` Administrative action
   - `0x9A` Retain not supported
   - `0x9B` QoS not supported
