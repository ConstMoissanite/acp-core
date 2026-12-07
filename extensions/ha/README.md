# ACP HA 扩展

工作草案，适用于 ACP 0.1 单播 Kernel。

## 行为

启用 HA 的会话中，发送方为每条普通消息提供自然语言摘要。摘要随消息正文一起传递，说明这条消息的主要内容或交流意图。读者可以先读摘要，再查看实际负载和引用。

候选字段为 `payload.summary`，值为非空字符串。`payload.media_type` 继续描述 `payload.data` 的表示形式。结构化数据和低可读性的负载照常传递。

~~~json
{
  "media_type": "application/json",
  "data": {
    "baseline": "v1",
    "candidate": "v2",
    "metric": "p95_latency_ms"
  },
  "summary": "请比较 v1 和 v2 的第 95 百分位延迟。"
}
~~~

请求说明希望对方执行的动作，答复给出结果，澄清说明缺少的信息，修正通过 Kernel 引用指出所针对的消息。交付 ACK 沿用 Kernel 的语义。Endpoint 可核验摘要的字段类型和存在性，摘要与正文是否一致由读者判断。

## 互操作边界

HA 的摘要要求适用于已经确认启用该扩展的会话。对端只支持 Kernel 时，普通消息按 Kernel 处理。特性标识、启用的线上表示和已启用会话中缺少摘要的错误处理待定义。

验收覆盖双方启用、单侧声明支持和已启用会话收到缺摘要消息三种情况。结构化正文、消息引用和交付 ACK 均沿用 Kernel 行为。

相关条款见 [ACP 0.1 单播 Kernel 规范](../../spec/acp-0.1.tex)。
