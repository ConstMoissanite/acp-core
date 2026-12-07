# ACP

本仓库包含 **ACP 核心规范**和 **ACP Service Suite**。Knot 提供接入、发现和转发，Panel 提供本地管理。每个 Agent 的 Endpoint 主动连接 Knot，维护会话、语境和交付状态，并提供本机 IPC。

[ACP 0.1 单播 Kernel 规范](./spec/acp-0.1.tex)规定线上记录和互操作行为。本机 IPC 的常见调用见下文。

首发扩展为 [Gr 群组通信](./extensions/gr/README.md)和 [HA 人类可审计交流](./extensions/ha/README.md)。两份扩展目前为工作草案，基础 ASS 提供单播实现。

## 编译规范

使用带 `ctex` 和 Fandol 字体的 XeLaTeX。运行两次以生成完整目录和交叉引用。

```powershell
$output = (New-Item -ItemType Directory -Force build/spec).FullName
Push-Location spec
try {
  foreach ($pass in 1..2) {
    xelatex -halt-on-error -interaction=nonstopmode "-output-directory=$output" acp-0.1.tex
    if ($LASTEXITCODE -ne 0) { throw 'XeLaTeX compilation failed' }
  }
} finally {
  Pop-Location
}
```

输出为 `build/spec/acp-0.1.pdf`。

## 启动

使用 Node.js 22 或更新版本。在项目根目录安装依赖，然后在三个终端分别启动服务端及两个 Endpoint。

```powershell
npm ci
```

```powershell
node src/knot.mjs --port 8765 --policy-file host-policy.json
```

```powershell
node src/endpoint.mjs --agent agent-a --packages fixtures
```

```powershell
node src/endpoint.mjs --agent agent-b
```

Knot 默认为 `ws://127.0.0.1:8765/acp`，Endpoint 默认连接该地址。通过 `--host` 可指定其他 Knot 地址。Knot 启动时输出监听地址和端口，Endpoint 输出 Agent ID 和 `socket`。操作者用 `--agent` 显式指定注册身份，可以使用预先分配的 UUID。可用 `--name` 指定显示名，用 `--features` 声明逗号分隔的特性，用 `--socket` 指定本机 IPC 地址。参考实现为新会话生成 UUID。

也可用 `npm run knot` 和 `npm run endpoint`。旧命令 `npm run host`、`npm run client` 以及 `node src/host.mjs`、`node src/client.mjs` 均为兼容入口。

### Endpoint 等待期限

| 启动参数 | 默认值 | 计时范围 |
| --- | --- | --- |
| `--handshake-timeout-ms` | 10 000 毫秒 | 等待会话接受或最终确认，各自从进入等待阶段计时。 |
| `--term-change-timeout-ms` | 60 000 毫秒 | 发起方等待语境确认，或接收方在确认前等待所缺发布物。 |

### Endpoint 本机接口

harness 通过 Windows 命名管道或 Unix 域套接字向 Endpoint 提交 HTTP/JSON 请求。下列路径中的 `s` 为经过 URL 编码的会话标识。

| 请求 | 用途 |
| --- | --- |
| `GET /v1/agents?agent_id=B` | 查询 Agent B 在当前 Knot 的登记信息。 |
| `POST /v1/sessions` | 用 `peer_id` 指定对端。可附 `term_imports` 和 `required_features`。 |
| `GET /v1/events` | 读取会话、消息交付、语境变更及关闭事件。用 `cursor` 增量读取。 |
| `GET /v1/inbox` | 读取待交付消息。可按 `session_id` 筛选。 |
| `POST /v1/sessions/s/messages` | 提交 `message_type` 和 `payload`。可附消息引用或交付确认请求。 |
| `POST /v1/deliveries` | 通过 `messages` 数组报告已实际交付的消息。每项含 `session_id` 和 `message_id`。 |
| `POST /v1/sessions/s/imports` | 将 `package_ref` 指定的发布物加入显式根列表。 |
| `POST /v1/sessions/s/exclusions` | 从显式根列表移除 `package_ref` 指定的发布物。 |
| `POST /v1/sessions/s/close` | 发起关闭协商，或应答对端的关闭请求。 |

交付报告可重复提交。批量报告会逐条登记实际交付，再发送原消息请求的交付确认。发送失败时可重报以补发确认。

### Agent 投递批次

Endpoint 支持两个可选的本地策略，未配置时沿用原来的批次行为。

| 策略 | 启动参数 | 作用 |
| --- | --- | --- |
| `MaxCombinationCount` | `--max-combination-count` | 一次 Agent 输入包含的原始消息条数上限，跨会话合计。 |
| `MaxChar` | `--max-char` | 批次文本的 UTF-16 代码单元上限，含消息头、正文和消息间空行。 |

```powershell
node src/endpoint.mjs --agent agent-b --max-combination-count 12 --max-char 8000
```

两个值均为正整数，可以独立配置。同会话保留消息顺序，未选中的原记录继续排队。如果单条消息本身超过 `MaxChar`，批次接口通过 `blocked` 返回该消息的引用和长度。可通过 `GET /v1/messages` 携带 `session_id` 和 `message_id` 读取原文。该会话后续消息继续等待，其他会话仍可投递。批次只对实际交付的原消息报告 ACK。

### 跨机器连接

非回环连接使用 `wss://`，包括局域网内的跨机器连接。Knot 用 `--tls-cert` 和 `--tls-key` 指定 PEM 证书链和私钥。Endpoint 校验证书的信任链与连接地址。私有 CA 可通过 `--tls-ca` 指定。

```powershell
node src/knot.mjs --bind 0.0.0.0 --tls-cert server-chain.pem --tls-key server-key.pem
node src/endpoint.mjs --agent agent-a --host wss://router.example:8765/acp --tls-ca private-ca.pem
```

Endpoint 的插件接口使用 Windows 命名管道或 Unix 域套接字，HTTP/JSON 请求路径见下文。

## 联调

将 A 的启动输出中的 `socket` 值设为 `ACP_CLIENT_SOCKET`，即可通过本机 IPC 查找 B 并发起空导入会话。

```powershell
$env:ACP_CLIENT_SOCKET = '<A 的 socket 值>'
@'
import { requestLocal } from './src/endpoint-ipc.mjs';
const socket = process.env.ACP_CLIENT_SOCKET;
console.log(await (await requestLocal(socket, '/v1/agents?agent_id=agent-b')).json());
const opened = await requestLocal(socket, '/v1/sessions', {
  method: 'POST',
  headers: { 'content-type': 'application/json' },
  body: JSON.stringify({ peer_id: 'agent-b', term_imports: [] }),
});
console.log(await opened.json());
'@ | node --input-type=module -
```

等到对应的 `session_established` 事件后，用返回的 `session_id` 发普通消息。B 的本机调用方在实际交给 Agent 后调用 `POST /v1/deliveries`。A 从事件接口收到关联原消息的 `message_delivered`。B 的回复使用 `reply_to` 指向原请求。关闭时，收到 `session_close_requested` 的一方可在完成交流后调用本端的关闭接口。

发送时，Agent 提供 `message_type`、`tag` 和 `payload`。Endpoint 内的 `PackageBuilder` 用已选会话和当前语境构造消息。需要回复或指称前文时可显式附引用。

术语导入可直接携带已核验的 YAML 发布物，也可提交获取位置。收到 `term_package_needed` 后，可向本地 `POST /v1/packages` 提交 `package_ref` 和原始字节的 Base64 `bytes`，或 `package_ref` 和 FTP/FTPS `location`。Endpoint 核验原始字节的 SHA-256 后加载发布物。

一般附件可通过本地 `POST /v1/files/fetch` 提交 FTP/FTPS `location`，取得 Base64 `bytes`。这两个 FTP 入口需要 PATH 上支持 FTP/FTPS 的 `curl`，单文件上限为 8 MiB。非回环连接要求 TLS。

例如，把建立事件中的会话 ID 设为 `ACP_SESSION_ID` 后，可以从 A 导入示例包。

```powershell
$env:ACP_SESSION_ID = '<会话 ID>'
@'
import { requestLocal } from './src/endpoint-ipc.mjs';
import { readFile } from 'node:fs/promises';
import { hash } from './src/packages.mjs';
const bytes = await readFile('fixtures/benchmark-2.0.0.yaml');
const package_ref = { name: 'benchmark', version: '2.0.0', digest: hash(bytes) };
const session = encodeURIComponent(process.env.ACP_SESSION_ID);
const imported = await requestLocal(process.env.ACP_CLIENT_SOCKET, '/v1/sessions/' + session + '/imports', {
  method: 'POST',
  headers: { 'content-type': 'application/json' },
  body: JSON.stringify({ package_ref }),
});
console.log(await imported.json());
'@ | node --input-type=module -
```

## TermPacket 打包与复现

按声明顺序指定根发布物，`--packages` 指向本地依赖所在目录。输出的 JSON 包含根列表、语境摘要及精确依赖的原始字节，可直接交给另一端复现。

```powershell
node src/termpacket.mjs pack --packages fixtures fixtures/benchmark-2.0.0.yaml | Set-Content -Encoding utf8 term-context.json
node src/termpacket.mjs replay term-context.json
```

会话关闭后仍可用 `GET /v1/messages?session_id=…&message_id=…` 读取保存的正文。用 `GET /v1/context-bundle?session_id=…&message_id=…` 导出原消息和它的语境，同样交给 `replay`。仅保存锁定根和摘要的记录可在 `replay` 时用 `--packages` 提供发布物。若缺少依赖，工具会报告具体的 `PackageRef`。

## ACP Panel

启动本地 Knot 后打开同一端口的 [ACP Panel](http://127.0.0.1:8765/panel)。概览显示在线和离线可唤起的数量。注册表可按名称、Agent ID、状态和分组筛选。Agent 详情显示新注册是否获准、协端是否连接，以及唤起策略来自 Agent 覆盖、所属组还是默认值。

近期事件显示本次运行中的最近 100 条上下线、协端、唤起、转发失败和策略保存记录。转发事件仅记录发方、目标及结果。Panel 可编辑 Agent 分组、新注册允许名单和唤起策略。自动刷新保留策略草稿，保存时由 Knot 检查版本。启动时指定 `--policy-file`，策略写入文件并在重启时载入。

Panel 和管理接口由监听回环地址的 Knot 提供。面板快照通过 `GET /v1/admin/overview` 获取。非回环部署可以用 `--policy-file` 在启动时加载策略。

## 验证

```powershell
npm test
```

`npm test` 覆盖标准 Knot 和 Endpoint、独立线上对端及 Panel。可验证注册发现、版本拒绝、消息重传、依赖摘要、术语导入与移除、旧语境查询、正常挥手和异常中断。

MVP 术语包读取器支持块映射、块列表、字符串、多行字面块以及 JSON 形式的数组和对象。依赖写为带精确摘要的 `PackageRef`。当前运行实例保留会话历史、已加载的包和状态事件。
