# raccoon2api-go

小浣熊 Windows 和 Linux 服务端网关。纯 Go 标准库，管理面板嵌入单个可执行文件。支持原生 OpenAI Chat Completions、Anthropic Messages、SSE、生图、改图、账号池和代理池。无需 Python、桌面客户端或浏览器常驻。

## Windows 本机使用

解压 Windows x64 版本，在 PowerShell 运行 `.\raccoon2api-go-windows-amd64.exe --local --port 8788`。没有设置密钥环境变量时也可双击启动。打开 http://127.0.0.1:8788/ ，用 `%LOCALAPPDATA%\raccoon2api-go\local-keys.json` 中的 `RACCOON_ADMIN_PASSWORD` 登录。客户端使用同一文件内独立的 `RACCOON_API_KEY`。

本地模式固定监听 127.0.0.1。首次启动创建密钥，重启沿用，数据存放于 `%LOCALAPPDATA%\raccoon2api-go`。前台运行时按 Ctrl+C 退出。升级前暂停服务、备份整个数据目录和旧程序，关闭旧进程后替换程序，再用相同参数启动。不要同时运行两个实例访问同一目录。

## Linux 快速启动

发布压缩包内的可执行文件已统一命名为 `raccoon2api-go`。`uname -m` 显示 `x86_64` 选 amd64，`aarch64` 选 arm64。建议使用非 root 账号运行，并安装系统 CA 证书和 OpenSSL。

```sh
tar -xzf raccoon2api-go-linux-amd64.tar.gz
cd raccoon2api-go-linux-amd64
sh deploy/create-env.sh
set -a
. ./.env
set +a
./raccoon2api-go
```

生成脚本会创建权限为 0600 的 `.env`，已有文件时拒绝覆盖。保管好 `RACCOON_ADMIN_PASSWORD` 和 `RACCOON_API_KEY`，两者必填且必须不同。已有环境变量可跳过生成步骤。源码目录运行 `make linux` 后也可直接运行 `./dist/raccoon2api-go-linux-amd64`。

服务默认监听 `127.0.0.1:8788`。远程管理建议使用 SSH 转发，在本地执行 `ssh -N -L 8788:127.0.0.1:8788 user@server`，浏览器打开 http://127.0.0.1:8788/ 。若放到反向代理后，启用 HTTPS、关闭 SSE 响应缓冲、延长读取超时并保护管理路径。

1. 使用管理口令登录。新建数据目录或配置中缺少 `raccoon.enabled` 时，网关默认开启。已有配置中的手动暂停和「停止全部出站」会在重启后保留。
2. 需要代理时先在「代理池」添加出口。可配置多个 HTTP、HTTPS、SOCKS5 或 SOCKS5H 地址。
3. 「账号池 → 添加账号」支持浏览器授权、微信扫码、短信登录或 JSON 导入。推荐浏览器授权。默认回调为本机 `http://127.0.0.1:8788/auth/callback`，远程使用可配 SSH 转发，回跳失败时在原会话粘贴完整回调链接。链接只用一次，10 分钟过期。扫码依赖官方页面，短信登录需本人手动通过图形验证。只添加获授权的账号。
4. 添加可用账号后即可调用。可点击「刷新目录」「刷新积分」确认模型、代理和额度。若旧配置保存了暂停状态，只需点击一次「启用网关」，设置会自动保存。
5. 客户端填写 Base URL `http://127.0.0.1:8788/v1` 和网关 API Key。Anthropic SDK 的基础地址通常填 `http://127.0.0.1:8788`。

账号示例，`refresh_token` 可省略，届时过期须重新导入。`uid` 建议填写真实稳定账号 ID。`expires_at` 支持 Unix 秒或毫秒，省略时读取 JWT 的 exp 作为续期时间提示。

```json
[
  {"uid":"10001","nickname":"服务 A","access_token":"替换为自己的令牌","refresh_token":"替换为自己的续期令牌","weight":2},
  {"uid":"10002","nickname":"服务 B","access_token":"替换为第二个令牌","user_agent":"my-service/1.0 (Linux; worker-B)"}
]
```

## 协议与验证

| 客户端 | 上游或本地处理 |
|---|---|
| GET /v1/models | 各账号分别 GET /api/web/llm/v2/model_catalog，按目录合并，可列隐藏模型和图片别名 |
| POST /v1/chat/completions | 流式、非流式均 POST /api/web/llm/v2/chat/completions |
| POST /v1/messages | 两种模式均 POST /api/web/llm/v2/messages，保留原生 system、工具块、版本和 beta 头 |
| POST /v1/messages/count_tokens | 本地近似估算，无上游调用 |
| POST /v1/images/generations | POST /api/web/llm/v2/images/gen |
| POST /v1/images/edits | POST /api/web/llm/v2/images/edits，接受 multipart 或 JSON |
| POST /admin/accounts/credits | 按 uid 查询 /api/web/points/v1/balance，保留 data 的全部字段，附近期流水 |

```sh
curl -fsS http://127.0.0.1:8788/health
curl -fsS -H "Authorization: Bearer $RACCOON_API_KEY" http://127.0.0.1:8788/v1/models
curl -fsS http://127.0.0.1:8788/v1/chat/completions \
  -H "Authorization: Bearer $RACCOON_API_KEY" -H 'Content-Type: application/json' \
  -d '{"model":"raccoon-8c4485","messages":[{"role":"user","content":"你好"}],"temperature":0.25,"max_tokens":256,"stream":false}'
curl -N http://127.0.0.1:8788/v1/messages \
  -H "x-api-key: $RACCOON_API_KEY" -H 'anthropic-version: 2023-06-01' -H 'Content-Type: application/json' \
  -d '{"model":"raccoon-8c4485","max_tokens":256,"stream":true,"messages":[{"role":"user","content":"你好"}]}'
curl -fsS http://127.0.0.1:8788/admin/accounts/credits \
  -H "Authorization: Bearer $RACCOON_ADMIN_PASSWORD" -H 'Content-Type: application/json' -d '{"uid":"10001"}'
```

- 空模型及内置别名 `raccoon-chat-ml-5-5` 解析到 `raccoon-8c4485`。支持精确别名与最长前缀通配，按接单账号目录判断 `-p` 拼写。空目录、过期后刷新失败或无可用账号返回 503；目录明确无此模型返回 400。不会向推理端发送无法验证的未知模型。默认模型为文档内置例外，仍要求账号成功获取非空目录。
- 去掉 `reasoning_effort`、`thinking`、`raccoon_thinking_level` 等思考控制字段，包括 extra_body 里的控制值。保持历史消息内的原生内容块。保留 `temperature`、`max_tokens` 数值，含 0 温度和小输出上限，不做抬高重试。OpenAI 的 `max_completion_tokens`、`max_output_tokens` 在未给 max_tokens 时折算为该字段。
- OpenAI 请求默认透传 `response_format`、`n`、`seed`、`presence_penalty`、`frequency_penalty`、`logit_bias`、`user`、`parallel_tool_calls`、`logprobs`、`top_logprobs` 等常用字段。最终支持程度取决于上游模型。其他扩展字段需加入 `chat_extra_fields`，未列入允许列表的字段会被忽略。请避免在 `user` 或 `metadata` 中传入敏感信息。
- SSE 开始等待账号或上游后，默认每 15 秒无输出就发送一条注释心跳。`stream_heartbeat_seconds=0` 可关闭。首个字节发出前仍返回正常 HTTP 错误码，首个心跳或数据帧发出后 HTTP 状态已是 200，此后错误以流内事件返回。多选项输出缺少完成标记时视为中断。心跳不延长上游读取超时。
- 非流式成功响应按原始 JSON 字节返回，保留真实模型、多项 choices、provider_specific_fields、usage 和明细。OpenAI 流以 [DONE] 结束，Anthropic 以 message_stop 结束。已写出内容后不会重放推理。上游鉴权失败会尝试刷新一次，仍失败时返回网关错误。客户端密钥无效返回 401。
- 生图模型可用 `raccoon-image-gen`、`gpt-image-1`、`dall-e-3` 等。改图最多 16 张、默认共 12 MiB。URL 图片由网关单独拉取，只允许标准端口公网 HTTP(S)，固定已校验的解析地址，禁止跳转。该下载不带账号凭据且不走账号代理。严格限制出站的环境请使用上传或 base64。

- 已知单张成本 `image_cost_points` 和可用余额时，网关在分配图片请求前按张数预留积分，结算后更新本地余额。提交后结果不明会暂停使用该账号，请在面板核对余额。启用保留积分后若没有余额快照，需先刷新余额。成本为 0 时只能根据成功前后的余额估算，无法预先保证实际费用。

## 请求限制和账号保护

「请求限制」同时显示全局用量和每个账号的实际用量。点击「设置限制」可覆盖某个账号的默认值。多人共用一个 API Key 时共享全局额度，网关不区分不同使用人。按服务许可与实际额度设置上限，程序没有假定上游的安全阈值。

| 范围 | 最大并发 | 滚动 60 秒 | 北京时间每日 |
|---|---|---|---|
| 全局 | `global_max_concurrent` | `global_rpm` | `global_daily_limit` |
| 每个账号默认 | `max_concurrent` | `rpm` | `daily_limit` |
| 指定账号 | `max_concurrent` | `rpm` | `daily_limit` |

全局和默认频率、每日上限填 0 表示不限。指定账号的 0 表示继承默认值，正整数覆盖。推理共用全局并发上限，管理请求可使用单独配置的额外名额。所有出站请求仍受全局频率和每日预算限制。额度每天北京时间 00:00 重置，跨午夜仍计算最近 60 秒。设置立即生效，已有用量不会清空。

- 在每次向上游发送 HTTP 请求前原子保存预算。目录、推理、图片、认证续期、积分、后台查询和鉴权刷新后的再次请求分别计次。失败也占用额度。首次对话可能需要先拉目录，因而占多次额度。登录前尚无账号身份的请求、代理探测、告警、飞狐平台 HTTP 请求和远程图片下载只计全局，图片下载从开始地址检查时预留。命中缓存、本地估算和被限额拒绝的请求不计次。已持久化预留的请求即使随后取消也会计次。浏览器加载的网页资源不计入网关 HTTP 预算。
- 超限返回 HTTP 429，`Retry-After` 表示建议等待秒数。上游 429 支持秒数和 HTTP 日期。限流期间不能通过「解除冷却」提前恢复。请求预算由 `limits.json` 快照和 `limits.wal` 追加日志共同保存。并发预留合并同步，每约 128 次预留生成新快照。写入失败时拒绝出站，重启时遇到日志损坏或序号断档将拒绝启动。请从一致的备份恢复，切勿单独删除日志。对外仅支持单进程独占数据目录。
- 「暂停网关」暂停推理及定时任务，管理人员仍可主动联网。需要断开所有网关网络请求时，在「请求限制」或「风险事件」点击「停止全部出站」。该开关会取消在途网络请求，阻止后续联网并持久化，允许查看本地设置和已有缓存。停止出站还会取消补号任务并关闭网关启动的验证浏览器，阻止新任务与飞狐连接测试。上游已经接收的任务仍可能计费。
- 上游明确限制账号或模型权限时，包括 200108、200109、200114，立即停止该账号，当前请求失败，不换号重放。已开始的 SSE 通过错误事件结束。「风险事件」显示原因、时间、用量、续期次数和恢复记录。核实官方限制已解除后，逐个点击「确认恢复」。常规解冷却、重新登录、导入同 UID、重启服务均不会解除人工暂停。人工恢复只改变本地状态。
- 短时限流等待上游允许时间。额度不足时需主动核对余额，余额高于保留积分后恢复。鉴权失败最多续期一次，仍失败需要重新授权。图片限流、超时、网络中断和服务错误均不会自动重发推理。旧的图像重试、登录冷却和账号限制定时恢复字段只为读取旧配置保留。
- `audit.jsonl` 存储出站类别、后台标识、账号 UID、状态、耗时和风险事件，不保存认证头、请求正文或上游错误原文。达到 32 MiB 后轮转并保留上一份文件。风险事件页从内存读取最近最多 2000 条，启动时从这两份日志恢复。HTTP 200 业务错误会单独产生风险事件。审计和备份目录均应限制访问。

管理 API 示例中的 0 保持频率和每日额度不限，部署前按需改为正整数。

```sh
admin=http://127.0.0.1:8788/admin
auth="Authorization: Bearer $RACCOON_ADMIN_PASSWORD"
curl -fsS "$admin/settings" -H "$auth" -H 'Content-Type: application/json' \
  -d '{"raccoon":{"global_rpm":0,"global_daily_limit":0,"rpm":0,"daily_limit":0}}'
curl -fsS "$admin/accounts/limits" -H "$auth" -H 'Content-Type: application/json' \
  -d '{"uid":"10001","max_concurrent":0,"rpm":0,"daily_limit":0}'
curl -fsS "$admin/risks?limit=200" -H "$auth"
curl -fsS "$admin/audit?limit=200" -H "$auth"
```

`POST /admin/settings` 接受 `{"raccoon":{"outbound_stopped":true}}`，恢复设为 false。`POST /admin/accounts/recover` 只允许管理员逐个提交 `{"uid":"10001","confirm":true}`。`GET /admin/state` 包含 `request_usage`、账号 `usage`、`hold`、`held_at`、`rate_until`、`effective_rpm`、`effective_daily_limit`、`storage_error` 和全局 `budget_error`、`audit_error`。

## 飞狐接码与自动补号

「自动补号」页的配置保存在数据目录的 `feihu.json`。账号与密码以明文存储，面板仅显示掩码。编辑时留空会保留已有值。环境变量 `FEIHU_API_USER`、`FEIHU_API_PASS`、`FEIHU_SMS_PROJECT_ID`、`FEIHU_SMS_BASE` 可覆盖相应配置，多个接口地址用逗号分隔。地址覆盖不写回文件。配置无效时暂停飞狐功能，其他网关功能仍可用。

- 「测试飞狐连接与余额」使用独立登录会话。服务端仅在确认建立连接失败时切换备用地址。取号后遇到超时、连接重置、响应无法解析或缺少订单信息等情况，系统停止重试并关闭自动补号。请先在平台核实是否扣费，再决定是否恢复。
- 自动补号每 30 秒检查一次。启用后，可用账号数低于 `min_accounts` 且不在冷却期时启动。单轮任务最多尝试 `max_attempts` 次（1–10）。**整轮共用 5 次取号额度，最长 15 分钟**，换号和重试均计入。普通自动任务失败后等待 `retry_interval_minutes` 分钟，手动失败不重置自动任务的冷却时间。
- 正常结束或失败时，网关会尝试释放已知订单。停止出站、手动取消、超时、预算耗尽或网络中断均可能阻止释放。请到平台核对未完成订单。暂停网关会停止自动任务，手动任务仍可运行。
- 使用 Chrome、Chromium 或 Edge 打开验证页面。请在弹出的窗口中手动完成必要的图形验证。可通过 `RACCOON_CHROMIUM_PATH` 指定浏览器。浏览器代理桥和短信请求使用同一代理配置。HTTPS 代理须提供受信任的证书，网关验证代理主机名并在 TLS 内发送 CONNECT。动态代理能否保持相同出口 IP 取决于代理服务。
- 默认 `Dockerfile` 包含 Chromium、中文字体、Xvfb 和可选的 x11vnc。无需浏览器时可用 `docker build -f Dockerfile.slim -t raccoon2api-go:slim .` 构建精简镜像。若使用 VNC，请仅绑定回环地址，远程访问通过 SSH 转发。以下示例需提前配置 `.env` 中的网关密钥、管理口令、`RACCOON_VNC=1` 和 `RACCOON_VNC_PASSWORD`。

```sh
docker build -t raccoon2api-go:browser .
docker run -d --name raccoon --env-file .env --shm-size=256m \
  -p 127.0.0.1:8788:8788 -p 127.0.0.1:5900:5900 \
  -v raccoon_data:/data raccoon2api-go:browser
```

相关管理 API：`GET /admin/feihu`、`POST /admin/feihu/settings`、`POST /admin/feihu/test`、`POST /admin/feihu/start`、`POST /admin/feihu/stop`。

## JSON 备份与迁移

「账号池 → 导入 JSON」可选择文件或粘贴账号对象、数组、令牌、Go 备份或 codearts2api 备份。先预览再确认，默认跳过已有 UID，切换到更新可覆盖文件中提供的字段。整批校验后按账号逐个写入，磁盘故障时可能部分保存。单次上限 32 MiB。

「导出 JSON」可勾选单个、多个或全部账号。Go 格式保留 UA、并发、请求限制、代理 ID 和账号配置，目标服务需先创建对应代理。codearts2api 备份 v1 仅交换小浣熊账号和凭据，不携带 Go 调度设置。**导出文件包含明文令牌**，请保存在安全位置。账号导出不含代理密码、运行计数和本地审核状态。完整迁移应先停止服务，再备份整个数据目录及外部环境配置，确保 `limits.json`、存在时的 `limits.wal`、`settings.json` 和账号文件来自同一时间点。代理池首次绑定通过 `.binding-plan.json` 记录待提交操作，最后提交设置。重启时会完成恢复或撤销未提交的绑定。不要手动删除恢复文件。

```sh
umask 077
curl -fsS "$admin/accounts/export" -H "$auth" -H 'Content-Type: application/json' \
  -d '{"all":true,"format":"go"}' -o accounts.json
curl -fsS "$admin/accounts/export" -H "$auth" -H 'Content-Type: application/json' \
  -d '{"uids":["10001"],"format":"codearts"}' -o channel.json
curl -fsS "$admin/accounts/import?preview=1&mode=skip" -H "$auth" -H 'Content-Type: application/json' --data-binary @accounts.json
curl -fsS "$admin/accounts/import?mode=skip" -H "$auth" -H 'Content-Type: application/json' --data-binary @accounts.json
```

调用导入接口时建议明确指定 `mode=skip` 或 `mode=update`。未指定时沿用旧版更新行为。旧配置文件会保留明确写入的设置，包括自动积分检查，升级前请核对。新安装默认关闭自动积分检查。

## 并发限制

进入「账号池」，在顶部填写全局并发上限和单账号默认上限，点击「保存并发设置」。在某个账号右侧点击「管理」可以单独调整该账号。账号列表显示已占用的并发数、当前上限及其来源。点击「刷新」更新占用情况。

| 范围 | 配置 | 默认值 | 作用 |
|---|---|---:|---|
| 全局 | `raccoon.global_max_concurrent` | 32 | 所有账号合计允许的推理请求数 |
| 单账号默认 | `raccoon.max_concurrent` | 2 | 每个未单独设置的账号各自可用的并发数 |
| 指定账号 | 账号 JSON 的 `max_concurrent` | 0 | 0 继承默认值，正整数覆盖单账号默认值，仍受全局上限约束 |

上限均为 1 至 1000 的整数，只有账号覆盖值可为 0。修改后立即生效并持久化，调低时已有请求继续执行。例如全局设为 8，单账号默认设为 2，账号 A 单独设为 5，则 A 可同时处理 5 个请求，其他账号各自最多处理 2 个，合计最多 8 个。

OpenAI、Anthropic 对话和图片请求共用全局额度。等待账号、鉴权续期和读完流式响应期间均占用同一个全局名额。全局已满立即返回 HTTP 429。单账号已满时优先分配其他匹配账号，全部忙时最多等待 `busy_wait_seconds`（默认 10 秒，设为 0 可立即拒绝），超时返回 HTTP 429。

`control_reserve` 为续期、目录、积分及账号认证等请求提供额外出站名额。新建配置默认为全局额外 4 个，每个账号最多额外 1 个。旧版配置未写此项时沿用 0，保持原有出站上限。需要在满载时仍可续期或查询余额，可到「设置 → 并发与限流」调整。额外名额不用于推理，也不豁免频率和日预算。名额用尽时，前台管理请求在 `busy_wait_seconds` 和请求超时内等待，凭据续期在同批排队请求中优先。本地 token 估算不占出站额度。独立的 HTTP 处理总数上限仍然生效，建议为管理请求预留空间。

也可使用管理 API。下面依次设置全局与单账号默认值、覆盖指定账号、恢复继承。

```sh
curl -fsS http://127.0.0.1:8788/admin/settings \
  -H "Authorization: Bearer $RACCOON_ADMIN_PASSWORD" -H 'Content-Type: application/json' \
  -d '{"raccoon":{"global_max_concurrent":8,"max_concurrent":2}}'
curl -fsS http://127.0.0.1:8788/admin/accounts/max-concurrent \
  -H "Authorization: Bearer $RACCOON_ADMIN_PASSWORD" -H 'Content-Type: application/json' \
  -d '{"uid":"10001","max_concurrent":5}'
curl -fsS http://127.0.0.1:8788/admin/accounts/max-concurrent \
  -H "Authorization: Bearer $RACCOON_ADMIN_PASSWORD" -H 'Content-Type: application/json' \
  -d '{"uid":"10001","max_concurrent":0}'
```

批量设置可以用 `uids` 数组代替 `uid`。重新导入同一账号时，省略 `max_concurrent` 保留原值。`GET /admin/state` 返回 `global_inflight`，各账号含 `inflight`、`max_concurrent` 和 `effective_max_concurrent`。

## 账号、代理与运行参数

账号和配置在 `RACCOON_DATA_DIR`（默认 `./data`）。首次启动生成 `settings.json`，也可提前复制配置模板 `configs/settings.example.json`（解压发布包后为根目录的 `settings.example.json`）。每个账号独立写入 `raccoon/<uid>.json`，临时文件同步后更名，Linux 权限 0600。令牌和代理凭据为明文，数据目录只给服务用户访问。使用独立目录，避免同一份可轮换凭据被两个服务同时刷新。不直接覆盖旧 Hub 的数据目录。

账号有在途请求时仍可停用、修改备注和重新授权。停用阻止后续分配，正在传输的响应可自然结束。删除账号、修改其 UA 或单独改绑出口需等请求结束。重新授权不会解除人工审核。备注、分组、权重和启停操作保留模型目录缓存。

每个账号有固定的 `user_agent`。自动值带独立随机实例标识，不嵌入 uid 或令牌。管理页可修改，拒绝重复值。模型、聊天、图片、余额和续期都使用对应 UA 和代理。配置示例片段如下。

```json
{
  "proxy_slots": [
    {"id":"zone-a","name":"出口 A","url":"http://proxy.example.org:8080","enabled":true,"max_accounts":5},
    {"id":"zone-b","name":"出口 B","url":"socks5h://user:password@proxy.example.org:1080","enabled":true,"max_accounts":5}
  ]
}
```

无代理池时直连。有池时按启用账号数选择负载最少且有容量的代理，绑定落盘；`max_accounts=0` 表示不限。添加首个代理时须容纳现有账号，可一次提交全部代理。手动绑定使用 `proxy_slot`，面板管理操作使用 `slot_id`。停用、故障或容量不足均不会自动切到直连。先重新分配账号再移除绑定的出口。面板可无凭据探测代理至上游首页的连接。管理 API 返回脱敏地址。

| 参数 | 默认 | 说明 |
|---|---:|---|
| RACCOON_HOST / RACCOON_PORT | 127.0.0.1 / 8788 | 监听地址，另支持 --host、--port、--data-dir |
| RACCOON_MAX_HANDLERS | 96 | 全部 HTTP 请求的处理上限 |
| RACCOON_MAX_CONCURRENT_CHAT | 32 | 配置文件缺少 global_max_concurrent 时的初始值，已保存的设置优先 |
| RACCOON_MAX_PAYLOAD_BYTES / RACCOON_MAX_IMAGE_PAYLOAD_BYTES | 16 / 24 MiB | 环境变量填写字节数 |
| RACCOON_UPSTREAM_POOL | 1 | 0 禁用连接复用，默认每个出口每主机 4 个空闲连接，60 秒回收 |
| RACCOON_CHAT_DEADLINE_SECONDS | 360 | 启动时覆盖对话总预算，0 关闭总预算 |
| RACCOON_KEEPALIVE_INTERVAL / RACCOON_CREDITS_INTERVAL / RACCOON_CHECKIN_INTERVAL | 1800 / 3600 / 21600 | 后台任务间隔秒数 |
| RACCOON_PUBLIC_ORIGIN | 空 | HTTPS 公网来源，用于 Secure Cookie，回调地址由 callback_base 单独配置 |
| RACCOON_TRUSTED_PROXIES | 空 | 可信反向代理的 CIDR，多个用逗号分隔，例如 `127.0.0.1/32,::1/128`。仅可信来源可使用 `X-Forwarded-For`，从右向左取第一个非可信地址 |
| FEIHU_API_USER / FEIHU_API_PASS / FEIHU_SMS_PROJECT_ID / FEIHU_SMS_BASE | 空 / 11825 | 飞狐账号、密码、项目 ID 与接口地址（覆盖面板配置，Base 多个用逗号分隔） |
| RACCOON_CHROMIUM_PATH | 自动探测 | 自动补号使用的 Chrome / Chromium / Edge 可执行文件路径 |

管理登录和管理接口 Bearer 口令共用按 IP 的失败次数限制。滚动 60 秒内失败 8 次后返回 HTTP 429 及 `Retry-After`。默认使用直连来源地址，部署在反向代理后请仅信任实际代理网段，并确保代理正确设置客户端地址。

面板「设置」可修改 `raccoon` 配置。令牌提前续期默认 300 秒，旧配置的有效窗口也限制在 300 秒内。成功刷新后一分钟内复用有效凭据。流式空闲上限 `body_timeout_seconds=300`，心跳 `stream_heartbeat_seconds=15`。目录缓存 600 秒，单号并发 2，小时预算默认关闭，按权重、空闲情况和会话亲和调度。失败冷却持久化，限制类事件可通过 `alert_webhook_url` 和 `alert_webhook_kind` 配置 JSON、飞书或企业微信告警。

`credits_auto_claim` 默认关闭。启用后定期刷新余额，并于北京时间 08:00 后查询流水、领取状态和待领提示。若需验证，返回官方页面链接供用户手动完成。图像成本可设置 `image_cost_points`，值为 0 且已知余额时尝试用前后差额估计。`usage.jsonl` 仅记请求元数据和用量，32 MiB 轮转一次。后台任务共用一个有界队列，串行执行。授权状态、旧版成功推理小时计数、会话、目录缓存和连接池驻留内存，服务只支持单进程写同一数据目录。

管理请求使用独立口令作为 Bearer，或通过面板登录使用 HttpOnly Cookie，Cookie 写操作需 `X-Raccoon-Admin: 1`。可用的主要接口如下。

- GET `/admin/state`、`/admin/accounts`、`/admin/models`、`/admin/usage?limit=200`、`/admin/proxies`。
- POST `/admin/settings`、`/admin/proxies/test`、`/admin/keepalive`、`/admin/models/refresh`、`/admin/credits/refresh`。
- POST `/admin/accounts/` 下的 `import`、`export`、`limits`、`recover`、`max-concurrent`、`qr/start`、`qr/poll`、`sms/send`、`sms/login`、`oauth/cancel`、`oauth/start`、`oauth/poll`、`oauth/callback`、`enable`、`disable`、`set-all`、`delete`、`test`、`credits`、`checkin`、`tasks`、`note`、`group`、`weight`、`disabled-models`、`reserve-credits`、`clear-cooldown`、`proxy`、`user-agent`。批量操作逐项保存。账号删除不可撤销。

## systemd 与 Docker

在解压目录执行以下命令。首次生成口令后妥善保管 `/etc/raccoon2api-go.env`。systemd 使用动态用户，持久目录为 `/var/lib/raccoon2api-go`。

```sh
sudo install -m 0755 raccoon2api-go /usr/local/bin/
sudo sh deploy/create-env.sh /etc/raccoon2api-go.env
sudo install -m 0644 deploy/raccoon2api-go.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now raccoon2api-go
sudo systemctl status raccoon2api-go
```

Docker Compose 从源码目录运行 `sh deploy/create-env.sh`，然后 `docker compose up -d --build`。默认使用 `Dockerfile`（内置 Chromium + Xvfb 浏览器环境，已配置 256MB `shm_size` 以支撑 Chromium 稳定运行）。如需远程通过 VNC 拖动滑块，在 `.env` 中加入 `RACCOON_VNC=1` 和 `RACCOON_VNC_PASSWORD=你的密码`，并放开 `docker-compose.yml` 中的 `5900` 端口映射。数据写入持久卷 `raccoon_data`，宿主机仅发布回环地址。已有 `.env` 时跳过生成。反向代理务必关闭请求日志中的 OAuth 查询参数。

## 开发与目录结构

Go 1.23+。项目目录按职责组织：

```text
.
├── cmd/raccoon2api-go/    # 程序入口（main）
├── internal/gateway/      # 网关核心逻辑、HTTP 路由、配置与测试（package gateway）
├── web/                   # 管理面板静态资源（panel.html、accounts.js、qr.js、captcha.html）与 go:embed
├── configs/               # 配置模板 settings.example.json
├── licenses/              # 第三方参考代码许可证
├── deploy/                # systemd 单元与 .env 生成脚本
└── scripts/pack/          # 跨平台发布打包工具（Go 编写）
```

- `make test`：运行 `go vet ./...` 和全部本地模拟上游测试。
- `make linux` / `make windows`：构建静态二进制到 `dist/`。
- `make package`（或 `go run ./scripts/pack`）：交叉编译 linux/amd64、linux/arm64、windows/amd64 三个目标，并生成对应的 `.tar.gz` / `.zip`、源码包 `raccoon2api-go-source.tar.gz` 和 `SHA256SUMS`。

可通过 `WB_RACCOON_ORIGIN`、`WB_RACCOON_LLM_BASE`、`WB_RACCOON_AUTH_BASE`、`WB_RACCOON_POINTS_BASE`、`WB_RACCOON_POINTS_V2_BASE` 指向可信测试服务，勿将真实令牌发送给不可信地址。

协议依据本地 raccoon2api 的 c163a97，服务端行为参考 raccoon2api-hub 的 cca8651。登录流程和备份结构参考 codearts2api 锁定的 dsh-providers-hub 75c33e8，二维码组件来自该项目。许可证见 `licenses/` 下的 `LICENSE.reference`、`LICENSE.hub` 和 `LICENSE.jet`（发布压缩包内位于根目录）。没有桌面扫描、设备绑定、桌面身份模拟或浏览器插件。没有移植 Hub 的验证码侧车、修改模型输出的伪压缩过滤或改写 max_tokens 的重试。与 Python 版的管理响应、错误分类和面板并非逐字段兼容。真实服务的原生 /messages、浏览器授权和代理连通性需在获授权的部署环境验收。
