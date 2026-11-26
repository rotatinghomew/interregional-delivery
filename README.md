# 跨区绿电交割与改约后端

省间售电柜台的交易提交、整份方案确认、通道预约/释放回执、改约在途、重启恢复和交割承诺查询服务。

- 仅使用 Python 3.11 标准库与 SQLite。
- HTTP 服务为 `python3 -m http.server` 同风格的标准库实现。
- 通道请求/回执严格使用 [《通道交易交换》](docs/exchange.md) 的格式。
- 客户视图与交割岗读取同一张 `commitments` 承诺表；未被通道最终接受的方案不会变成可交割承诺。

## 1. 启动联调通道与后端

```sh
# 终端 A：通道方回执脚本，默认 127.0.0.1:8412
python3 peer.py --port 8412

# 终端 B：本后端；DB 可任意指定，重启同一文件即可恢复在途请求
GREENBACK_DB=/tmp/greenback.sqlite3 \
GREENBACK_CHANNEL_BASE=http://127.0.0.1:8412 \
python3 server.py --port 8000
```

启动时若库中没有企业，会自动导入 `data/buyers.json`、`offers.json`、`limits.json` 和
`reconciliation.json`。也可以在空库后调用：

```sh
curl -sS -X POST http://127.0.0.1:8000/admin/seed \
  -H 'Content-Type: application/json' \
  -d '{"reset": true}'
```

健康检查：

```sh
curl -sS http://127.0.0.1:8000/health
```

服务重启后，恢复线程会先立即轮询一次 `unknown/pending/ready/sending` 的通道请求，之后按
`GREENBACK_RECOVER_INTERVAL`（默认 2 秒）轮询。也可手动调用
`POST /recovery/run` 或单个请求的 `/channel/requests/{id}/recover`。

## 2. 核心 API

所有请求和响应均为 JSON。时间使用带时区的 ISO 8601，电量为整数 kWh，金额为整数分。

| 方法与路径 | 用途 |
| --- | --- |
| `POST /purchase-requests` / `POST /buyers` | 提交购电申请：窗上下限、替补组、绿电比例、总价款上限 |
| `GET /purchase-requests` | 列出购电企业/申请 |
| `GET /customers/{BX或P编号}` | 客户回查申请、方案、承诺、改约和接替谱系 |
| `POST /offers` | 送端报价：窗、可承担电量、每 kWh 价格、green/mixed、有效期 |
| `GET /offers` / `GET /availability?window=noon&at=...` | 报价与当前送端/通道可用量 |
| `POST /limits` / `POST /channel/limits` | 提交通道方带版本限额和 `impacted` 预约名单 |
| `GET /limits?route=R-E` | 查看限额版本 |
| `POST /plans` | 交易员提出多送端、多通道整份方案或改约方案；可传 `"hold": true` 立即做本地预留 |
| `POST /plans/{id}/hold` | 为已创建的方案补做未提交通道的本地预留 |
| `POST /plans/{id}/confirm` | 客户确认整份方案；原子校验容量、约束、有效期和事实版本 |
| `POST /plans/{id}/refresh` | 报价/限额变化后按当前事实重算并生成新 `basis_token` |
| `POST /plans/{id}/cancel` | 撤方案；本地预留直接释放，已接受外部分段走 release |
| `POST /rebooks` / `POST /rebooking-orders` | 改约单别名，请求体可含 `takeovers`/`original_reservation_id` |
| `POST /rebooks/{id}/confirm` | 客户确认改约；超授权时必须是客户本人/带重新确认标记 |
| `GET /rebooks/{id}` | 查看在途状态、原承诺、新分段、待清外部占用和通道请求 |
| `POST /rebooks/{id}/poll` / `.../recover` / `.../cancel` | 轮询、恢复、撤改并清理替补方案的外部占用 |
| `POST /reservations/{leg_id}/release` | 释放本地预留或向通道发释放 |
| `GET /reservations` / `GET /occupancy?external=1` | 全部预留、已占用/已释放/未知/待清占用 |
| `GET /commitments?buyer_id=BX-01&history=1` | 当前可兑现承诺，`history=1` 含已接替/已撤销历史 |
| `GET /delivery?window=noon` | 交割岗按窗查可靠预约、最低保底缺口和组总量缺口 |
| `GET /channel/requests` / `GET /channel/requests/{id}` | 通道请求体、HTTP 状态和原始回执 |
| `POST /recovery/run` | 重启后或网络异常后恢复所有未决请求 |

还暴露标准 WSGI callable：`greenback.wsgi:application`，根目录 `app.py` 中别名为
`app` / `application`。

## 3. 状态与一致性规则

### 方案、预留和承诺

- 方案分段使用调用方给定的 `leg_id`；该 ID 同时作为通道回执中的 `leg_id`，接受后也是释放时的
  `reservation_id`。
- `POST /plans` 默认保存方案但不抢占容量；可传 `"hold": true` 做客户审阅期本地预留。
- 客户确认时在同一个 SQLite 写事务中复查：
  - 窗 min/max；
  - 替补组 `min_total`；
  - 绿电比例（整数交叉相乘，避免浮点误差）；
  - 整笔价款上限；
  - 送端剩余电量；
  - 当前有效通道版本和窗容量；
  - 方案/报价有效期与 `basis_token`。
- 确认后分段进入 `submitting/unknown/pending/accepted/declined` 等状态；除
  `declined/released/revoked/expired` 外，即使结果未知也继续占用容量，不会卖给另一申请。
- 多段方案只有全部被通道接受且事实仍有效，才写入 `commitments`。任一段被明确拒绝，不产生新的可交割
  承诺；已接受的其他分段保留为待清理外部占用，等待撤改/释放。

### 原预约不先释放

改约通过 `takeovers` 说明承接的原预约和电量。新预约全部成功前：

- 原 `commitments` 仍为 `active`，交割岗继续看到原承诺；
- 新分段不是 active commitment，客户不会就同一份电量看到两份可兑现承诺；
- 新分段已经占用送端/通道容量，未知回执也不会释放可售额度。

新方案全部接受后，同一事务内写入新承诺、核减/接替旧承诺并记录
`commitment_lineage`，随后才释放已完全接替的旧外部分段。

### 未知回执和重启

POST 连接中断、超时或进程在回执落库前退出，都会持久化为 `unknown`/`sending`。恢复时优先 GET 原请求
路径；若远端返回 404 且本地从未确认发出，再用同一请求号重发相同请求体。请求体严格保持：

```json
{"action":"reserve","legs":[{"leg_id":"NEW-M","route":"R-E","window":"noon","kwh":740}]}
```

释放请求严格保持：

```json
{"action":"release","reservation_ids":["NEW-M"]}
```

### 限额削减

`POST /limits` 保存所有版本，但只让每个 route 的最高非旧版本参与后续容量计算。迟到的旧 revision 不会
覆盖新状态。只有限额 `impacted` 点名的预约会被标记 `revoked` 并停止占用；未点名的已接受预约继续有效、
继续交割。被点名为撤销的旧承诺转为 `revoked`，交割板给出窗保底缺口和组总量缺口。

### 价格授权和旧确认

每个方案保存 `basis_token`，覆盖企业约束、分段价格、电源类别、通道限额版本/费用、承接关系和有效期。
确认或撤改时可传 `basis_token` / `approval_token` / `If-Match`；若通道限额或报价事实已经变化，返回
`409 stale_basis/facts_changed` 和当前影响试算，必须调用 `/refresh` 或用新 token 重新确认。

`change.delta_cents` 按所有-in 单位总价（报价电费 + 通道费）计算同一批承接电量的差价；同时返回
`energy_delta_cents` 与 `route_fee_delta_cents` 便于核对。差价超过企业 `max_change_cents`、跨出允许替补组
或出现无原预约对应的新电量时，改约必须由客户重新确认。原始 `budget_cents` 始终约束所有当前有效分段的
合计价格。

## 4. 联调脚本中的 P-17 示例

`data/peer.json` 固定期待 reserve `/reservations/rebook-17` 和 release
`/reservations/release-17`。创建并确认：

```sh
curl -sS -X POST http://127.0.0.1:8000/rebooks \
  -H 'Content-Type: application/json' \
  -d '{
    "id":"PLAN-17-RB",
    "rebook_id":"RB-17",
    "buyer_id":"BX-01",
    "channel_request_id":"rebook-17",
    "release_request_id":"release-17",
    "at":"2027-02-01T10:10:00+08:00",
    "legs":[
      {"leg_id":"NEW-M","offer_id":"S-M2","qty":740},
      {"leg_id":"NEW-E","offer_id":"S-E2","qty":40}
    ],
    "takeovers":[{"reservation_id":"OLD-M","qty":780}]
  }'

curl -sS -X POST http://127.0.0.1:8000/rebooks/RB-17/confirm \
  -H 'Content-Type: application/json' \
  -H 'X-Customer-Id: BX-01' \
  -d '{"at":"2027-02-01T10:10:00+08:00"}'
```

第一次 reserve POST 被通道断开，状态为 `unknown`；轮询/恢复后得到 `NEW-M accepted`、
`NEW-E declined`，改约为 `needs_cleanup`，原未受影响的 `OLD-E` 仍是唯一 active commitment。

```sh
curl -sS -X POST http://127.0.0.1:8000/rebooks/RB-17/recover
curl -sS http://127.0.0.1:8000/rebooks/RB-17

# 撤改：释放已被通道接受的 NEW-M；release 先 pending，再轮询到 accepted
curl -sS -X POST http://127.0.0.1:8000/rebooks/RB-17/cancel -H 'Content-Type: application/json' -d '{}'
curl -sS -X POST http://127.0.0.1:8000/channel/requests/release-17/poll
curl -sS http://127.0.0.1:8000/occupancy?external=1
curl -sS 'http://127.0.0.1:8000/delivery?window=noon'
curl -sS http://127.0.0.1:8000/customers/P-17
```

## 5. 测试

```sh
python3 -m unittest discover -s tests -v
```

新增的 `tests/test_backend.py` 覆盖约束/绿电/预算、本地预留、容量并发、旧限额削减、peer 丢响应、
分段拒绝后的清理、release pending、SQLite 重启恢复、陈旧 `basis_token` 和 HTTP/WSGI 路由。

## 资料源（原有说明）

在项目根目录启动本地资料源，可按 JSON 文件名访问记录：

```sh
python3 -m http.server --bind 127.0.0.1 --directory data 8411
```

外方回执联调由 `peer.py` 提供，结构和重放语义见 [《通道交易交换》](docs/exchange.md)。
