# 冷存录波包调阅平台（Flask + Docker Compose）

检修员复核振动异常时反复调阅冷存录波包的演示平台：内置 5 份带 SHA-256 校验值的
样例冷包，支持申请调阅、下载、归还，恢复过程可暂停/继续，可模拟冷包损坏，
并实时查看调阅单状态与热卷用量。值班员还能在网页上挂起“下一次冷盘读/热卷写”
模拟磁盘卡顿并手动放行，超阈值的单次读写自动记入最近 20 条卡顿记录（服务端记录，
网页没开也不丢）。

## 目录结构

```
app/
  app.py               # Flask 应用（页面 + JSON API + 后台恢复线程）
  templates/index.html # 调阅台页面（2 秒自动刷新）
  requirements.txt
  Dockerfile
docker-compose.yml     # 一键启动
tests/test_flow.py       # 端到端实测脚本（HTTP，场景 A–E）
tests/test_slowio_unit.py # 卡顿监控单元自测（直接驱动 run_blocking_io）
```

## 启动

```bash
docker compose up --build
# 打开 http://localhost:8080
```

环境变量（compose 中已给默认值）：

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `HOT_QUOTA_BYTES` | 67108864（64 MiB） | 热卷字节限额 |
| `RESTORE_CHUNK_BYTES` | 1048576（1 MiB） | 恢复分块大小 |
| `RESTORE_CHUNK_DELAY` | 0.15 | 每块恢复耗时（秒），模拟冷盘慢速恢复 |
| `SLOW_IO_THRESHOLD_SEC` | 1.0 | 单次磁盘读写告警阈值（秒），只计读写本身；运行时可在网页/API 调整 |

冷盘（`/data/cold`）与热卷（`/data/hot`）用 named volume 持久化；冷包原件与
`manifest.json` 校验清单首次启动时生成，之后直接加载。

## 规则实现

- **冷盘保留原件**：恢复只是从冷盘读出拷贝，原件永不改动；“模拟损坏”只是在
  恢复读取时注入坏块，用于演示校验失败。
- **同包并发调阅合用一次恢复**：恢复进行中或已就绪的同包申请，直接挂到同一
  热副本上，只计一份占用；校验通过后各单调阅同一文件下载。
- **热卷按字节限额**：副本在恢复开始即按整包大小预留计入占用（拷贝中也占额）。
- **装不下时回收闲置副本**：按最久未用顺序回收“无未归还调阅单”的就绪副本；
  有未归还单的副本一律保留；回收完仍放不下则拒绝申请（HTTP 409）。
- **恢复失败**：删除 `.part` 残件并释放本次预留占用；等这份副本的调阅单置为
  “失败”并带校验错误信息；其他已可下载的调阅单不受影响。
- **暂停/继续**：恢复中的副本可暂停（进度停滞、占用保留），再继续。
- **归还**：调阅单归还后副本转为闲置，可被自动/手动回收。
- **磁盘读写卡顿监控**：
  - 值班员在网页选择“下一次冷盘读卡住”或“下一次热卷写卡住”，对应读写发生时
    即阻塞，页面显示卡顿类型、包号、已等待时长与期间等待这份恢复的调阅单，
    再点“手动放行（正常返回）”或“放行并模拟报错”结束；同一时刻只允许一个挂起。
  - **计时口径**：只计这一次读/写本身花的时间（被挂起等待放行的时间属于本次
    读写，也计入）；暂停等待、分块间 `RESTORE_CHUNK_DELAY` 延时、SHA-256 校验
    都在读写之外，不计入。
  - 任何单次读写（无论是否由模拟卡顿触发）耗时 ≥ 告警阈值就入列，**同一次读写
    只记一条**，记录标明冷盘读/热卷写、包号、耗时、结果（正常返回/报错）和
    **期间曾等这份恢复的调阅单**；读写结束后才来的单不会补进旧记录。模拟卡顿的
    记录另带挂起时间，自然慢读写该字段为空。
  - 卡顿记录由后台线程写入服务端内存（`deque(maxlen=20)`），**只保留最近 20 条**，
    网页没开照样记录，回查走 `GET /api/slow-io` 或刷新页面。
  - 卡顿期间同包调阅照常受理并合用同一恢复；报错结束按恢复失败处理：残件与占用
    清掉、等这份副本的调阅单置失败，记录结果标为报错。
  - `POST /api/reset` 会撤掉挂起、放行卡住的读写并清空卡顿记录（阈值保留）。

## 页面与 API

页面：热卷用量条、冷包表（申请调阅/模拟损坏）、热副本表（暂停/继续/回收）、
磁盘读写卡顿监控区（挂起下一次冷读/热写、手动放行、阈值设置、当前卡顿状态、
最近 20 条卡顿记录）、调阅单表（下载/归还）。

JSON API（实测脚本使用）：`GET /api/status`、`POST /api/orders`、
`POST /api/orders/<id>/return`、`POST /api/packages/<id>/corrupt`、
`POST /api/copies/<id>/pause`、`POST /api/reset`，下载走
`GET /orders/<id>/download`。

卡顿监控专用 API：

| 接口 | 说明 |
| --- | --- |
| `POST /api/io-blocks` | body `{"kind":"COLD_READ"\|"HOT_WRITE"}`，挂起下一次指定类型读写；已有挂起/卡顿时返回 409 |
| `POST /api/io-blocks/release` | body `{"fail": false}`，放行当前卡顿；`fail=true` 让该次读写以报错结束；无卡顿时 409 |
| `GET /api/slow-io` | 返回阈值、历史上限、挂起/卡顿状态与最近 20 条卡顿记录（最新在前） |
| `POST /api/slow-io/threshold` | body `{"threshold_sec": 1.0}` 运行时调整阈值；非正数返回 400 |

卡顿记录字段：`seq`（读写序号，落记录时分配）、`kind`（`COLD_READ`/`HOT_WRITE`）、
`package_id`（包号）、`copy_id`、`elapsed_sec`（本次读写耗时秒）、
`result`（`OK`/`ERROR`）、`error`、`order_ids`（期间等待该恢复的调阅单）、
`started_at`、`scheduled_at`（模拟卡顿的挂起时间；自然慢读写为空串）。

## 实测

```bash
pip install requests
BASE_URL=http://localhost:8080 python3 tests/test_flow.py
```

实测脚本覆盖五个场景：A 同包并发调阅、B 恢复失败、C 热卷限额/回收/拒绝、
D 暂停/继续、E 磁盘读写卡顿监控（冷读/热写卡顿与手动放行、卡顿中加单、
同一次读写只记一条、结束后新单不补录、暂停/延时/校验不计耗时、最近 20 条上限、
报错结束、关页后服务端回查、阈值调整与挂起冲突）。本仓库最近一次实测结果见
下文“实测结果”。

另有卡顿监控单元自测（不依赖 HTTP，直接驱动 `run_blocking_io`，覆盖自然慢读写
入列、低于阈值不入列、真实报错标 ERROR、复位放行不落记录）：

```bash
PYTHONPATH=app python3 -I tests/test_slowio_unit.py
```

## 实测结果（最近一次）

环境无 Docker，使用与容器一致的 gunicorn 单 worker 16 线程方式本地启动
（`SLOW_IO_THRESHOLD_SEC=0.3`、`RESTORE_CHUNK_DELAY=0.02`，数据目录放 /tmp）后：

- `tests/test_flow.py`：**59 项检查全部通过、0 失败**（场景 A–E，连续两轮稳定）。
- `tests/test_slowio_unit.py`：**16 项检查全部通过**。
- 页面表单路由（挂起/放行/阈值）与渲染人工核对正常；`docker-compose.yml`
  通过 YAML 解析校验。

## 注意

- 调阅单/热副本状态保存在进程内存中，故须单进程运行（gunicorn 已固定
  `--workers 1 --threads 16`）；重启后热卷清空、调阅单不保留。
- `POST /api/reset` 会清空全部状态并擦除热卷，仅用于演示与实测。
