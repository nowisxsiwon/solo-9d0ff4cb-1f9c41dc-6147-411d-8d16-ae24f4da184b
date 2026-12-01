# 发布前双路径 GCC 核验服务

用 FastAPI 实现的发布前核验服务：按发布号接收**单文件 C 源码**，每次核验取同一份源码快照，
在两个**干净目录**里各用 GCC 编译一次，且传给 GCC 的**源码绝对路径互不相同**；
两个可执行文件**逐字节一致**才开放下载。编译失败会指明是哪一次出错，产物不同会报告首个差异位置。

## 业务规则与实现对应

| 规则 | 实现 |
| --- | --- |
| 按发布号接收单文件 C 源码 | `POST /releases/{release_id}/source`（multipart 上传） |
| 同一份源码编译两次 | 上传时先落盘为不可变快照 `gen{N}/source.c`，两次编译都从该快照复制 |
| 两个干净目录、绝对路径不同 | 每次核验新建并清空 `gen{N}/build1`、`gen{N}/build2`，GCC 分别收到 `…/build1/source.c` 与 `…/build2/source.c` |
| 逐字节一致才开放下载 | 通过后才生成 `artifact-genN.bin`，`GET /releases/{id}/download` 仅在产物存在时返回 200，否则 409 |
| 编译失败指明哪次出错 | 结果中给出 `failed_attempt`（1 或 2）与该次 GCC 的 stderr；第一次失败时第二次跳过 |
| 产物不同报告首个差异位置 | 分块逐字节扫描，返回首个差异偏移（十进制/十六进制）、两侧字节值与上下文；长度不同也会报告 |
| 核验期间可替换同一发布号源码 | 每次成功受理的上传 `generation + 1`（同一发布号上传串行化），受理后发起新一代核验 |
| 换稿即关闭旧下载 | 新稿**写盘并原子转正**后才在锁内 `unlink` 旧产物、置空 `artifact_path`，随后才返回；写盘失败则不关闭 |
| 写盘失败不破坏原稿 | 写盘失败返回 5xx，不提交任何内存状态：代次、状态、旧产物全部照旧；首次上传失败则该发布号查不到（404） |
| 新源码写盘期间服务不中断 | 写盘在锁外的线程池执行，`STATE_LOCK` 只保护内存；期间当前稿可查询、已通过核验的产物可流式下载、在途核验仍能提交结果 |
| 核验读取该代次的完整源码 | 源码以「临时文件 + fsync + 原子 rename」落成 `gen{N}/source.c`，提交代次后核验才开始；结果标注 `generation` 与该代 `source_sha256` |
| 旧核验晚结束不改写当前状态 | 后台任务结束时比对自己的代次与当前代次，过期则丢弃结果并清理自身快照，绝不回写状态/重开下载 |

并发模型：单 uvicorn worker + `asyncio` 锁保护全部内存状态；写盘、GCC、产物复制等阻塞操作
通过 `asyncio.to_thread` 在线程池执行，且**都在 `STATE_LOCK` 之外**完成。同一发布号另有一把
上传锁保证换稿串行、代次单调递增；不同发布号互不阻塞。状态保存在进程内存，文件落盘到 `/data`
（Docker 命名卷）。

## 目录结构

```
app/main.py            FastAPI 应用与核验逻辑
Dockerfile             基于 gcc:14，内含 GCC + Python + 依赖
docker-compose.yml     一键启动，命名卷持久化 /data
requirements.txt       Python 依赖（版本固定）
samples/
  hello_pass.c         样例 1：预期通过（产物逐字节一致）
  path_mismatch.c      样例 2：预期 mismatch（__FILE__ 嵌入不同绝对路径）
  compile_fail.c       样例 3：预期 failed（第 1 次编译即报错）
scripts/self_test.py   端到端自测（49 项检查，纯标准库）
scripts/test_atomic_upload.py  上传接口并发/写盘失败注入测试（37 项，需 httpx）
```

## 用 Docker Compose 启动

```bash
docker compose up --build
# 服务监听 http://localhost:8000
```

镜像内已包含 GCC（核验工具）和全部 Python 依赖。`docker-compose.yml` 里
`VERIFY_DELAY_SECONDS=2` 会让每次核验开始前固定等待 2 秒，方便在界面上演示
"核验期间换稿"；生产环境可设为 0。

## 在 /docs 演示

打开 <http://localhost:8000/docs>（Swagger UI），按下面顺序操作：

1. `POST /releases/{release_id}/source`：`release_id` 填例如 `demo`，
   `source` 选择 `samples/hello_pass.c`，Execute。响应中 `status=verifying`、`download_open=false`。
2. `GET /releases/{release_id}`：几秒后看到 `status=passed`，
   `latest_verification.attempts` 里两次编译的 `source_path` 分别位于 `build1`、`build2`，
   两个 SHA256 相同，`download_open=true`。
3. `GET /releases/{release_id}/download`：下载 ELF 可执行文件（响应头
   `Content-Disposition` 带代次文件名）。
4. 重新调用上传接口，`source` 改选 `samples/path_mismatch.c`：响应立刻显示
   `generation=2`、`download_open=false`（旧下载当场关闭）；核验结束后 `status=mismatch`，
   `first_difference` 给出首个差异字节偏移。
5. 再换成 `samples/compile_fail.c`：`status=failed`，`failed_attempt=1` 并附 GCC 诊断；
   此时下载接口返回 409。
6. 换稿交错演示：上传一个大源码后立刻再次上传新源码（compose 已配置 2 秒在途窗口），
   旧核验即使更晚结束，`GET /releases/{id}` 的代次、状态和下载都只反映最新一代。
7. 上传失败演示（需只读 `/data` 或磁盘满）：可用 `docker compose run --rm` 换一个只读
   挂载的实例后调用上传，响应为 **500** 且 `detail` 说明本次未受理；随后查询旧发布号，
   代次/状态/下载均未变化。首次上传失败的发布号查询得到 **404**。
8. 写盘在途演示：`docker compose up` 默认 `VERIFY_DELAY_SECONDS=2` 的延迟发生在核验阶段，
   而写盘在提交前完成；要观察"写盘在途"可上传大文件，期间并发调用
   `GET /releases/{id}`（当前稿）与 `GET /releases/{id}/download`（已通过产物）均立即返回。

## API 一览

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/health` | 健康检查，回显 GCC 路径 |
| GET | `/releases` | 列出全部发布号状态 |
| POST | `/releases/{release_id}/source` | 上传/替换源码并自动发起核验（201） |
| GET | `/releases/{release_id}` | 查询当前状态与最近一次核验详情 |
| GET | `/releases/{release_id}/download` | 下载通过核验的产物（未开放时 409） |

`release_id` 限 1–64 位字母、数字、点、下划线、短横线；源码默认上限 1 MiB（`MAX_SOURCE_BYTES`）。

## 本地自测

自测脚本自带服务启动逻辑，也可对已运行的服务执行：

```bash
# 方式一：脚本自行拉起临时服务（需要环境中已有 fastapi/uvicorn，可用 VERIFY_SELFTEST_PYLIBS 指依赖目录）
python3 -I scripts/self_test.py

# 方式二：对 compose 启动的服务执行
python3 -I scripts/self_test.py --base-url http://localhost:8000
```

覆盖：健康检查、路径差异（不同绝对路径且产物一致/不一致）、失败 attempt 定位、
首个差异偏移、换稿关闭下载、**重型核验在途换稿的交错场景（旧核验晚结束不改写状态）**、
失败后恢复、输入校验，共 49 项断言。

上传接口的失败注入与并发测试（进程内 ASGI，不需要启动容器）：

```bash
# 需 httpx；可用 PYTHONPATH 指向已装依赖的目录
python3 -I scripts/test_atomic_upload.py
```

覆盖：首次上传写盘失败（5xx 且查不到）、换稿写盘失败（原稿/代次/旧下载不变）、
写盘在途时查询与下载立即可用、写盘在途时在途核验仍能提交结果、并发换稿代次严格递增
且核验读取该代完整源码，共 37 项断言。

## 配置项（环境变量）

| 变量 | 默认值 | 说明 |
| --- | --- | --- |
| `DATA_DIR` | `/data` | 快照、构建目录与产物的根目录 |
| `GCC_BIN` | `gcc` | GCC 可执行文件 |
| `MAX_SOURCE_BYTES` | `1048576` | 单次上传源码大小上限 |
| `COMPILE_TIMEOUT` | `120` | 单次编译超时秒数 |
| `VERIFY_DELAY_SECONDS` | `0`（compose 为 `2`） | 核验开始前固定等待，仅用于演示交错 |

## 已知边界 / 余项

- 状态保存在进程内存，重启后需重新上传；文件在命名卷中保留但不会自动恢复内存状态。
- 单 uvicorn worker 设计；多 worker 水平扩展需要把状态与锁迁移到外部存储（如 Redis/数据库）。
- 未做身份认证与限流，默认假设部署在可信内网；对外暴露前需补认证、配额与上传审计。
- 逐字节可复现依赖工具链本身的可复现性；本服务固定编译参数（`-O2 -std=c11 -Wall`），
  不使用会注入路径的 `-g`。若源码主动嵌入路径（如 `__FILE__`、`__DATE__` 相关宏），
  两次产物会不同——这正是 `path_mismatch.c` 演示的预期行为。
- 写盘失败以 500 返回；未实现"重试/续传"，需调用方重新上传。写盘期间上传请求持有
  `multipart` 临时文件（FastAPI 已读入内存并校验大小），不会长期占用锁。
- 并发换稿时，后写盘完成的请求按提交顺序获得更大代次；响应中的 `generation` 即该次
  成功受理的最终代次。若同一发布号短时间大量换稿，磁盘上短暂的暂存目录会被后续上传清理。
