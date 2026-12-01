"""发布前核验服务（pre-release verification service）。

业务规则
--------
1. 按发布号（release_id）接收单文件 C 源码。
2. 每次核验取同一份源码快照，复制到两个干净的构建目录，分别用 GCC 编译；
   传给 GCC 的源码绝对路径互不相同。
3. 两个可执行文件逐字节一致 -> 校验通过，开放下载；否则报告首个差异位置。
4. 编译失败 -> 说明是哪一次编译（attempt 1/2）出错，并附 GCC 诊断信息。
5. 同一发布号可随时替换源码：换稿立即关闭旧下载（删除旧产物），
   旧核验即使晚结束，也只能看到自己所属的代次（generation），不能改写当前状态。
6. 新源码先原子写盘、后提交代次；写盘失败返回错误且不改动原有状态，
   首次上传失败的发布号在系统中不存在。写盘、核验、产物复制都在状态锁之外，
   写盘在途时查询/下载/在途核验均不受影响。

状态保存在进程内存中，文件落盘到 DATA_DIR（容器内为 /data，命名卷挂载）。
"""

from __future__ import annotations

import asyncio
import errno
import hashlib
import os
import re
import shutil
import subprocess
import time
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any, AsyncIterator, Optional

from fastapi import FastAPI, File, HTTPException, UploadFile
from fastapi.responses import StreamingResponse

# --------------------------------------------------------------------------- #
# 配置
# --------------------------------------------------------------------------- #

DATA_DIR = Path(os.environ.get("DATA_DIR", "/data")).resolve()
GCC_BIN = os.environ.get("GCC_BIN", "gcc")
GCC_ARGS = ["-O2", "-std=c11", "-Wall"]
MAX_SOURCE_BYTES = int(os.environ.get("MAX_SOURCE_BYTES", str(1024 * 1024)))
# 核验开始前的固定等待秒数，仅用于演示/自测"换稿交错"。生产可设为 0。
VERIFY_DELAY_SECONDS = float(os.environ.get("VERIFY_DELAY_SECONDS", "0"))
COMPILE_TIMEOUT = int(os.environ.get("COMPILE_TIMEOUT", "120"))

RELEASE_ID_RE = re.compile(r"^[A-Za-z0-9._-]{1,64}$")
RELEASE_STATUS = ("uploaded", "verifying", "passed", "failed", "mismatch")

RELEASES: dict[str, "ReleaseRecord"] = {}
# 保护 RELEASES 字典与各发布号内部状态的全局异步锁。
# 协程内的关键区只做内存操作，绝不等待磁盘：写盘等阻塞操作要么通过
# asyncio.to_thread 在锁外完成，要么在锁内只做极短的元数据操作。
# 由此保证"新源码写盘期间"（可能很久，如磁盘满/卡顿）查询与下载不会被卡住。
STATE_LOCK = asyncio.Lock()
# 后台任务的强引用集合：asyncio 仅弱持有 task，换稿后 running_task 被替换时，
# 旧任务若失去唯一引用会在运行途中被 GC 回收。任务结束后自行出集。
BACKGROUND_TASKS: set[asyncio.Task[None]] = set()
# 每个发布号一把上传锁：同一发布号的换稿请求串行处理，不同发布号互不阻塞。
# 持锁期间只做本代次的原子写盘，绝不占用 STATE_LOCK，因此同一发布号的大源码
# 写盘在途时，查询/下载接口（只取 STATE_LOCK）仍可立即可用。
UPLOAD_LOCKS: dict[str, asyncio.Lock] = {}
# 正在核验中的 (release_id, generation)。清理磁盘时跳过这些代次，
# 避免删除仍被 GCC/复制流程读取的快照。
ACTIVE_VERIFICATIONS: set[tuple[str, int]] = set()


# --------------------------------------------------------------------------- #
# 数据模型
# --------------------------------------------------------------------------- #


class ReleaseRecord:
    """单个发布号的全部可变状态。"""

    def __init__(self, release_id: str) -> None:
        self.release_id = release_id
        self.generation = 0  # 已受理的最新一代；download_open 绑定该代次
        self.filename: Optional[str] = None
        self.source_sha256: Optional[str] = None
        self.source_size: int = 0
        self.uploaded_at: Optional[float] = None
        self.status: str = "uploaded"
        self.artifact_path: Optional[Path] = None  # 仅校验通过时存在
        self.latest_result: Optional[dict[str, Any]] = None
        # 当前在跑的核验任务（每个发布号同一时刻最多一个，换稿不取消旧任务，
        # 而是以 generation 判定结果归属）。
        self.running_task: Optional[asyncio.Task[None]] = None

    def public_state(self) -> dict[str, Any]:
        """返回可直接序列化的对外状态。"""
        return {
            "release_id": self.release_id,
            "generation": self.generation,
            "status": self.status,
            "filename": self.filename,
            "source_size": self.source_size,
            "source_sha256": self.source_sha256,
            "uploaded_at": self.uploaded_at,
            "download_open": self.artifact_path is not None,
            "latest_verification": self.latest_result,
        }


# --------------------------------------------------------------------------- #
# 路径与快照辅助
# --------------------------------------------------------------------------- #


def _release_dir(release_id: str) -> Path:
    return DATA_DIR / "releases" / release_id


def _staging_dir(release_id: str, token: int) -> Path:
    return _release_dir(release_id) / f"upload-{token}"


def _publish_snapshot_blocking(release_id: str, staging: Path, gen: int) -> Path:
    """把已写好的暂存快照目录重命名为正式代次目录（原子、极快）。

    只有调用方在锁内确认本代次将被受理后才执行；失败会清理暂存目录。
    该代次尚未提交，不可能有核验在读；若磁盘上仍有同名遗留目录
    （例如上次进程退出后残留），先清掉再 rename。
    """
    dest = _snapshot_dir(release_id, gen)
    try:
        if dest.exists():
            shutil.rmtree(dest, ignore_errors=True)
        os.replace(staging, dest)
    except OSError:
        shutil.rmtree(staging, ignore_errors=True)
        raise
    return dest


def _snapshot_dir(release_id: str, generation: int) -> Path:
    return _release_dir(release_id) / f"gen{generation}"


def _artifact_path(release_id: str, generation: int) -> Path:
    return _release_dir(release_id) / f"artifact-gen{generation}.bin"


def _validate_release_id(release_id: str) -> None:
    if not RELEASE_ID_RE.fullmatch(release_id):
        raise HTTPException(
            status_code=400,
            detail=(
                "release_id 仅允许 1-64 位字母、数字、点、下划线、短横线，"
                "以避免路径穿越"
            ),
        )


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def _write_snapshot_atomic(staging_dir: Path, data: bytes) -> None:
    """把源码原子地落到暂存目录，失败则整体回滚。

    步骤：写临时文件并 fsync -> 重命名为 source.c -> fsync 目录。
    任一步失败都会清理本代暂存目录并抛出 OSError；调用方据此拒绝本次上传，
    且不提交任何内存状态。只有本函数成功返回后，该代次才被视为"已受理"。
    """
    source = staging_dir / "source.c"
    tmp = staging_dir / ".source.c.tmp"
    try:
        staging_dir.mkdir(parents=True, exist_ok=True)
        with open(tmp, "wb") as fh:
            fh.write(data)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, source)
        dir_fd = os.open(staging_dir, os.O_RDONLY)
        try:
            os.fsync(dir_fd)
        finally:
            os.close(dir_fd)
    except OSError:
        tmp.unlink(missing_ok=True)
        shutil.rmtree(staging_dir, ignore_errors=True)
        raise


def _remove_paths_blocking(paths: list[Path]) -> None:
    """在线程池、锁外删除过期代次的目录/产物。

    调用方在锁内确定待删列表（例如 gen<=N 且 N 至少落后当前受理代次两代），
    因此待删代次一定没有正在运行的核验在读取它们。
    """
    for path in paths:
        try:
            if path.is_dir():
                shutil.rmtree(path, ignore_errors=True)
            else:
                path.unlink(missing_ok=True)
        except OSError:
            pass


# --------------------------------------------------------------------------- #
# 核验核心（阻塞型工作，放到线程池执行）
# --------------------------------------------------------------------------- #


def _run_gcc(source_abs: Path, output_abs: Path) -> tuple[int, str, str]:
    """单次 GCC 编译，返回 (returncode, stdout, stderr)。"""
    proc = subprocess.run(
        [GCC_BIN, *GCC_ARGS, "-o", str(output_abs), str(source_abs)],
        capture_output=True,
        text=True,
        timeout=COMPILE_TIMEOUT,
    )
    return proc.returncode, proc.stdout, proc.stderr


def _first_difference(path_a: Path, path_b: Path) -> dict[str, Any]:
    """定位两个二进制的首个逐字节差异。"""
    size_a = path_a.stat().st_size
    size_b = path_b.stat().st_size
    chunk = 1024 * 1024
    offset = 0
    with path_a.open("rb") as fa, path_b.open("rb") as fb:
        while True:
            ca = fa.read(chunk)
            cb = fb.read(chunk)
            if not ca and not cb:
                break
            bound = min(len(ca), len(cb))
            for i in range(bound):
                if ca[i] != cb[i]:
                    start = max(0, i - 8)
                    return {
                        "kind": "byte",
                        "offset": offset + i,
                        "offset_hex": hex(offset + i),
                        "byte_in_attempt1": ca[i],
                        "byte_in_attempt2": cb[i],
                        "context_attempt1_hex": ca[start : min(bound, i + 9)].hex(),
                        "context_attempt2_hex": cb[start : min(bound, i + 9)].hex(),
                    }
            if len(ca) != len(cb):
                return {
                    "kind": "length",
                    "offset": offset + bound,
                    "offset_hex": hex(offset + bound),
                    "reason": "共同前缀之后一个文件先结束",
                    "size_attempt1": size_a,
                    "size_attempt2": size_b,
                }
            offset += chunk
    return {"kind": "none"}


def _verify_blocking(release_id: str, generation: int) -> dict[str, Any]:
    """在线程池中执行的完整核验流程。

    两个构建目录是各自独立、每次新建的干净目录；GCC 收到的源码绝对路径不同：
        <snapshot>/build1/source.c
        <snapshot>/build2/source.c
    """
    snap = _snapshot_dir(release_id, generation)
    source_snapshot = snap / "source.c"
    build1 = snap / "build1"
    build2 = snap / "build2"
    # 干净目录：先整体删除再创建，杜绝上一次核验的残留。
    shutil.rmtree(build1, ignore_errors=True)
    shutil.rmtree(build2, ignore_errors=True)
    build1.mkdir(parents=True, exist_ok=True)
    build2.mkdir(parents=True, exist_ok=True)

    src1 = build1 / "source.c"
    src2 = build2 / "source.c"
    shutil.copyfile(source_snapshot, src1)
    shutil.copyfile(source_snapshot, src2)
    out1 = build1 / "program"
    out2 = build2 / "program"

    attempts = [
        {
            "attempt": 1,
            "source_path": str(src1.resolve()),
            "output_path": str(out1.resolve()),
        },
        {
            "attempt": 2,
            "source_path": str(src2.resolve()),
            "output_path": str(out2.resolve()),
        },
    ]

    started_at = time.time()
    # ---- 第一次编译 ----
    try:
        rc1, so1, se1 = _run_gcc(src1.resolve(), out1.resolve())
    except subprocess.TimeoutExpired:
        return _result(
            "failed", generation, started_at, attempts,
            failed_attempt=1, message=f"第 1 次编译超过 {COMPILE_TIMEOUT}s 被终止",
        )
    attempts[0]["returncode"] = rc1
    attempts[0]["stderr_tail"] = se1[-4000:]
    if rc1 != 0:
        attempts[1]["status"] = "skipped（第 1 次已失败）"
        return _result(
            "failed", generation, started_at, attempts,
            failed_attempt=1, message="第 1 次编译（attempt 1）失败",
        )

    # ---- 第二次编译 ----
    try:
        rc2, so2, se2 = _run_gcc(src2.resolve(), out2.resolve())
    except subprocess.TimeoutExpired:
        return _result(
            "failed", generation, started_at, attempts,
            failed_attempt=2, message=f"第 2 次编译超过 {COMPILE_TIMEOUT}s 被终止",
        )
    attempts[1]["returncode"] = rc2
    attempts[1]["stderr_tail"] = se2[-4000:]
    if rc2 != 0:
        return _result(
            "failed", generation, started_at, attempts,
            failed_attempt=2, message="第 2 次编译（attempt 2）失败",
        )

    # ---- 逐字节比对 ----
    diff = _first_difference(out1, out2)
    if diff["kind"] != "none":
        return _result(
            "mismatch", generation, started_at, attempts,
            first_difference=diff,
            size_attempt1=out1.stat().st_size,
            size_attempt2=out2.stat().st_size,
            sha256_attempt1=_sha256_file(out1),
            sha256_attempt2=_sha256_file(out2),
            message="两个可执行文件存在字节差异",
        )

    return _result(
        "passed", generation, started_at, attempts,
        size=out1.stat().st_size,
        sha256_attempt1=_sha256_file(out1),
        sha256_attempt2=_sha256_file(out2),
        message="两次编译产物逐字节一致",
    )


def _result(status: str, generation: int, started_at: float,
            attempts: list[dict[str, Any]], **extra: Any) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "status": status,
        "generation": generation,
        "started_at": started_at,
        "finished_at": time.time(),
        "duration_seconds": round(time.time() - started_at, 3),
        "attempts": attempts,
    }
    payload.update(extra)
    return payload


# --------------------------------------------------------------------------- #
# FastAPI
# --------------------------------------------------------------------------- #


@asynccontextmanager
async def lifespan(app: FastAPI) -> Any:
    (DATA_DIR / "releases").mkdir(parents=True, exist_ok=True)
    yield


app = FastAPI(
    title="发布前双路径 GCC 核验服务",
    description=(
        "按发布号接收单文件 C 源码，在两个干净目录、以不同的源码绝对路径各用 GCC "
        "编译一次；两个可执行文件逐字节一致才开放下载。换稿即关闭旧下载，"
        "旧核验代次过期后不会改写当前状态。"
    ),
    version="1.0.0",
    lifespan=lifespan,
)


@app.get("/", tags=["meta"])
async def root() -> dict[str, str]:
    return {"service": "release-verify", "docs": "/docs"}


@app.get("/health", tags=["meta"])
async def health() -> dict[str, Any]:
    gcc = shutil.which(GCC_BIN)
    return {"status": "ok", "gcc": gcc, "data_dir": str(DATA_DIR)}


@app.post("/releases/{release_id}/source", tags=["releases"],
          status_code=201,
          summary="上传或替换某发布号的 C 源码，并自动发起一次核验",
          responses={
              201: {"description": "源码已写入并受理，代次 +1，旧下载关闭，核验开始"},
              400: {"description": "发布号非法、源码为空或含 NUL 字节"},
              413: {"description": "源码超过 MAX_SOURCE_BYTES"},
              500: {"description": "源码写盘失败；本次未受理，发布号原有状态不变（首次上传则查不到）"},
          })
async def upload_source(
    release_id: str,
    source: UploadFile = File(..., description="单文件 C 源码（multipart 上传）"),
) -> dict[str, Any]:
    _validate_release_id(release_id)

    # 先把上传内容完整读到内存并做大小限制，避免超大文件落盘。
    data = await source.read()
    if len(data) == 0:
        raise HTTPException(status_code=400, detail="上传的源码为空")
    if len(data) > MAX_SOURCE_BYTES:
        raise HTTPException(
            status_code=413,
            detail=f"源码超过大小限制 {MAX_SOURCE_BYTES} 字节（实际 {len(data)}）",
        )
    if b"\x00" in data:
        raise HTTPException(status_code=400, detail="源码中不允许包含 NUL 字节")

    # 同一发布号的换稿请求串行：并发上传不会互相覆盖，每个成功受理的请求
    # 增加一代。不同发布号使用不同锁，互不阻塞。
    upload_lock = UPLOAD_LOCKS.setdefault(release_id, asyncio.Lock())
    upload_token = time.time_ns()

    async with upload_lock:
        # ---- 1) 只读内存快照（不碰磁盘），用于失败时报告未变的状态 ----
        async with STATE_LOCK:
            existing = RELEASES.get(release_id)
        first_upload = existing is None
        before_gen = existing.generation if existing is not None else 0
        before_status = existing.status if existing is not None else "uploaded"
        before_open = existing.artifact_path is not None if existing is not None else False

        # ---- 2) 锁外原子写盘到暂存目录（可能很慢，期间查询/下载不受影响） ----
        staging = _staging_dir(release_id, upload_token)
        try:
            await asyncio.to_thread(_write_snapshot_atomic, staging, data)
        except OSError as exc:
            err = _describe_write_error(exc)
            if first_upload:
                raise HTTPException(
                    status_code=500,
                    detail=(
                        f"源码写盘失败（{err}）；该发布号此前不存在，本次未受理，"
                        "查询该发布号将返回 404。"
                    ),
                )
            raise HTTPException(
                status_code=500,
                detail=(
                    f"新源码写盘失败（{err}）；本次未受理，"
                    f"发布号 {release_id} 仍保持第 {before_gen} 代"
                    f"（状态={before_status}，download_open={before_open}）。"
                ),
            )

        # ---- 3) 锁内提交：代次 +1，关闭旧下载，发起核验 ----
        async with STATE_LOCK:
            current = RELEASES.get(release_id)
            if current is None:
                current = ReleaseRecord(release_id)
                RELEASES[release_id] = current
            gen = current.generation + 1
            # 把暂存快照转正到确切的代次目录；rename 是原子的，失败则不提交。
            try:
                _publish_snapshot_blocking(release_id, staging, gen)
            except OSError as exc:
                # 若是本请求刚创建的发布号，撤销它，保持"首次失败即查不到"。
                if current.generation == 0 and not current.latest_result:
                    RELEASES.pop(release_id, None)
                raise HTTPException(
                    status_code=500,
                    detail=f"源码快照落盘失败（{exc}）；本次未受理，发布号状态未变更。",
                )

            current.generation = gen
            # 换稿：立即关闭旧下载。unlink 是元数据操作，不会长时间阻塞；
            # 若此刻仍有下载在用旧产物，已打开的 fd 会继续读完。
            if current.artifact_path is not None:
                try:
                    current.artifact_path.unlink(missing_ok=True)
                except OSError:
                    pass
                current.artifact_path = None

            current.filename = source.filename or "source.c"
            current.source_size = len(data)
            current.source_sha256 = hashlib.sha256(data).hexdigest()
            current.uploaded_at = time.time()
            current.status = "verifying"
            current.latest_result = None

            task = asyncio.create_task(_verify_task(release_id, gen))
            BACKGROUND_TASKS.add(task)
            task.add_done_callback(BACKGROUND_TASKS.discard)
            current.running_task = task
            # 核验在途集合：清理逻辑据此跳过仍被读取的快照代次。
            ACTIVE_VERIFICATIONS.add((release_id, gen))
            state = current.public_state()
            # 只清理与本次代次至少隔两代的遗留：gen-1 可能仍在核验中，不能碰。
            garbage = _collect_garbage(release_id, gen - 1)

        # ---- 4) 锁外清理过期代次的磁盘文件（待删代次必然已无核验在读） ----
        if garbage:
            await asyncio.to_thread(_remove_paths_blocking, garbage)

    state["message"] = (
        f"已接收第 {gen} 代源码并发起核验；"
        f"旧下载（如有）已关闭。轮询 GET /releases/{release_id} 查看结果。"
    )
    return state


def _collect_garbage(release_id: str, max_generation: int) -> list[Path]:
    """列出 <= max_generation 的快照目录与旧产物，供锁外删除。

    跳过 ACTIVE_VERIFICATIONS 中的代次（调用方通常在锁内调用，集合一致）。
    """
    if max_generation <= 0:
        return []
    paths: list[Path] = []
    for old in _release_dir(release_id).glob("gen*"):
        m = re.fullmatch(r"gen(\d+)", old.name)
        if (m and int(m.group(1)) <= max_generation
                and (release_id, int(m.group(1))) not in ACTIVE_VERIFICATIONS):
            paths.append(old)
    for old_art in _release_dir(release_id).glob("artifact-gen*.bin*"):
        m = re.fullmatch(r"artifact-gen(\d+)\.bin(\.tmp)?", old_art.name)
        if m and int(m.group(1)) <= max_generation:
            paths.append(old_art)
    for staging in _release_dir(release_id).glob("upload-*"):
        if not staging.name.endswith(".tmp"):
            paths.append(staging)  # 残留的失败暂存目录
    return paths


def _describe_write_error(exc: OSError) -> str:
    name = {errno.ENOSPC: "磁盘空间不足", errno.EACCES: "权限不足",
            errno.EROFS: "只读文件系统"}.get(exc.errno, type(exc).__name__)
    return f"{name}: {exc.strerror or exc}"


async def _verify_task(release_id: str, generation: int) -> None:
    """后台核验任务。结束时只在自己仍是最新代次时回写状态与下载产物。"""
    # 演示用固定等待，便于在核验期间换稿。
    if VERIFY_DELAY_SECONDS > 0:
        await asyncio.sleep(VERIFY_DELAY_SECONDS)
    try:
        result = await asyncio.to_thread(_verify_blocking, release_id, generation)
    except Exception as exc:  # 兜底：任何意外都收敛成 failed，而不是 500 挂死
        result = {
            "status": "failed",
            "generation": generation,
            "finished_at": time.time(),
            "message": f"核验过程发生内部错误：{type(exc).__name__}: {exc}",
            "attempts": [],
        }

    async with STATE_LOCK:
        # 本代核验已结束：从在途集合移除，之后清理逻辑可以安全删除其快照。
        ACTIVE_VERIFICATIONS.discard((release_id, generation))
        rec = RELEASES.get(release_id)
        if rec is None or rec.generation != generation:
            # 换稿后旧核验晚结束：结果仅丢弃，绝不能改写当前状态/重开下载。
            # 清理放在锁外进行（见下方），避免 rmtree 卡住查询/下载。
            stale_cleanup = True
            stale_paths = [
                _snapshot_dir(release_id, generation),
                _artifact_path(release_id, generation),
            ]
            copy_artifact = False
        else:
            stale_cleanup = False
            stale_paths = []
            # 守卫：本代次的快照必须在核验开始时已被完整写入（原子 rename 保证）。
            # 正常路径下上传先落盘、后提交代次，所以这里一定存在；若不存在说明
            # 磁盘状态异常，不得把"没读过源码"误当作通过。
            if result["status"] == "passed" and not (
                _snapshot_dir(release_id, generation) / "build1" / "program"
            ).exists():
                result = {
                    "status": "failed",
                    "generation": generation,
                    "finished_at": time.time(),
                    "message": "核验产物缺失，未开放下载",
                    "attempts": [],
                }
            # 结果必定标注其所属代次与源码指纹，便于确认核验读的是该代完整源码。
            result["generation"] = generation
            result["source_sha256"] = rec.source_sha256
            rec.latest_result = result
            copy_artifact = result["status"] == "passed"
            if not copy_artifact:
                # failed / mismatch：直接收敛，下载保持关闭。
                rec.artifact_path = None
                rec.status = result["status"]

    if stale_cleanup:
        await asyncio.to_thread(_remove_paths_blocking, stale_paths)
        return

    if copy_artifact:
        # 锁外复制到临时文件再原子 rename：下载方看不到半截产物，
        # 复制较大产物时也不会卡住查询/下载。复制完成才开放下载。
        src_bin = _snapshot_dir(release_id, generation) / "build1" / "program"
        dest = _artifact_path(release_id, generation)
        tmp = dest.with_name(dest.name + ".tmp")
        try:
            await asyncio.to_thread(shutil.copyfile, src_bin, tmp)
            await asyncio.to_thread(os.chmod, tmp, 0o755)
            await asyncio.to_thread(os.replace, tmp, dest)
        except OSError as exc:
            await asyncio.to_thread(tmp.unlink, True)
            async with STATE_LOCK:
                rec = RELEASES.get(release_id)
                if rec is not None and rec.generation == generation:
                    rec.artifact_path = None
                    rec.status = "failed"
                    rec.latest_result = {
                        **(rec.latest_result or result),
                        "status": "failed",
                        "message": f"产物落盘失败，未开放下载：{exc}",
                    }
            return

        async with STATE_LOCK:
            rec = RELEASES.get(release_id)
            stale_artifact = None
            if rec is not None and rec.generation == generation:
                rec.artifact_path = dest
                rec.status = "passed"
            else:
                # 复制期间已换稿：本代产物不得对外可见，立即清理。
                stale_artifact = dest

        if stale_artifact is not None:
            await asyncio.to_thread(_remove_paths_blocking, [stale_artifact])


@app.get("/releases", tags=["releases"], summary="列出全部发布号及其状态")
async def list_releases() -> dict[str, Any]:
    async with STATE_LOCK:
        return {
            "releases": [
                RELEASES[rid].public_state() for rid in sorted(RELEASES)
            ]
        }


@app.get("/releases/{release_id}", tags=["releases"],
         summary="查询某发布号的当前状态与最近一次核验结果")
async def get_release(release_id: str) -> dict[str, Any]:
    _validate_release_id(release_id)
    async with STATE_LOCK:
        rec = RELEASES.get(release_id)
        if rec is None:
            raise HTTPException(status_code=404, detail="发布号不存在")
        return rec.public_state()


@app.get("/releases/{release_id}/download", tags=["releases"],
         summary="下载核验通过的可执行文件；未通过或已换稿则拒绝")
async def download_artifact(release_id: str) -> StreamingResponse:
    _validate_release_id(release_id)
    # 只在锁内做内存判断并拿到文件路径/代次，随后在锁外打开与流式读取。
    # 不要在锁内把整个产物读进内存或等待磁盘：换稿上传的大文件写盘期间，
    # 已通过核验的当前代次仍应可下载。
    async with STATE_LOCK:
        rec = RELEASES.get(release_id)
        if rec is None:
            raise HTTPException(status_code=404, detail="发布号不存在")
        if rec.artifact_path is None:
            raise HTTPException(
                status_code=409,
                detail=(
                    f"当前下载未开放（状态={rec.status}，代次={rec.generation}）。"
                    "仅当最近一代源码双路径核验通过时才可下载；换稿后需重新核验。"
                ),
            )
        path = rec.artifact_path
        gen = rec.generation

    try:
        # 锁外打开，并取一次文件大小；open 之后即使换稿删除了该路径，
        # 已打开的 fd 仍能读完旧产物（Unix 语义）。
        fh = await asyncio.to_thread(open, path, "rb")
        try:
            size = (await asyncio.to_thread(os.fstat, fh.fileno())).st_size
        except OSError:
            await asyncio.to_thread(fh.close)
            raise
    except OSError:
        # 理论上不应发生（换稿时 artifact_path 已置空）；给出明确的 409。
        raise HTTPException(
            status_code=409,
            detail=f"当前下载未开放（产物已不可读，代次={gen}）。",
        )

    async def _stream() -> AsyncIterator[bytes]:
        try:
            while True:
                chunk = await asyncio.to_thread(fh.read, 65536)
                if not chunk:
                    break
                yield chunk
        finally:
            await asyncio.to_thread(fh.close)

    return StreamingResponse(
        _stream(),
        media_type="application/octet-stream",
        headers={
            "Content-Disposition": (
                f'attachment; filename="{release_id}-gen{gen}.bin"'
            ),
            "Content-Length": str(size),
        },
    )
