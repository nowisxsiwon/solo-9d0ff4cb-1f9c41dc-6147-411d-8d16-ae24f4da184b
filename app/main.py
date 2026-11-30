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

状态保存在进程内存中，文件落盘到 DATA_DIR（容器内为 /data，命名卷挂载）。
"""

from __future__ import annotations

import asyncio
import hashlib
import os
import re
import shutil
import subprocess
import time
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any, Optional

from fastapi import FastAPI, File, Form, HTTPException, UploadFile
from fastapi.responses import FileResponse, JSONResponse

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
# 协程内关键区均不做阻塞操作（磁盘读写通过线程池），单把锁足够。
STATE_LOCK = asyncio.Lock()
# 后台任务的强引用集合：asyncio 仅弱持有 task，换稿后 running_task 被替换时，
# 旧任务若失去唯一引用会在运行途中被 GC 回收。任务结束后自行出集。
BACKGROUND_TASKS: set[asyncio.Task[None]] = set()


# --------------------------------------------------------------------------- #
# 数据模型
# --------------------------------------------------------------------------- #


class ReleaseRecord:
    """单个发布号的全部可变状态。"""

    def __init__(self, release_id: str) -> None:
        self.release_id = release_id
        self.generation = 0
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
          summary="上传或替换某发布号的 C 源码，并自动发起一次核验")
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

    async with STATE_LOCK:
        rec = RELEASES.get(release_id)
        if rec is None:
            rec = ReleaseRecord(release_id)
            RELEASES[release_id] = rec

        # 换稿：代次 +1，立即关闭旧下载并删除旧产物。
        rec.generation += 1
        gen = rec.generation
        if rec.artifact_path is not None:
            try:
                rec.artifact_path.unlink(missing_ok=True)
            except OSError:
                pass
            rec.artifact_path = None

        snap = _snapshot_dir(release_id, gen)
        snap.mkdir(parents=True, exist_ok=True)
        snap_src = snap / "source.c"
        # 在线程池落盘，避免阻塞事件循环。
        await asyncio.to_thread(snap_src.write_bytes, data)

        # 清理更早代次的遗留快照/产物。gen-1 的任务可能仍在运行，
        # 不能碰它的快照（其结束时会自行清理）；只处理 gen-2 及更早。
        rdir = _release_dir(release_id)
        for old in rdir.glob("gen*"):
            m = re.fullmatch(r"gen(\d+)", old.name)
            if m and int(m.group(1)) <= gen - 2:
                await asyncio.to_thread(shutil.rmtree, old, True)
        for old_art in rdir.glob("artifact-gen*.bin"):
            m = re.fullmatch(r"artifact-gen(\d+)\.bin", old_art.name)
            if m and int(m.group(1)) < gen:
                try:
                    old_art.unlink(missing_ok=True)
                except OSError:
                    pass

        rec.filename = source.filename or "source.c"
        rec.source_size = len(data)
        rec.source_sha256 = hashlib.sha256(data).hexdigest()
        rec.uploaded_at = time.time()
        rec.status = "verifying"
        rec.latest_result = None

        task = asyncio.create_task(_verify_task(release_id, gen))
        BACKGROUND_TASKS.add(task)
        task.add_done_callback(BACKGROUND_TASKS.discard)
        rec.running_task = task
        rec_addrs = rec.public_state()

    rec_addrs["message"] = (
        f"已接收第 {gen} 代源码并发起核验；"
        f"旧下载（如有）已关闭。轮询 GET /releases/{release_id} 查看结果。"
    )
    return rec_addrs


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
        rec = RELEASES.get(release_id)
        if rec is None or rec.generation != generation:
            # 换稿后旧核验晚结束：结果仅丢弃，绝不能改写当前状态/重开下载。
            # 此时旧任务已不再使用自己的快照目录，整体清理该过期代次的
            # 快照、构建目录与可能残留的产物，避免磁盘无限增长。
            try:
                shutil.rmtree(_snapshot_dir(release_id, generation), ignore_errors=True)
            except OSError:
                pass
            try:
                _artifact_path(release_id, generation).unlink(missing_ok=True)
            except OSError:
                pass
            return

        rec.latest_result = result
        if result["status"] == "passed":
            # 以第一次编译的产物作为下载文件（两者已逐字节一致）。
            src_bin = (
                _snapshot_dir(release_id, generation) / "build1" / "program"
            )
            dest = _artifact_path(release_id, generation)
            await asyncio.to_thread(shutil.copyfile, src_bin, dest)
            os.chmod(dest, 0o755)
            rec.artifact_path = dest
            rec.status = "passed"
        else:
            rec.artifact_path = None
            rec.status = result["status"]  # failed / mismatch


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
async def download_artifact(release_id: str) -> FileResponse:
    _validate_release_id(release_id)
    async with STATE_LOCK:
        rec = RELEASES.get(release_id)
        if rec is None:
            raise HTTPException(status_code=404, detail="发布号不存在")
        if rec.artifact_path is None or not rec.artifact_path.exists():
            raise HTTPException(
                status_code=409,
                detail=(
                    f"当前下载未开放（状态={rec.status}，代次={rec.generation}）。"
                    "仅当最近一代源码双路径核验通过时才可下载；换稿后需重新核验。"
                ),
            )
        path = rec.artifact_path
        return FileResponse(
            path,
            media_type="application/octet-stream",
            filename=f"{release_id}-gen{rec.generation}.bin",
        )
