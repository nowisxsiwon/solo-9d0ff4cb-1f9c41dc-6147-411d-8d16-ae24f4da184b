#!/usr/bin/env python3
"""上传接口的并发/失败注入测试（需要 fastapi、httpx；不需要 Docker/GCC 网络）。

直接以 ASGI 进程内方式驱动 app.main，覆盖自测脚本难以稳定复现的关键契约：
  A. 首次上传写盘失败 -> 返回 5xx，且该发布号查不到（404）；
  B. 已有发布号的换稿写盘失败 -> 返回 5xx，代次/状态/下载均保持不变，
     旧产物仍可完整下载；
  C. 新源码写盘"在途"（被阻塞住）期间 -> 当前稿可查询、已核验产物可下载、
     在途核验仍能提交结果；写盘完成并提交后旧下载立刻关闭；
  D. 并发换稿 -> 每个成功受理的请求各占一代，代次严格 +1，无重复；
     核验结果标注其代次与源码 SHA256，且与该代完整源码一致。

用法：
  PYTHONPATH=<deps> python3 -I scripts/test_atomic_upload.py
"""

from __future__ import annotations

import asyncio
import hashlib
import os
import sys
import tempfile
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SAMPLES = ROOT / "samples"

PASS = 0
FAIL = 0


def check(name: str, cond: bool, detail: str = "") -> None:
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  [PASS] {name}")
    else:
        FAIL += 1
        print(f"  [FAIL] {name} {detail}")


def configure(tmpdir: str) -> None:
    os.environ["DATA_DIR"] = tmpdir
    os.environ["VERIFY_DELAY_SECONDS"] = "0"
    sys.path.insert(0, str(ROOT))
    # -I 模式下 PYTHONPATH 不生效；允许通过该变量显式注入第三方依赖目录。
    pylibs = os.environ.get("VERIFY_SELFTEST_PYLIBS", "").strip()
    if pylibs:
        sys.path.insert(0, pylibs)


configure(tempfile.mkdtemp(prefix="atomic-upload-"))
import httpx  # noqa: E402
from httpx import ASGITransport  # noqa: E402

import app.main as main  # noqa: E402


def src(name: str) -> bytes:
    return (SAMPLES / name).read_bytes()


async def wait_status(client, rid: str, want: set[str], timeout: float = 30.0) -> dict:
    deadline = time.monotonic() + timeout
    last: dict = {}
    while time.monotonic() < deadline:
        r = await client.get(f"/releases/{rid}")
        last = r.json()
        if last.get("status") in want:
            return last
        await asyncio.sleep(0.2)
    raise AssertionError(f"等待 {want} 超时，最后：{last}")


async def upload(client, rid: str, data: bytes, name: str) -> httpx.Response:
    return await client.post(
        f"/releases/{rid}/source",
        files={"source": (name, data, "text/x-c")},
    )


class SlowWrite:
    """把 _write_snapshot_atomic 换成可被闸门卡住的版本，模拟慢速/失败写盘。"""

    def __init__(self, real, *, fail: bool = False, gate: threading.Event | None = None):
        self.real, self.fail, self.gate = real, fail, gate

    def __call__(self, staging: Path, data: bytes) -> None:
        if self.gate is not None:
            self.gate.wait(timeout=30)  # 阻塞线程池线程，模拟在途写盘
        if self.fail:
            raise OSError(28, "No space left on device")
        self.real(staging, data)


async def main_test() -> int:
    transport = ASGITransport(app=main.app)
    async with httpx.AsyncClient(transport=transport, base_url="http://t") as client:

        print("== A. 首次上传写盘失败：返回错误，发布号查不到 ==")
        rid = "atomic-first-fail"
        real = main._write_snapshot_atomic
        main._write_snapshot_atomic = SlowWrite(real, fail=True)
        try:
            r = await upload(client, rid, src("hello_pass.c"), "hello_pass.c")
        finally:
            main._write_snapshot_atomic = real
        check("首次写盘失败返回 5xx", r.status_code >= 500, str(r.status_code))
        check("错误信息说明未受理", "未受理" in r.text, r.text[:160])
        check("该发布号查询 404", (await client.get(f"/releases/{rid}")).status_code == 404)
        check("该发布号下载 404", (await client.get(f"/releases/{rid}/download")).status_code == 404)
        check("未在 /releases 中留下记录",
              all(x["release_id"] != rid for x in (await client.get("/releases")).json()["releases"]))
        check("失败未留下代次目录",
              not (main._release_dir(rid) / "gen1").exists())

        print("== B. 换稿写盘失败：原稿与代次照旧，旧下载仍可用 ==")
        rid = "atomic-swap-fail"
        assert (await upload(client, rid, src("hello_pass.c"), "hello_pass.c")).status_code == 201
        base_state = await wait_status(client, rid, {"passed"})
        base_dl = (await client.get(f"/releases/{rid}/download")).content
        check("基线：gen1 通过且可下载", base_state["generation"] == 1 and base_state["download_open"],
              str(base_state)[:120])
        main._write_snapshot_atomic = SlowWrite(real, fail=True)
        try:
            r = await upload(client, rid, src("path_mismatch.c"), "path_mismatch.c")
        finally:
            main._write_snapshot_atomic = real
        check("换稿写盘失败返回 5xx", r.status_code >= 500, str(r.status_code))
        state = (await client.get(f"/releases/{rid}")).json()
        check("代次仍是 1", state["generation"] == 1, str(state["generation"]))
        check("状态仍是 passed", state["status"] == "passed", state["status"])
        check("下载仍开放", state["download_open"] is True)
        check("源码指纹仍是原稿",
              state["source_sha256"] == hashlib.sha256(src("hello_pass.c")).hexdigest())
        dl = await client.get(f"/releases/{rid}/download")
        check("旧产物仍可下载 200 且字节一致", dl.status_code == 200 and dl.content == base_dl,
              str(dl.status_code))
        check("失败未增加磁盘代次",
              not (main._release_dir(rid) / "gen2").exists())
        check("未遗留暂存目录",
              not any(main._release_dir(rid).glob("upload-*")))

        print("== C1. 新源码写盘在途时：当前稿可查，已核验产物仍可下载 ==")
        rid = "atomic-inflight"
        assert (await upload(client, rid, src("hello_pass.c"), "hello_pass.c")).status_code == 201
        await wait_status(client, rid, {"passed"})
        gen1_dl = (await client.get(f"/releases/{rid}/download")).content
        gate = threading.Event()
        main._write_snapshot_atomic = SlowWrite(real, gate=gate)
        # 第二代上传：写盘被闸门卡住，尚未受理（代次/下载都还没变）
        t_blocked = asyncio.create_task(
            upload(client, rid, src("path_mismatch.c"), "path_mismatch.c")
        )
        await asyncio.sleep(0.3)
        t0 = time.monotonic()
        state = (await client.get(f"/releases/{rid}", timeout=2)).json()
        latency = time.monotonic() - t0
        check("写盘在途时查询立即返回（<1s）", latency < 1.0, f"{latency:.2f}s")
        check("在途期间仍显示已开放的 gen1 passed",
              state["generation"] == 1 and state["status"] == "passed"
              and state["download_open"] is True, str(state)[:150])
        dl = await client.get(f"/releases/{rid}/download", timeout=2)
        check("在途期间已通过核验的产物仍可下载",
              dl.status_code == 200 and dl.content == gen1_dl, str(dl.status_code))
        # 释放闸门：第二代写盘完成并提交，此刻才关闭旧下载
        gate.set()
        r2 = await t_blocked
        check("写盘完成后第二代受理 201", r2.status_code == 201, str(r2.status_code))
        check("受理即关闭旧下载，代次为 2",
              r2.json()["generation"] == 2 and r2.json()["download_open"] is False, r2.text[:120])
        check("受理后旧下载立即 409", (await client.get(f"/releases/{rid}/download")).status_code == 409)
        await wait_status(client, rid, {"passed", "failed", "mismatch"})

        print("== C2. 新源码写盘在途时：在途核验仍能提交结果 ==")
        rid = "atomic-inflight-verify"
        old_delay = main.VERIFY_DELAY_SECONDS
        main.VERIFY_DELAY_SECONDS = 2.0  # 让 gen1 核验处于在途
        try:
            assert (await upload(client, rid, src("hello_pass.c"), "hello_pass.c")).status_code == 201
            await asyncio.sleep(0.3)  # gen1 已受理，核验在延迟中（在途）
            gate2 = threading.Event()
            main._write_snapshot_atomic = SlowWrite(real, gate=gate2)
            t_blocked = asyncio.create_task(
                upload(client, rid, src("path_mismatch.c"), "path_mismatch.c")
            )
            await asyncio.sleep(0.3)
            check("此时 gen2 写盘被卡住、尚未受理",
                  (await client.get(f"/releases/{rid}")).json()["generation"] == 1)
            # 等 gen1 的核验在写盘在途期间完成并提交结果
            await asyncio.sleep(2.2)
            state = (await client.get(f"/releases/{rid}")).json()
            check("写盘在途期间 gen1 核验已提交为 passed",
                  state["generation"] == 1 and state["status"] == "passed", str(state)[:150])
            check("在途核验结果标注 gen1",
                  (state.get("latest_verification") or {}).get("generation") == 1)
            dl = await client.get(f"/releases/{rid}/download")
            check("在途期间 gen1 通过后立即可下载", dl.status_code == 200, str(dl.status_code))
            gate2.set()
            r2 = await t_blocked
            check("写盘完成后 gen2 受理 201", r2.status_code == 201 and r2.json()["generation"] == 2,
                  r2.text[:120])
            check("gen2 受理即关闭 gen1 下载",
                  (await client.get(f"/releases/{rid}/download")).status_code == 409)
        finally:
            main._write_snapshot_atomic = real
            main.VERIFY_DELAY_SECONDS = old_delay

        print("== D. 并发换稿：每次成功受理各占一代，核验读取该代完整源码 ==")
        rid = "atomic-concurrent"
        # 写盘函数增加 50ms 延迟，制造并发窗口，便于观察交错的代次分配。
        concurrent = {"now": 0, "max": 0}
        lock = threading.Lock()

        def tracking_write(staging: Path, data: bytes) -> None:
            with lock:
                concurrent["now"] += 1
                concurrent["max"] = max(concurrent["max"], concurrent["now"])
            time.sleep(0.05)
            real(staging, data)
            with lock:
                concurrent["now"] -= 1

        main._write_snapshot_atomic = tracking_write
        payloads = [
            f"/* marker {i} */\n#include <stdio.h>\n"
            f"int main(void){{ printf(\"m{i}\\n\"); return 0; }}\n".encode()
            for i in range(10)
        ]
        try:
            tasks = [
                upload(client, rid, payload, f"m{i}.c") for i, payload in enumerate(payloads)
            ]
            results = await asyncio.gather(*tasks)
            # 不同发布号互不阻塞：10 个不同发布号的上传写盘应真正并发。
            other = [
                upload(client, f"atomic-concurrent-{i}", payloads[i], f"m{i}.c")
                for i in range(10)
            ]
            concurrent["now"], concurrent["max"] = 0, 0
            await asyncio.gather(*other)
        finally:
            main._write_snapshot_atomic = real
        ok = [r for r in results if r.status_code == 201]
        check("全部 10 个并发换稿受理成功", len(ok) == 10,
              str([r.status_code for r in results]))
        check("不同发布号的写盘可并发进行（无全局串行锁）", concurrent["max"] >= 2,
              f"max concurrent writes={concurrent['max']}")
        gens = sorted(r.json()["generation"] for r in ok)
        check("同一发布号受理代次严格为 1..10 且不重复", gens == list(range(1, 11)), str(gens))
        state = await wait_status(client, rid, {"passed", "failed", "mismatch"})
        check("最终代次为 10", state["generation"] == 10, str(state["generation"]))
        check("最终状态 passed", state["status"] == "passed", state["status"])
        lv = state["latest_verification"]
        check("最终结果属于 gen10", lv.get("generation") == 10, str(lv.get("generation")))
        check("最终结果源码指纹与 gen10 完整源码一致",
              lv.get("source_sha256") == hashlib.sha256(payloads[9]).hexdigest())
        # 每次核验都读取自己代次的完整快照：检查 gen10 快照内容
        snap = main._snapshot_dir(rid, 10) / "source.c"
        check("gen10 快照内容等于该次上传的完整源码",
              snap.exists() and snap.read_bytes() == payloads[9])
        check("最终产物可下载", (await client.get(f"/releases/{rid}/download")).status_code == 200)
        # 等所有过期核验结束，确认旧代次被清理但最终代次保留
        await asyncio.sleep(1.5)
        leftover = sorted(p.name for p in main._release_dir(rid).glob("gen*"))
        check("只保留当前代次快照（过期代次已清理）", leftover == ["gen10"], str(leftover))



    print(f"\n结果：{PASS} 项通过，{FAIL} 项失败")
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main_test()))
