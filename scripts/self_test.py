#!/usr/bin/env python3
"""端到端自测脚本（仅使用 Python 标准库，建议以 `python3 -I` 运行）。

覆盖场景：
  1. 健康检查与 GCC 可用性；
  2. 路径差异：通过样例的两次编译使用不同的源码绝对路径，产物逐字节一致并开放下载；
  3. 编译失败：指明是哪一次 attempt 出错并带 GCC 诊断；
  4. 产物不同：报告首个差异的字节偏移；
  5. 换稿关闭旧下载：通过 -> 换稿后下载立即 409；
  6. 换稿交错（核心）：重型源码核验在途时换成轻量源码并通过，
     旧核验晚结束不得改写当前状态；
  7. 失败后重新上传可恢复下载。

用法：
  python3 -I scripts/self_test.py [--base-url URL]
不带 --base-url 时，脚本会自行用 uvicorn 在临时端口启动服务并在结束后清理。
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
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


def http(method: str, url: str, data: bytes | None = None,
         filename: str | None = None) -> tuple[int, object]:
    if data is None:
        req = urllib.request.Request(url, method=method)
    else:
        boundary = "----selftest-boundary-7d2f"
        body = (
            f"--{boundary}\r\n"
            f'Content-Disposition: form-data; name="source"; '
            f'filename="{filename or "source.c"}"\r\n'
            "Content-Type: text/x-c\r\n\r\n"
        ).encode() + data + f"\r\n--{boundary}--\r\n".encode()
        req = urllib.request.Request(
            url, data=body, method=method,
            headers={"Content-Type": f"multipart/form-data; boundary={boundary}"},
        )
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            return resp.status, resp.read()
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read()


def jget(url: str) -> tuple[int, dict]:
    code, raw = http("GET", url)
    return code, json.loads(raw.decode()) if raw else {}


def download(url: str) -> tuple[int, bytes, str]:
    try:
        with urllib.request.urlopen(url, timeout=10) as r:
            return r.status, r.read(), r.headers.get("Content-Disposition", "")
    except urllib.error.HTTPError as e:
        return e.code, e.read(), ""


def wait_status(base: str, rid: str, want: set[str], timeout: float = 90.0) -> dict:
    deadline = time.monotonic() + timeout
    last: dict = {}
    while time.monotonic() < deadline:
        _, raw = http("GET", f"{base}/releases/{rid}")
        last = json.loads(raw.decode())
        if last.get("status") in want:
            return last
        time.sleep(0.2)
    raise AssertionError(f"等待状态 {want} 超时，最后状态：{json.dumps(last, ensure_ascii=False)[:400]}")


def upload(base: str, rid: str, source_path: Path) -> tuple[int, dict]:
    code, raw = http("POST", f"{base}/releases/{rid}/source",
                     data=source_path.read_bytes(), filename=source_path.name)
    return code, json.loads(raw.decode())


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--base-url", default=None)
    args = ap.parse_args()

    proc = None
    tmpdir = None
    if args.base_url:
        base = args.base_url.rstrip("/")
        owns_server = False
    else:
        owns_server = True
        tmpdir = tempfile.mkdtemp(prefix="verify-selftest-")
        port = 8765
        env = os.environ.copy()
        env["DATA_DIR"] = tmpdir
        # 1 秒在途窗口，保证“核验期间换稿/下载被拒”可被稳定观测；
        # 与 docker-compose.yml 中 VERIFY_DELAY_SECONDS=2 为同一机制。
        env["VERIFY_DELAY_SECONDS"] = "1"
        # -I 模式下 PYTHONPATH 不生效；通过临时启动器显式注入第三方库目录
        # （容器内 uvicorn 为系统安装时该变量可留空）。
        pylibs = os.environ.get("VERIFY_SELFTEST_PYLIBS", "").strip()
        launcher = Path(tmpdir) / "_launcher.py"
        launcher.write_text(
            "import runpy, sys\n"
            + (f"sys.path.insert(0, {pylibs!r})\n" if pylibs else "")
            + "sys.argv = ['uvicorn', 'app.main:app', '--host', '127.0.0.1', "
            f"'--port', '{port}', '--workers', '1']\n"
            "runpy.run_module('uvicorn', run_name='__main__')\n"
        )
        proc = subprocess.Popen(
            [sys.executable, "-I", str(launcher)],
            cwd=str(ROOT), env=env,
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
        )
        base = f"http://127.0.0.1:{port}"
        for _ in range(100):
            try:
                urllib.request.urlopen(f"{base}/health", timeout=1)
                break
            except OSError:
                if proc.poll() is not None:
                    out = proc.stdout.read().decode() if proc.stdout else ""
                    raise SystemExit(f"服务启动失败：\n{out}")
                time.sleep(0.2)
        else:
            proc.kill()
            raise SystemExit("服务启动超时")

    try:
        print("== 1. 健康检查 ==")
        code, health = jget(f"{base}/health")
        check("GET /health 返回 200", code == 200, str(health))
        check("容器/环境内 GCC 可用", bool(health.get("gcc")), str(health))

        print("== 2. 通过样例：不同绝对路径，产物逐字节一致 ==")
        rid = "rel-pass"
        code, st = upload(base, rid, SAMPLES / "hello_pass.c")
        check("上传返回 201", code == 201, str(st))
        check("初始状态 verifying", st.get("status") == "verifying", str(st.get("status")))
        st = wait_status(base, rid, {"passed", "failed", "mismatch"})
        check("核验通过", st.get("status") == "passed", json.dumps(st, ensure_ascii=False)[:500])
        lv = st.get("latest_verification") or {}
        attempts = lv.get("attempts") or []
        check("核验包含 2 次编译", len(attempts) == 2, str(attempts))
        paths = [a.get("source_path", "") for a in attempts]
        check("两次源码绝对路径不同", len(set(paths)) == 2 and all(p.startswith("/") for p in paths),
              str(paths))
        check("路径分别位于 build1/build2",
              any("/build1/source.c" in p for p in paths)
              and any("/build2/source.c" in p for p in paths), str(paths))
        check("两次 SHA256 一致",
              lv.get("sha256_attempt1") == lv.get("sha256_attempt2")
              and bool(lv.get("sha256_attempt1")), str(lv))
        check("状态显示下载开放", st.get("download_open") is True)
        # 下载
        dl_code, blob, cd = download(f"{base}/releases/{rid}/download")
        check("下载返回 200", dl_code == 200, str(dl_code))
        check("下载内容非空且为 ELF", blob[:4] == b"\x7fELF", str(blob[:8]))
        check("下载文件名带代次", "gen1" in cd, cd)
        check("下载字节与服务端记录大小一致", len(blob) == lv.get("size"),
              f"{len(blob)} vs {lv.get('size')}")

        print("== 3. 编译失败样例：指明出错的是哪一次 ==")
        rid = "rel-fail"
        code, st = upload(base, rid, SAMPLES / "compile_fail.c")
        check("上传返回 201", code == 201, str(st))
        st = wait_status(base, rid, {"passed", "failed", "mismatch"})
        check("状态为 failed", st.get("status") == "failed", json.dumps(st, ensure_ascii=False)[:400])
        lv = st.get("latest_verification") or {}
        check("失败的是第 1 次编译", lv.get("failed_attempt") == 1, str(lv.get("failed_attempt")))
        check("回传 GCC 诊断信息", "error" in json.dumps(lv).lower(), str(lv)[:300])
        check("失败时下载关闭", st.get("download_open") is False)
        code, _ = jget(f"{base}/releases/{rid}/download")
        check("失败状态下载被拒绝 409", code == 409, str(code))

        print("== 4. 路径嵌入样例：产物不同，报告首个差异位置 ==")
        rid = "rel-mismatch"
        code, st = upload(base, rid, SAMPLES / "path_mismatch.c")
        check("上传返回 201", code == 201, str(st))
        st = wait_status(base, rid, {"passed", "failed", "mismatch"})
        check("状态为 mismatch", st.get("status") == "mismatch",
              json.dumps(st, ensure_ascii=False)[:400])
        lv = st.get("latest_verification") or {}
        diff = lv.get("first_difference") or {}
        check("给出首个差异偏移", isinstance(diff.get("offset"), int) and diff["offset"] >= 0,
              str(diff))
        check("差异处两个字节不同",
              diff.get("byte_in_attempt1") != diff.get("byte_in_attempt2"), str(diff))
        check("两次哈希不同",
              lv.get("sha256_attempt1") != lv.get("sha256_attempt2"), str(lv))
        check("mismatch 时下载关闭", st.get("download_open") is False)
        code, _ = jget(f"{base}/releases/{rid}/download")
        check("mismatch 状态下载被拒绝 409", code == 409, str(code))

        print("== 5. 换稿即关闭旧下载 ==")
        rid = "rel-swap"
        upload(base, rid, SAMPLES / "hello_pass.c")
        st = wait_status(base, rid, {"passed"})
        check("第一代核验通过并开放下载", st.get("download_open") is True)
        code, st2 = upload(base, rid, SAMPLES / "path_mismatch.c")
        check("换稿后代次递增为 2", st2.get("generation") == 2, str(st2.get("generation")))
        check("换稿后立即关闭下载", st2.get("download_open") is False)
        check("换稿后立即进入 verifying", st2.get("status") == "verifying")
        # 给核验一点在途窗口（VERIFY_DELAY_SECONDS 为 0 的本地环境也适用），
        # 在途期间旧下载必须保持关闭。
        deadline = time.monotonic() + 5.0
        saw_inflight = False
        while time.monotonic() < deadline:
            code, _raw = jget(f"{base}/releases/{rid}/download")
            if code == 409:
                saw_inflight = True
                break
            time.sleep(0.05)
        check("核验在途时下载被拒绝 409", saw_inflight, "未捕获到在途窗口")
        st = wait_status(base, rid, {"mismatch", "failed", "passed"})
        check("第二代结果为 mismatch", st.get("status") == "mismatch",
              json.dumps(st, ensure_ascii=False)[:300])
        check("latest_verification 属于第二代",
              (st.get("latest_verification") or {}).get("generation") == 2)

        print("== 6. 换稿交错：旧核验晚结束不得改写当前状态 ==")
        rid = "rel-race"
        heavy = Path(tempfile.gettempdir()) / "selftest_heavy.c"
        with heavy.open("w") as fh:
            fh.write("int sink;\n")
            for i in range(3000):
                fh.write(
                    f"void f{i}(void){{ volatile int x=0; "
                    f"for(int k=0;k<200;k++) x+=k*{i}; sink=x; }}\n"
                )
            fh.write("int main(void){ return 0; }\n")
        # 第一代：重型源码（两次编译约 20 秒以上）
        code, st1 = upload(base, rid, heavy)
        check("重型第一代已受理（gen1, verifying）",
              code == 201 and st1.get("generation") == 1 and st1.get("status") == "verifying",
              str(st1)[:200])
        # 等重型编译真正跑起来后再换稿
        time.sleep(2.0)
        # 第二代：轻量源码，快速通过
        code, st2 = upload(base, rid, SAMPLES / "hello_pass.c")
        check("换稿后为 gen2 且下载关闭",
              st2.get("generation") == 2 and st2.get("download_open") is False, str(st2)[:200])
        t0 = time.monotonic()
        st = wait_status(base, rid, {"passed", "failed", "mismatch"}, timeout=30)
        gen2_elapsed = time.monotonic() - t0
        check("第二代快速通过", st.get("status") == "passed" and st.get("generation") == 2,
              f"elapsed={gen2_elapsed:.1f}s " + json.dumps(st, ensure_ascii=False)[:200])
        check("第二代通过后下载开放", st.get("download_open") is True)
        rc, _raw, _cd = download(f"{base}/releases/{rid}/download")
        check("第二代产物可下载", rc == 200, str(rc))
        # 等待第一代重型核验晚结束
        print("    等待第一代重型核验结束（约 20 秒）……")
        time.sleep(26.0)
        _, st_raw = http("GET", f"{base}/releases/{rid}")
        st = json.loads(st_raw.decode())
        check("旧核验结束后当前代次仍是 2", st.get("generation") == 2, str(st.get("generation")))
        check("旧核验结束后状态仍是 passed", st.get("status") == "passed", str(st.get("status")))
        check("旧核验结束后下载仍开放", st.get("download_open") is True)
        lv = st.get("latest_verification") or {}
        check("latest_verification 仍属于第二代", lv.get("generation") == 2, str(lv.get("generation")))
        # 再次确认下载内容依旧是第二代
        rc, blob, _ = download(f"{base}/releases/{rid}/download")
        check("旧核验结束后下载仍 200 且为 ELF", rc == 200 and blob[:4] == b"\x7fELF", str(rc))

        print("== 7. 失败后重新上传可恢复 ==")
        rid = "rel-recover"
        upload(base, rid, SAMPLES / "compile_fail.c")
        wait_status(base, rid, {"failed"})
        upload(base, rid, SAMPLES / "hello_pass.c")
        st = wait_status(base, rid, {"passed", "failed", "mismatch"})
        check("重新上传后核验通过", st.get("status") == "passed" and st.get("generation") == 2)
        code, _raw, _cd = download(f"{base}/releases/{rid}/download")
        check("恢复后下载 200", code == 200, str(code))

        print("== 8. 输入校验 ==")
        code, _ = jget(f"{base}/releases/../etc")
        check("非法发布号被拒", code in (400, 404), str(code))
        code, raw = http("POST", f"{base}/releases/rel-empty/source",
                         data=b"", filename="empty.c")
        check("空源码被拒 400", code == 400, f"{code} {raw[:120]!r}")
        code, _ = jget(f"{base}/releases/no-such-id")
        check("未知发布号 404", code == 404, str(code))

    finally:
        if owns_server and proc is not None:
            proc.terminate()
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()
            if tmpdir:
                shutil.rmtree(tmpdir, ignore_errors=True)

    print(f"\n结果：{PASS} 项通过，{FAIL} 项失败")
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
