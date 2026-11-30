"""真实 HTTP 样例进程：模拟挂了 ConfigMap 的业务容器。

两种挂载模式（环境变量 MODE）：
- dir     : 挂载整个配置目录。一次请求只解析一次当前版本目录，并用该目录的
            文件描述符读取所有键，因此同一次请求里的多个键一定属于同一版；
            发版通过原子切换目录软链接完成，新请求会看到完整的新版。
            对应 K8s 目录挂载：ConfigMap 发版后原进程就能读到新文件。
- subpath : 只挂一个文件（MOUNT_FILE），该文件是控制器在进程启动时
            生成的逐进程快照。对应 K8s subPath：绑定挂载不随 ConfigMap
            更新，进程不重建就一直读到旧内容。

就绪与故障演练（环境变量）：
- READY_DELAY : 进程启动后多少秒 healthz 才返回 200（暂缓候选就绪）。
- FAIL_START=1: 进程启动后不久直接退出（候选启动失败）。

`/serve?pause_after_first_key_seconds=N` 仅对 dir 模式生效：读完第一个键后
暂停 N 秒再读其余键，用于演练“请求执行期间发生发版”。暂停期间目录快照
已被该请求钉住，恢复后仍返回整份旧版。
"""
import asyncio
import os
import sys
import time
from pathlib import Path

from fastapi import FastAPI, Response
import uvicorn

MODE = os.environ.get("MODE", "dir")
GROUP = os.environ.get("GROUP", "unknown")
PROC_ID = os.environ.get("PROC_ID", "unknown")
PORT = int(os.environ.get("PORT", "9100"))
KEY = os.environ.get("KEY", "")
MOUNT_DIR = os.environ.get("MOUNT_DIR", "")
MOUNT_FILE = os.environ.get("MOUNT_FILE", "")
READY_DELAY = float(os.environ.get("READY_DELAY", "0"))
FAIL_START = os.environ.get("FAIL_START", "0") == "1"

STARTED = time.monotonic()

if FAIL_START:
    # 模拟候选进程启动失败：稍微存活片刻后非零退出。
    time.sleep(0.5)
    print(f"[{PROC_ID}] simulated start failure, exiting", flush=True)
    sys.exit(1)

app = FastAPI(title=f"sample-{PROC_ID}")


def read_file_at(dir_fd: int, name: str) -> str:
    """相对已打开的目录 fd 读文件：路径解析不看软链接当前指向，钉住目录 inode。"""
    fd = os.open(name, os.O_RDONLY, dir_fd=dir_fd)
    try:
        chunks = []
        while True:
            chunk = os.read(fd, 65536)
            if not chunk:
                break
            chunks.append(chunk)
        return b"".join(chunks).decode()
    finally:
        os.close(fd)


def read_version_file(dir_fd: int | None, base: Path | str | None = None) -> int | None:
    """读目录里的 .version；subPath 快照目录里也放了一份。"""
    try:
        raw = (read_file_at(dir_fd, ".version") if dir_fd is not None
               else (Path(base) / ".version").read_text())
        return int(raw.strip())
    except (FileNotFoundError, NotADirectoryError, ValueError):
        return None


@app.get("/healthz")
def healthz():
    # 就绪探针：READY_DELAY 秒之内不就绪（未就绪的新进程不接单）。
    if time.monotonic() - STARTED < READY_DELAY:
        return Response(content="not ready", status_code=503)
    return {"ok": True, "proc_id": PROC_ID}


@app.get("/serve")
async def serve(pause_after_first_key_seconds: float = 0):
    if MODE == "dir":
        # 暂停必须发生在读完第一个键之后、读其余键之前，且不能阻塞事件循环。
        dfd = os.open(MOUNT_DIR, os.O_RDONLY | os.O_DIRECTORY)
        try:
            version = read_version_file(dfd)
            names = sorted(n for n in os.listdir(dfd) if not n.startswith("."))
            values: dict[str, str] = {}
            for idx, name in enumerate(names):
                values[name] = read_file_at(dfd, name)
                if idx == 0 and pause_after_first_key_seconds > 0:
                    await asyncio.sleep(pause_after_first_key_seconds)
        finally:
            os.close(dfd)
        return {
            "proc_id": PROC_ID,
            "group": GROUP,
            "pid": os.getpid(),
            "mode": MODE,
            "source_version": version,
            "values": values,
        }

    values = {KEY: Path(MOUNT_FILE).read_text()}
    source_version = read_version_file(None, Path(MOUNT_FILE).parent)
    return {
        "proc_id": PROC_ID,
        "group": GROUP,
        "pid": os.getpid(),
        "mode": MODE,
        "source_version": source_version,
        "values": values,
    }


if __name__ == "__main__":
    uvicorn.run(app, host="127.0.0.1", port=PORT, log_level="warning")
