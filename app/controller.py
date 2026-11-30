"""ConfigMap 发版演练控制器（FastAPI）。

本地模拟的 K8s 语义：
- 配置写在数据卷 DATA_DIR/configmap/ 下：每键一个文件，整个目录通过软链接
  指向 configmap-versions/vN/。一次发版先把完整新版写进新版本目录，最后一步
  os.replace 原子切换软链接；失败则什么都不切，配置/版号保持上次成功发布。
- 目录挂载组 dir-main   ：进程挂 configmap 软链接，发版后【原进程】直接读到
  新版本目录；单次请求先 open 目录 fd 再读所有键，多键必然同版。
- subPath 组 sub-single ：挂 greeting.txt，1 台。文件正文变了才重建（换新进程）。
- subPath 组 sub-pair   ：挂 features.txt，2 台。同上。

调度约束（换版期间）：
- 每个组始终至少有 1 个就绪进程接单（未就绪的新进程不进路由）。
- 全场存活进程数（含等待就绪的候选）<= 总期望副本数 + 1，即最多额外开一个。
- 就绪数 >= 2 的组换版时先杀一个旧进程再开候选（不占用全场的额外名额）；
  单副本组只能用那个额外名额起候选，名额被占时排队等待。
- 候选启动失败：释放名额，旧进程继续服务，可自动/手动重试。
- 只有当组内所有副本的【实读值】都等于新版文本时才上报完成。
- 发版失败（含注入的写键失败）整批回滚：不换版、不动正在进行的换版目标。
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import os
import random
import shutil
import signal
import subprocess
import sys
import time
from collections import deque
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path

import httpx
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

# ---------------------------------------------------------------- 常量与路径

APP_DIR = Path(__file__).resolve().parent
SAMPLE_APP = APP_DIR / "sample_app.py"

DATA_DIR = Path(os.environ.get("DATA_DIR", str(APP_DIR.parent / "data"))).resolve()
CM_DIR = DATA_DIR / "configmap"          # “ConfigMap” 数据卷：每键一个文件（指向当前版的软链接）
CM_VERSIONS_DIR = DATA_DIR / "configmap-versions"  # 每次成功发版一个完整且不可变的目录
MOUNTS_DIR = DATA_DIR / "mounts"         # subPath 逐进程快照目录
LOGS_DIR = DATA_DIR / "logs"             # 样例进程 stdout/stderr
VERSION_FILE = DATA_DIR / "version.txt"
PIDS_FILE = DATA_DIR / "pids.json"
PUBLISH_TMP_DIR = DATA_DIR / ".publish"  # 发版暂存区（与 configmap 同盘，保证 rename 原子）

PORT_BASE = int(os.environ.get("PORT_BASE", "9100"))
PORT_SPAN = 200
MAX_EXTRA = 1                 # 全场最多额外开的进程数（等待就绪的也算）
RETRY_BACKOFF = 6.0           # 候选失败后自动重试的间隔（秒）
TICK = 0.4                    # 调度引擎节拍（秒）

SEED_KEYS = {
    "greeting.txt": "hello v1",
    "features.txt": "feature=off v1",
}

# 预置三个组：一个目录挂载组 + 两组 subPath（挂不同的键，一组一台、一组两台）
GROUP_DEFS = {
    "dir-main": {"mode": "dir", "key": None, "replicas": int(os.environ.get("DIR_REPLICAS", "1"))},
    "sub-single": {"mode": "subpath", "key": "greeting.txt", "replicas": 1},
    "sub-pair": {"mode": "subpath", "key": "features.txt", "replicas": 2},
}


def now_iso() -> str:
    return datetime.now(timezone.utc).astimezone().isoformat(timespec="milliseconds")


def fp_of(text: str) -> str:
    return hashlib.sha1(text.encode()).hexdigest()


# ---------------------------------------------------------------- 状态

EVENTS: deque[dict] = deque(maxlen=300)


def event(msg: str) -> None:
    EVENTS.append({"ts": now_iso(), "msg": msg})
    print(f"[event] {msg}", flush=True)


class Member:
    """一个真实样例进程。"""

    def __init__(self, mid: str, proc: subprocess.Popen, port: int, fingerprint: str | None):
        self.id = mid
        self.proc = proc
        self.port = port
        self.fingerprint = fingerprint      # subPath：启动时所挂键正文的哈希；dir：None
        self.state = "starting"             # starting | ready | terminating
        self.started_at = time.monotonic()
        self.terminating_since: float | None = None

    def alive(self) -> bool:
        """是否占用全场进程名额（等待就绪的也算）。"""
        return self.state in ("starting", "ready")

    def view(self) -> dict:
        return {
            "id": self.id,
            "pid": self.proc.pid,
            "port": self.port,
            "state": self.state,
            "fingerprint": (self.fingerprint or "")[:8] or None,
            "age_seconds": round(time.monotonic() - self.started_at, 1),
        }


class Group:
    def __init__(self, name: str, mode: str, key: str | None, replicas: int):
        self.name = name
        self.mode = mode                    # dir | subpath
        self.key = key                      # subpath 组所挂的键
        self.replicas = replicas
        self.members: list[Member] = []
        # 换版目标（subpath 组）；None 表示当前没有在进行换版
        self.target_fp: str | None = None
        self.target_text: str | None = None
        self.target_version: int | None = None
        self.chaos = {"delay": 0.0, "fail": False}   # 本次发版注入的演练参数
        self.retry_at: float | None = None
        self.attempts = 0
        self.status = "current"             # current|rolling|waiting_ready|waiting_slot|retry_pending
        self.last_rollout: dict | None = None

    def ready(self) -> list[Member]:
        return [m for m in self.members if m.state == "ready"]

    def starting(self) -> list[Member]:
        return [m for m in self.members if m.state == "starting"]

    def alive_count(self) -> int:
        return sum(1 for m in self.members if m.alive())

    def view(self) -> dict:
        return {
            "name": self.name,
            "mode": self.mode,
            "mount_key": self.key,
            "desired": self.replicas,
            "running": self.alive_count(),
            "ready": len(self.ready()),
            "status": self.status,
            "attempts": self.attempts,
            "target_version": self.target_version,
            "members": [m.view() for m in self.members],
            "last_rollout": self.last_rollout,
        }


GROUPS: dict[str, Group] = {
    name: Group(name, d["mode"], d["key"], d["replicas"]) for name, d in GROUP_DEFS.items()
}
USED_PORTS: set[int] = set()
STATE_LOCK = asyncio.Lock()
HTTP = httpx.AsyncClient(timeout=1.5)
_counter = 0


def total_desired() -> int:
    return sum(g.replicas for g in GROUPS.values())


def total_alive() -> int:
    return sum(g.alive_count() for g in GROUPS.values())


# ---------------------------------------------------------------- 配置卷

FAILED_PUBLISHES: deque[dict] = deque(maxlen=50)


def cm_path(key: str) -> Path:
    return CM_DIR / key


def read_key(key: str) -> str:
    return cm_path(key).read_text()


def version_dir(v: int) -> Path:
    return CM_VERSIONS_DIR / f"v{v}"


def load_version() -> int:
    try:
        return int(VERSION_FILE.read_text().strip())
    except Exception:
        return 1


def save_version(v: int) -> None:
    VERSION_FILE.write_text(str(v))


def _write_version_dir(dest: Path, v: int, data: dict[str, str]) -> None:
    dest.mkdir(parents=True)
    (dest / ".version").write_text(str(v))
    for key, text in data.items():
        (dest / key).write_text(text)


def link_target(final: Path) -> str:
    """软链接放在 DATA_DIR 下，目标用相对 DATA_DIR 的路径，卷整体可迁移。"""
    return os.path.relpath(final, CM_DIR.parent)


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


def read_snapshot(path: Path) -> dict[str, str]:
    """从同一个目录 inode 读全部键（含 `.version`）。

    先 open 目录拿到 fd，再相对 fd 读文件；即使期间 `configmap` 软链接被
    原子切到新版本，本快照也只会落在旧目录 inode 上，键与版号必然同版。
    """
    dfd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        names = sorted(n for n in os.listdir(dfd) if not n.startswith("."))
        data = {name: read_file_at(dfd, name) for name in names}
        try:
            data["__version__"] = read_file_at(dfd, ".version")
        except FileNotFoundError:
            pass
        return data
    finally:
        os.close(dfd)


def current_config() -> dict[str, str]:
    return {k: v for k, v in read_snapshot(CM_DIR).items() if k != "__version__"}


def volume_version() -> int:
    """当前软链接指向的版本；与正文同源，不依赖 version.txt。"""
    raw = read_snapshot(CM_DIR).get("__version__")
    try:
        return int(raw) if raw is not None else VERSION
    except ValueError:
        return VERSION


def recover_config_volume() -> None:
    """启动时整理数据卷：保证 CM_DIR 是指向某个完整版本目录的软链接。

    老格式（CM_DIR 是实体目录，每键一个文件）会被迁移成一个版本目录；
    上次发版中途崩溃留下的软链接/暂存目录只可能指向完整版本，
    因为软链接切换是最后一步且为原子 rename。
    """
    CM_VERSIONS_DIR.mkdir(parents=True, exist_ok=True)
    PUBLISH_TMP_DIR.mkdir(parents=True, exist_ok=True)
    for stale in PUBLISH_TMP_DIR.iterdir():
        if stale.is_dir():
            shutil.rmtree(stale, ignore_errors=True)
        else:
            stale.unlink(missing_ok=True)

    if CM_DIR.is_symlink():
        target = CM_DIR.resolve()
        if not target.is_dir():
            raise RuntimeError(f"configmap 软链接指向不存在的版本目录: {target}")
        # 只保留当前版，清理上次失败/崩溃留下的孤儿目录，不碰当前版。
        for entry in CM_VERSIONS_DIR.iterdir():
            if entry.is_dir() and not entry.name.startswith(".") and entry.resolve() != target:
                shutil.rmtree(entry, ignore_errors=True)
        return

    # 老格式 / 首次启动：把实体目录内容固化成版本目录。
    v = load_version()
    if CM_DIR.is_dir():
        data = current_config()
        for key, text in SEED_KEYS.items():
            data.setdefault(key, text)
        tmp = CM_VERSIONS_DIR / f".init-{os.getpid()}"
        shutil.rmtree(tmp, ignore_errors=True)
        _write_version_dir(tmp, v, data)
        final = version_dir(v)
        if final.exists():
            shutil.rmtree(tmp)
        else:
            os.replace(tmp, final)
        # 把实体目录移走，换成软链接。两步之间若崩溃，下次启动按软链接缺失的
        # legacy 目录继续收尾（内容仍完整留在该目录里）。
        old = DATA_DIR / f".configmap-legacy"
        shutil.rmtree(old, ignore_errors=True)
        os.replace(CM_DIR, old)
        os.symlink(link_target(final), CM_DIR)
        shutil.rmtree(old, ignore_errors=True)
    else:
        legacy = DATA_DIR / ".configmap-legacy"
        if legacy.is_dir():
            # 上次迁移在“移走实体目录”后崩溃：内容已经是完整版本，补上软链接。
            os.symlink(link_target(version_dir(v)), CM_DIR)
            shutil.rmtree(legacy, ignore_errors=True)
            return
        tmp = CM_VERSIONS_DIR / f".init-{os.getpid()}"
        shutil.rmtree(tmp, ignore_errors=True)
        _write_version_dir(tmp, v, dict(SEED_KEYS))
        final = version_dir(v)
        if not final.exists():
            os.replace(tmp, final)
        else:
            shutil.rmtree(tmp, ignore_errors=True)
        os.symlink(link_target(final), CM_DIR)


VERSION = load_version()


def commit_version(new_version: int, data: dict[str, str], fail_on_second_key: bool) -> Path:
    """把整份配置写入新版本目录，最后原子切换软链接。

    任一步失败都抛异常；此时 `configmap` 软链接、`version.txt` 均未被改动，
    读者看到的仍是最近一次成功发布的整份配置。失败暂存目录会被清理。
    `fail_on_second_key` 用于演练“写第二个键失败”：第二个键不落盘，整批作废。
    """
    tmp = PUBLISH_TMP_DIR / f"v{new_version}-{os.getpid()}"
    shutil.rmtree(tmp, ignore_errors=True)
    try:
        tmp.mkdir(parents=True)
        (tmp / ".version").write_text(str(new_version))
        keys = sorted(data)
        for idx, key in enumerate(keys):
            if fail_on_second_key and idx == 1:
                raise OSError(
                    f"注入写键失败（第 {idx + 1} 个键 {key} 写入失败，"
                    f"前 {idx} 个键也整批作废）")
            (tmp / key).write_text(data[key])
        final = version_dir(new_version)
        # 版本目录不可变；同名目录只可能是上次失败留下的孤儿，且当前未挂载。
        if final.exists() and final.resolve() != CM_DIR.resolve():
            shutil.rmtree(final, ignore_errors=True)
        if not final.exists():
            os.replace(tmp, final)
        # 原子切换：读者要么看到完整旧版，要么看到完整新版。
        new_link = DATA_DIR / f".configmap-link-{os.getpid()}"
        new_link.unlink(missing_ok=True)
        os.symlink(link_target(final), new_link)
        os.replace(new_link, CM_DIR)
        return final
    except BaseException:
        shutil.rmtree(tmp, ignore_errors=True)
        raise


def record_publish_failure(exc: BaseException, changes: dict[str, str],
                           fail_on_second_key: bool) -> dict:
    info = {
        "ts": now_iso(),
        "version_still": VERSION,
        "changes": sorted(changes),
        "injected_failure": fail_on_second_key,
        "error": repr(exc),
    }
    FAILED_PUBLISHES.append(info)
    event(f"发版失败（回滚保持 v{VERSION}）：{exc!r}")
    return info

# ---------------------------------------------------------------- 进程管理


def alloc_port() -> int:
    for p in range(PORT_BASE, PORT_BASE + PORT_SPAN):
        if p not in USED_PORTS:
            USED_PORTS.add(p)
            return p
    raise RuntimeError("no free port")


def release_port(port: int) -> None:
    USED_PORTS.discard(port)


def spawn_member(g: Group) -> Member:
    """起一个真实样例进程。subpath 组在此刻生成键正文快照（绑定挂载语义）。"""
    global _counter
    _counter += 1
    mid = f"{g.name}-{_counter}"
    port = alloc_port()
    env = dict(os.environ)
    env.update({
        "MODE": g.mode,
        "GROUP": g.name,
        "PROC_ID": mid,
        "PORT": str(port),
        "READY_DELAY": str(g.chaos["delay"]),
        "FAIL_START": "1" if g.chaos["fail"] else "0",
    })
    fingerprint = None
    if g.mode == "dir":
        env["MOUNT_DIR"] = str(CM_DIR)
    else:
        # subPath：把发版时的键正文复制成该进程私有的挂载文件，
        # 之后 ConfigMap 再变，本进程读到的仍是这份快照。
        text = g.target_text if g.target_text is not None else read_key(g.key)
        g.target_text = text
        g.target_fp = fp_of(text)
        snap = MOUNTS_DIR / mid
        snap.mkdir(parents=True, exist_ok=True)
        (snap / g.key).write_text(text)
        try:
            (snap / ".version").write_text(str(VERSION))
        except OSError:
            pass
        env["KEY"] = g.key
        env["MOUNT_FILE"] = str(snap / g.key)
        fingerprint = fp_of(text)
    if g.chaos["fail"]:
        # fail 只注入一次：本次候选失败后，重试的候选正常启动。
        g.chaos["fail"] = False
        event(f"[{g.name}] candidate {mid} 注入启动失败（一次性）")
    log = open(LOGS_DIR / f"{mid}.log", "ab")
    proc = subprocess.Popen(
        [sys.executable, str(SAMPLE_APP)],
        env=env, cwd=str(APP_DIR), stdout=log, stderr=log,
    )
    m = Member(mid, proc, port, fingerprint)
    g.members.append(m)
    pids = read_pids()
    pids[mid] = proc.pid
    PIDS_FILE.write_text(json.dumps(pids))
    event(f"[{g.name}] 启动进程 {mid} pid={proc.pid} port={port} "
          f"fp={(fingerprint or '')[:8] or '-'} delay={env['READY_DELAY']}s")
    return m


def terminate_member(g: Group, m: Member, reason: str) -> None:
    m.state = "terminating"
    m.terminating_since = time.monotonic()
    try:
        m.proc.terminate()
    except ProcessLookupError:
        pass
    event(f"[{g.name}] 终止进程 {m.id} pid={m.proc.pid}（{reason}）")


def read_pids() -> dict:
    try:
        return json.loads(PIDS_FILE.read_text())
    except Exception:
        return {}


# ---------------------------------------------------------------- 调度引擎

async def poll_health(m: Member) -> bool:
    try:
        r = await HTTP.get(f"http://127.0.0.1:{m.port}/healthz")
        return r.status_code == 200
    except httpx.HTTPError:
        return False


async def verify_group(g: Group) -> bool:
    """完成判定：组内每个副本的实读值都必须等于新版正文。"""
    if g.mode != "subpath" or g.target_text is None:
        return True
    for m in g.ready():
        try:
            r = await HTTP.get(f"http://127.0.0.1:{m.port}/serve")
            if r.json()["values"].get(g.key) != g.target_text:
                return False
        except httpx.HTTPError:
            return False
    return True


def complete_rollout(g: Group) -> None:
    g.status = "current"
    g.last_rollout = {
        "version": g.target_version if g.target_version is not None else VERSION,
        "finished_at": now_iso(),
        "attempts": g.attempts + 1,
        "result": "complete（所有副本实读值均符合新版）",
    }
    g.target_fp = None
    g.target_text = None
    g.target_version = None
    g.chaos = {"delay": 0.0, "fail": False}
    g.retry_at = None
    g.attempts = 0
    event(f"[{g.name}] 换版完成：{len(g.ready())} 个副本实读值均符合 "
          f"v{g.last_rollout['version']}")


async def engine_step() -> None:
    now = time.monotonic()

    # 1) 收割已退出的进程
    for g in GROUPS.values():
        for m in list(g.members):
            rc = m.proc.poll()
            if m.state == "terminating":
                if rc is not None:
                    g.members.remove(m)
                    release_port(m.port)
                elif now - (m.terminating_since or now) > 5:
                    m.proc.kill()
                continue
            if rc is None:
                continue
            g.members.remove(m)
            release_port(m.port)
            pids = read_pids()
            pids.pop(m.id, None)
            PIDS_FILE.write_text(json.dumps(pids))
            if m.state == "starting":
                # 候选启动失败：释放名额，旧进程仍在服务，稍后重试。
                g.attempts += 1
                g.retry_at = now + RETRY_BACKOFF
                g.status = "retry_pending"
                event(f"[{g.name}] 候选 {m.id} 启动失败(rc={rc})，名额已释放，"
                      f"{RETRY_BACKOFF:.0f}s 后自动重试（或手动 POST /groups/{g.name}/retry）")
            else:
                event(f"[{g.name}] 就绪进程 {m.id} 意外退出(rc={rc})，将补位")
                if g.mode == "subpath" and g.target_fp is None:
                    g.target_text = read_key(g.key)
                    g.target_fp = fp_of(g.target_text)
                    g.status = "rolling"

    # 2) 轮询候选的就绪探针
    for g in GROUPS.values():
        for m in list(g.members):
            if m.state != "starting":
                continue
            if await poll_health(m):
                m.state = "ready"
                event(f"[{g.name}] 候选 {m.id} 就绪")
                ready = g.ready()
                if len(ready) > g.replicas:
                    # surge 换版（单副本组）：候选就绪后退役旧进程，就绪数不掉。
                    stale = [x for x in ready if x.fingerprint != g.target_fp]
                    if stale:
                        terminate_member(g, stale[0], "候选已就绪，退役旧进程")

    # 3) 推进各组换版
    alive = total_alive()
    budget = total_desired() + MAX_EXTRA
    for g in GROUPS.values():
        if g.retry_at is not None:
            if now < g.retry_at:
                g.status = "retry_pending"
                continue
            g.retry_at = None
            event(f"[{g.name}] 重试换版")

        if g.mode == "dir":
            # 目录挂载组从不因发版重建，只在进程缺失时补位。
            if g.alive_count() < g.replicas and not g.starting():
                if alive < budget:
                    spawn_member(g)
                    alive += 1
            continue

        if g.target_fp is None:
            continue  # 所挂键正文没变，无需重建

        if g.starting():
            g.status = "waiting_ready"
            continue

        ready = g.ready()
        stale = [m for m in ready if m.fingerprint != g.target_fp]
        deficit = g.replicas - len(ready)
        if not stale and deficit <= 0:
            if await verify_group(g):
                complete_rollout(g)
            continue

        # 需要开候选。就绪数 >= 2 的组先杀一个旧的再开（不占用全场额外名额）；
        # 否则（单副本组）必须占用全场唯一的名额，被占时只能等。
        if stale and len(ready) >= 2:
            terminate_member(g, stale[0], "先杀旧进程腾位（组内仍留有就绪进程）")
            spawn_member(g)  # alive 不变
            g.status = "rolling"
        elif alive < budget:
            spawn_member(g)
            alive += 1
            g.status = "rolling"
        else:
            g.status = "waiting_slot"


async def engine_loop() -> None:
    while True:
        try:
            async with STATE_LOCK:
                await engine_step()
        except Exception as exc:  # 引擎不能停
            event(f"engine error: {exc!r}")
        await asyncio.sleep(TICK)


# ---------------------------------------------------------------- 启动 / 关停

def seed_and_cleanup() -> None:
    global VERSION
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    MOUNTS_DIR.mkdir(parents=True, exist_ok=True)
    LOGS_DIR.mkdir(parents=True, exist_ok=True)
    # 整理/迁移配置卷：确保 configmap 是完整版本目录的软链接
    recover_config_volume()
    # 卷内版本号是权威值（软链接切换成功即代表该版已提交）；若上次在
    # “切换软链接”与“写 version.txt”之间崩溃，以卷为准回填。
    volume_v = volume_version()
    if volume_v != VERSION:
        VERSION = volume_v
        save_version(VERSION)
    # 清理上次运行残留的样例进程与快照
    for mid, pid in read_pids().items():
        try:
            os.kill(pid, signal.SIGTERM)
        except OSError:
            pass
    PIDS_FILE.write_text("{}")
    for child in MOUNTS_DIR.iterdir():
        if child.is_dir():
            for f in child.iterdir():
                if f.is_dir():
                    shutil.rmtree(f, ignore_errors=True)
                else:
                    f.unlink()
            child.rmdir()


@asynccontextmanager
async def lifespan(app: FastAPI):
    seed_and_cleanup()
    event(f"数据卷={DATA_DIR} 版本=v{VERSION} 总副本={total_desired()} 额外名额上限=+{MAX_EXTRA}")
    async with STATE_LOCK:
        alive = 0
        for g in GROUPS.values():
            for _ in range(g.replicas):
                if g.mode == "subpath":
                    g.target_text = read_key(g.key)
                    g.target_fp = fp_of(g.target_text)
                spawn_member(g)
                alive += 1
                if g.mode == "subpath":
                    g.target_fp = None
                    g.target_text = None
        for g in GROUPS.values():
            g.status = "current"
    engine = asyncio.create_task(engine_loop())
    yield
    engine.cancel()
    for g in GROUPS.values():
        for m in g.members:
            try:
                m.proc.terminate()
            except ProcessLookupError:
                pass
    await HTTP.aclose()


app = FastAPI(
    title="ConfigMap 发版演练",
    version=str(VERSION),
    description="目录挂载沿用原进程读新文件；subPath 仅在所挂键正文变更时重建。"
                "全场换版最多额外开一个进程，各组始终有就绪进程接单。",
    lifespan=lifespan,
)

# ---------------------------------------------------------------- API


class GroupOptions(BaseModel):
    delay_ready_seconds: float | None = Field(None, description="覆盖该组候选的暂缓就绪秒数")
    fail_start: bool | None = Field(None, description="覆盖该组首个候选是否启动失败（一次性）")


class PublishRequest(BaseModel):
    changes: dict[str, str] = Field(..., description="要修改的现有键 -> 新文本（只允许改现有键）")
    delay_ready_seconds: float = Field(0, description="本次发版所有候选统一暂缓就绪的秒数")
    fail_start: bool = Field(False, description="让每个受影响组的首个候选启动失败（一次性）")
    fail_on_second_key: bool = Field(
        False,
        description="演练注入：写到排序后第 2 个键时失败（整批不生效，不发版不换版）")
    group_options: dict[str, GroupOptions] = Field(default_factory=dict,
                                                   description="按组覆盖 delay/fail")


class CallRequest(BaseModel):
    pause_after_first_key_seconds: float = Field(
        0, description="dir 组请求读完第一个键后暂停的秒数（演练交错读取）")


@app.get("/configmap")
def get_configmap():
    snap = read_snapshot(CM_DIR)
    version = snap.pop("__version__", None)
    return {
        "version": int(version) if version is not None else volume_version(),
        "data_dir": str(CM_DIR),
        "volume_target": str(CM_DIR.resolve()),
        "keys": snap,
    }


@app.post("/configmap/publish")
async def publish(req: PublishRequest):
    """发版：整份配置写入新版本目录后原子切换，失败则完全回滚。

    目录挂载组不动；所挂键正文变了的 subPath 组开始换版。
    """
    global VERSION
    async with STATE_LOCK:
        existing = set(current_config())
        unknown = [k for k in req.changes if k not in existing or "/" in k or ".." in k]
        if unknown:
            raise HTTPException(400, f"只允许修改现有键，未知键: {unknown}")
        current = current_config()
        changed = {k: v for k, v in req.changes.items() if current.get(k) != v}
        if not changed:
            return {"version": VERSION, "changed": {}, "triggered": [],
                    "note": "文本没有实际变化，未触发任何重建"}

        new_version = VERSION + 1
        new_data = dict(current)
        new_data.update(changed)
        try:
            commit_version(new_version, new_data, req.fail_on_second_key)
        except Exception as exc:
            info = record_publish_failure(exc, changed, req.fail_on_second_key)
            raise HTTPException(500, {
                "error": "发版失败，配置与版号保持上次成功发布的值",
                "version": VERSION,
                "changes_rejected": sorted(changed),
                **info,
            })
        VERSION = new_version
        save_version(VERSION)

        triggered = []
        for g in GROUPS.values():
            if g.mode != "subpath" or g.key not in changed:
                continue
            opt = req.group_options.get(g.name, GroupOptions())
            g.target_text = changed[g.key]
            g.target_fp = fp_of(g.target_text)
            g.target_version = VERSION
            g.chaos = {
                "delay": opt.delay_ready_seconds
                         if opt.delay_ready_seconds is not None else req.delay_ready_seconds,
                "fail": opt.fail_start if opt.fail_start is not None else req.fail_start,
            }
            g.retry_at = None
            g.attempts = 0
            g.status = "rolling"
            triggered.append(g.name)
            event(f"[{g.name}] 键 {g.key} 正文变更 -> 开始换版到 v{VERSION} "
                  f"(delay={g.chaos['delay']}s fail_once={g.chaos['fail']})")
        event(f"发版 v{VERSION}：变更键={sorted(changed)} 触发组={triggered}；"
              f"目录挂载组 dir-main 原进程直接读新文件")
        return {"version": VERSION, "changed": changed, "triggered": triggered,
                "note": "dir-main 不重建；触发的 subPath 组开始滚动换版"}


@app.get("/groups")
async def get_groups():
    """各组运行/就绪进程数，以及全场名额占用。"""
    async with STATE_LOCK:
        alive = total_alive()
        return {
            "total_desired": total_desired(),
            "alive_including_starting": alive,
            "extra": alive - total_desired(),
            "max_extra_allowed": MAX_EXTRA,
            "groups": {name: g.view() for name, g in GROUPS.items()},
        }


@app.post("/groups/{name}/call")
async def call_group(name: str, req: CallRequest | None = None):
    """向组内随机一个【就绪】进程发请求，返回实际接单进程和它读到的配置。

    `pause_after_first_key_seconds` > 0 时，dir 组的目标进程会在读完第一个键后
    暂停，便于演练“请求执行中发版”：暂停期间同一目录进程的新请求读到完整新版，
    暂停的请求恢复后仍返回整份旧版。
    """
    g = GROUPS.get(name)
    if not g:
        raise HTTPException(404, f"未知组 {name}（可选：{list(GROUPS)}）")
    ready = g.ready()
    if not ready:
        raise HTTPException(503, f"组 {name} 当前没有就绪进程")
    m = random.choice(ready)
    pause = (req.pause_after_first_key_seconds if req else 0) if g.mode == "dir" else 0
    try:
        r = await HTTP.get(
            f"http://127.0.0.1:{m.port}/serve",
            params={"pause_after_first_key_seconds": pause},
            timeout=max(1.5, pause + 5),
        )
    except httpx.HTTPError as exc:
        raise HTTPException(502, f"接单进程不可达: {exc!r}")
    data = r.json()
    return {
        "group": name,
        "served_by": {"id": m.id, "pid": data["pid"], "port": m.port,
                      "fingerprint": (m.fingerprint or "")[:8] or None},
        "source_version": data.get("source_version"),
        "paused_after_first_key_seconds": pause,
        "values_read_by_process": data["values"],
        "matches_target": (g.target_text is None
                           or data["values"].get(g.key or "", None) == g.target_text
                           or g.mode == "dir"),
    }


@app.post("/groups/{name}/retry")
async def retry_group(name: str):
    """候选失败释放名额后，立即重试换版（不等自动退避）。"""
    g = GROUPS.get(name)
    if not g:
        raise HTTPException(404, f"未知组 {name}")
    async with STATE_LOCK:
        if g.target_fp is None:
            raise HTTPException(409, f"组 {name} 没有待重试的换版")
        g.retry_at = None
        event(f"[{g.name}] 手动触发重试")
        return {"ok": True, "group": name, "status": g.status}


@app.get("/rollouts")
async def get_rollouts():
    """各组换版状态。只有所有副本实读值符合新版，状态才会回到 current 并记录完成。"""
    async with STATE_LOCK:
        return {name: {"status": g.status, "attempts": g.attempts,
                       "last_rollout": g.last_rollout} for name, g in GROUPS.items()}


@app.get("/configmap/failures")
def get_publish_failures():
    """最近失败的发版批次（失败即整批回滚，不触发换版）。"""
    return {"version_now": VERSION, "failures": list(FAILED_PUBLISHES)}


@app.get("/events")
def get_events():
    return {"events": list(EVENTS)[-80:]}
