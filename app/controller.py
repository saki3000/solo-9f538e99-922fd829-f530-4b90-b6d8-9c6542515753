"""ConfigMap 发版演练控制器（FastAPI）。

本地模拟的 K8s 语义：
- 配置写在数据卷 DATA_DIR/configmap/ 下，每个键一个文件，发版 = 原子改写文件。
- 目录挂载组 dir-main   ：进程挂整个目录，发版后【原进程】直接读到新文件，不重建。
- subPath 组 sub-single ：挂 greeting.txt，1 台。文件正文变了才重建（换新进程）。
- subPath 组 sub-pair   ：挂 features.txt，2 台。同上。

调度约束（换版期间）：
- 每个组始终至少有 1 个就绪进程接单（未就绪的新进程不进路由）。
- 全场存活进程数（含等待就绪的候选）<= 总期望副本数 + 1，即最多额外开一个。
- 就绪数 >= 2 的组换版时先杀一个旧进程再开候选（不占用全场的额外名额）；
  单副本组只能用那个额外名额起候选，名额被占时排队等待。
- 候选启动失败：释放名额，旧进程继续服务，可自动/手动重试。
- 只有当组内所有副本的【实读值】都等于新版文本时才上报完成。
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import os
import random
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
CM_DIR = DATA_DIR / "configmap"          # “ConfigMap” 数据卷：每键一个文件
MOUNTS_DIR = DATA_DIR / "mounts"         # subPath 逐进程快照目录
LOGS_DIR = DATA_DIR / "logs"             # 样例进程 stdout/stderr
VERSION_FILE = DATA_DIR / "version.txt"
PIDS_FILE = DATA_DIR / "pids.json"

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

def read_key(key: str) -> str:
    return (CM_DIR / key).read_text()


def atomic_write_key(key: str, text: str) -> None:
    """模拟 ConfigMap 卷的原子更新：先写临时文件再 rename。"""
    tmp = CM_DIR / f".{key}.tmp-{os.getpid()}"
    tmp.write_text(text)
    os.replace(tmp, CM_DIR / key)


def load_version() -> int:
    try:
        return int(VERSION_FILE.read_text().strip())
    except Exception:
        return 1


def save_version(v: int) -> None:
    VERSION_FILE.write_text(str(v))


VERSION = load_version()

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
        "version": VERSION,
        "finished_at": now_iso(),
        "attempts": g.attempts + 1,
        "result": "complete（所有副本实读值均符合新版）",
    }
    g.target_fp = None
    g.target_text = None
    g.chaos = {"delay": 0.0, "fail": False}
    g.retry_at = None
    g.attempts = 0
    event(f"[{g.name}] 换版完成：{len(g.ready())} 个副本实读值均符合 v{VERSION}")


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
    CM_DIR.mkdir(parents=True, exist_ok=True)
    MOUNTS_DIR.mkdir(parents=True, exist_ok=True)
    LOGS_DIR.mkdir(parents=True, exist_ok=True)
    for key, text in SEED_KEYS.items():
        if not (CM_DIR / key).exists():
            atomic_write_key(key, text)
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
    group_options: dict[str, GroupOptions] = Field(default_factory=dict,
                                                   description="按组覆盖 delay/fail")


@app.get("/configmap")
def get_configmap():
    return {"version": VERSION, "data_dir": str(CM_DIR),
            "keys": {p.name: p.read_text() for p in sorted(CM_DIR.iterdir()) if p.is_file()}}


@app.post("/configmap/publish")
async def publish(req: PublishRequest):
    """发版：修改现有键的文本。目录挂载组不动；所挂键正文变了的 subPath 组开始换版。"""
    global VERSION
    async with STATE_LOCK:
        existing = {p.name for p in CM_DIR.iterdir() if p.is_file()}
        unknown = [k for k in req.changes if k not in existing or "/" in k or ".." in k]
        if unknown:
            raise HTTPException(400, f"只允许修改现有键，未知键: {unknown}")
        changed = {k: v for k, v in req.changes.items() if read_key(k) != v}
        if not changed:
            return {"version": VERSION, "changed": {}, "triggered": [],
                    "note": "文本没有实际变化，未触发任何重建"}
        for k, v in changed.items():
            atomic_write_key(k, v)
        VERSION += 1
        save_version(VERSION)
        triggered = []
        for g in GROUPS.values():
            if g.mode != "subpath" or g.key not in changed:
                continue
            opt = req.group_options.get(g.name, GroupOptions())
            g.target_text = changed[g.key]
            g.target_fp = fp_of(g.target_text)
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
async def call_group(name: str):
    """向组内随机一个【就绪】进程发请求，返回实际接单进程和它读到的配置。"""
    g = GROUPS.get(name)
    if not g:
        raise HTTPException(404, f"未知组 {name}（可选：{list(GROUPS)}）")
    ready = g.ready()
    if not ready:
        raise HTTPException(503, f"组 {name} 当前没有就绪进程")
    m = random.choice(ready)
    try:
        r = await HTTP.get(f"http://127.0.0.1:{m.port}/serve")
    except httpx.HTTPError as exc:
        raise HTTPException(502, f"接单进程不可达: {exc!r}")
    data = r.json()
    return {
        "group": name,
        "served_by": {"id": m.id, "pid": data["pid"], "port": m.port,
                      "fingerprint": (m.fingerprint or "")[:8] or None},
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


@app.get("/events")
def get_events():
    return {"events": list(EVENTS)[-80:]}
