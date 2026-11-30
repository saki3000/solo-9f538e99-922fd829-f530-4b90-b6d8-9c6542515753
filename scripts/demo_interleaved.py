"""交错换版演练脚本：对运行中的控制器执行三组场景并断言。

用法: python scripts/demo_interleaved.py [--base http://127.0.0.1:8000]

场景A 交错换版：两个键同时改，sub-single 候选暂缓就绪 25s（占住全场唯一
       额外名额），断言 sub-pair 不等名额、先杀旧再开新，换完两台；
       全程每组都有就绪进程接单，全场额外进程 <= 1。
场景B 失败重试：sub-single 首个候选启动失败 -> 旧进程继续服务、名额释放，
       手动重试后换版成功。
场景C 正文没变不重建：只改 features.txt 时 sub-single 进程不动；
       用相同文本再发版 -> 任何组都不重建。目录挂载组全程 pid 不变读新值。
场景D 交错读取：dir 组请求读完第一个键后暂停，期间发版成功、新请求读到整份
       新版；暂停请求恢复后仍返回整份旧版（版号与正文同版）。
场景E 发版写入失败：改两个键、第二个键注入失败 -> 500，配置与版号保持上次
       成功发布的值，不触发 subPath 换版、不改动进行中的换版目标。
"""
import argparse
import asyncio
import json
import sys
import threading

import httpx

FAILURES = []


def check(cond: bool, label: str) -> None:
    print(("  PASS " if cond else "  FAIL ") + label)
    if not cond:
        FAILURES.append(label)


def live_members(group_view: dict) -> list[dict]:
    """存活成员（terminating 是已杀待收割的，不算）。"""
    return [m for m in group_view["members"] if m["state"] != "terminating"]


async def groups(c: httpx.AsyncClient, base: str) -> dict:
    return (await c.get(f"{base}/groups")).json()


async def call(c: httpx.AsyncClient, base: str, name: str) -> dict:
    r = await c.post(f"{base}/groups/{name}/call")
    r.raise_for_status()
    return r.json()


async def cm(c: httpx.AsyncClient, base: str) -> dict:
    return (await c.get(f"{base}/configmap")).json()


async def wait_ready(c: httpx.AsyncClient, base: str, timeout: float = 30) -> dict:
    for _ in range(int(timeout * 2)):
        g = await groups(c, base)
        if all(v["ready"] == v["desired"] and v["status"] == "current"
               for v in g["groups"].values()):
            return g
        await asyncio.sleep(0.5)
    raise TimeoutError("groups not ready/current in time")


async def scenario_a(c: httpx.AsyncClient, base: str) -> None:
    print("\n=== 场景A：两组交错换版（单副本候选占名额等待，双副本组照常换完两台）===")
    before = await groups(c, base)
    dir_pids_before = {m["pid"] for m in live_members(before["groups"]["dir-main"])}
    single_id_before = live_members(before["groups"]["sub-single"])[0]["id"]
    ver = (await cm(c, base))["version"]
    old_greeting = (await call(c, base, "sub-single"))["values_read_by_process"]["greeting.txt"]
    new_greeting, new_features = f"hello v{ver + 1}", f"feature=on v{ver + 1}"

    pub = (await c.post(f"{base}/configmap/publish", json={
        "changes": {"greeting.txt": new_greeting, "features.txt": new_features},
        "group_options": {
            "sub-single": {"delay_ready_seconds": 25},   # 候选占着名额慢慢就绪
            "sub-pair": {"delay_ready_seconds": 1},
        },
    })).json()
    print(f"  发版结果: v{pub['version']} triggered={pub['triggered']}")
    check(set(pub["triggered"]) == {"sub-single", "sub-pair"}, "两个 subPath 组都被触发")

    t0 = asyncio.get_event_loop().time()
    pair_done_at = None
    saw_waiting_ready = False
    max_extra = 0
    while asyncio.get_event_loop().time() - t0 < 22:
        g = await groups(c, base)
        extra = g["extra"]
        max_extra = max(max_extra, extra)
        check(extra <= 1, f"全场额外进程 <= 1（当前 extra={extra}）")
        for name, gv in g["groups"].items():
            check(gv["ready"] >= 1, f"{name} 始终有就绪进程（ready={gv['ready']}）")
        st = g["groups"]["sub-single"]["status"]
        saw_waiting_ready = saw_waiting_ready or st == "waiting_ready"
        # 单副本组在等候选就绪时，接单的一定是旧进程、读到旧值
        r = await call(c, base, "sub-single")
        if st != "current":
            check(r["served_by"]["id"] == single_id_before
                  and r["values_read_by_process"]["greeting.txt"] == old_greeting,
                  f"sub-single 换版期间由旧进程 {r['served_by']['id']} 接单且读旧值")
        pair = g["groups"]["sub-pair"]
        if pair["status"] == "current" and pair_done_at is None:
            pair_done_at = asyncio.get_event_loop().time() - t0
            fps = {m["fingerprint"] for m in live_members(pair)}
            check(len(fps) == 1 and pair["ready"] == 2, "sub-pair 两台都换成新版本")
        if pair_done_at is not None and asyncio.get_event_loop().time() - t0 > pair_done_at + 3:
            break
        await asyncio.sleep(1.5)

    check(saw_waiting_ready, "观察到 sub-single 候选占名额等待就绪（waiting_ready）")
    check(pair_done_at is not None and pair_done_at < 20,
          f"sub-pair 在 sub-single 等待期间换完两台（耗时 {pair_done_at and round(pair_done_at, 1)}s）")
    check(max_extra <= 1, f"全程最大额外进程数 = {max_extra}（<=1）")

    print("  等待 sub-single 候选就绪（25s 暂缓）...")
    g = await wait_ready(c, base, timeout=45)
    r = await call(c, base, "sub-single")
    check(r["values_read_by_process"]["greeting.txt"] == new_greeting,
          f"sub-single 换版完成后新进程读到新值 {new_greeting}")
    dir_pids_after = {m["pid"] for m in live_members(g["groups"]["dir-main"])}
    check(dir_pids_before == dir_pids_after, "dir-main 全程未重建（pid 不变）")
    rd = await call(c, base, "dir-main")
    check(rd["values_read_by_process"]["greeting.txt"] == new_greeting
          and rd["values_read_by_process"]["features.txt"] == new_features,
          "dir-main 原进程直接读到两个新文件")
    ro = (await c.get(f"{base}/rollouts")).json()
    check(all(v["status"] == "current" and v["last_rollout"] for k, v in ro.items()
              if k.startswith("sub-")), "所有副本实读值符合新版后才报完成（rollouts=current）")


async def scenario_b(c: httpx.AsyncClient, base: str) -> None:
    print("\n=== 场景B：单副本候选启动失败 -> 旧进程继续服务，释放名额后重试 ===")
    ver = (await cm(c, base))["version"]
    old_greeting = (await call(c, base, "sub-single"))["values_read_by_process"]["greeting.txt"]
    new_greeting = f"hello v{ver + 1}"
    pub = (await c.post(f"{base}/configmap/publish", json={
        "changes": {"greeting.txt": new_greeting},
        "group_options": {"sub-single": {"fail_start": True}},
    })).json()
    check(pub["triggered"] == ["sub-single"], "只触发 sub-single（只改了它挂的键）")

    saw_retry_pending = False
    old_serving = False
    t0 = asyncio.get_event_loop().time()
    while asyncio.get_event_loop().time() - t0 < 15:
        g = await groups(c, base)
        s = g["groups"]["sub-single"]
        if s["status"] == "retry_pending":
            saw_retry_pending = True
            r = await call(c, base, "sub-single")
            old_serving = r["values_read_by_process"]["greeting.txt"] == old_greeting
            break
        await asyncio.sleep(0.5)
    check(saw_retry_pending, "候选失败后进入 retry_pending（名额已释放）")
    check(old_serving, f"候选失败期间旧进程继续服务（仍读 {old_greeting}）")

    await c.post(f"{base}/groups/sub-single/retry")
    await wait_ready(c, base, timeout=30)
    r = await call(c, base, "sub-single")
    check(r["values_read_by_process"]["greeting.txt"] == new_greeting,
          f"手动重试后换版成功（新进程读 {new_greeting}）")
    ro = (await c.get(f"{base}/rollouts")).json()
    check(ro["sub-single"]["last_rollout"]["attempts"] >= 2,
          f"完成记录含失败尝试次数 attempts={ro['sub-single']['last_rollout']['attempts']}")


async def scenario_c(c: httpx.AsyncClient, base: str) -> None:
    print("\n=== 场景C：subPath 只在所挂键正文变更时重建 ===")
    before = await groups(c, base)
    single_ids = {m["id"] for m in live_members(before["groups"]["sub-single"])}
    ver = (await cm(c, base))["version"]
    pub = (await c.post(f"{base}/configmap/publish", json={
        "changes": {"features.txt": f"feature=on v{ver + 1}"},
    })).json()
    check(pub["triggered"] == ["sub-pair"], "只改 features.txt -> 只有 sub-pair 重建")
    await wait_ready(c, base, timeout=30)
    after = await groups(c, base)
    check({m["id"] for m in live_members(after["groups"]["sub-single"])} == single_ids,
          "sub-single 所挂键没变 -> 进程不重建")
    cur_greeting = (await cm(c, base))["keys"]["greeting.txt"]
    pub2 = (await c.post(f"{base}/configmap/publish", json={
        "changes": {"greeting.txt": cur_greeting},   # 与当前文本相同
    })).json()
    check(pub2["triggered"] == [] and "note" in pub2, "文本相同再发版 -> 无重建（no-op）")
    bad = await c.post(f"{base}/configmap/publish", json={"changes": {"new-key.txt": "x"}})
    check(bad.status_code == 400, "不允许新增键（只允许改现有键）")


async def scenario_d(c: httpx.AsyncClient, base: str) -> None:
    print("\n=== 场景D：暂停读取请求与发版交错（一次请求只看到一版）===")
    before = await cm(c, base)
    ver = before["version"]
    old_keys = before["keys"]
    new_greeting = f"hello v{ver + 1}"
    new_features = f"feature=on v{ver + 1}"

    paused = {}

    def _paused_call():
        with httpx.Client(timeout=60) as sync:
            paused["resp"] = sync.post(
                f"{base}/groups/dir-main/call",
                json={"pause_after_first_key_seconds": 6}).json()

    t = threading.Thread(target=_paused_call)
    t.start()
    await asyncio.sleep(1.0)  # 等暂停请求读完第一个键
    pub = (await c.post(f"{base}/configmap/publish", json={
        "changes": {"greeting.txt": new_greeting, "features.txt": new_features},
    })).json()
    check(pub["version"] == ver + 1, f"暂停期间发版成功 v{pub['version']}")
    fresh = await call(c, base, "dir-main")
    check(fresh["source_version"] == ver + 1
          and fresh["values_read_by_process"] == {"greeting.txt": new_greeting,
                                                  "features.txt": new_features},
          "同一目录进程的新请求读到整份新版")
    await asyncio.get_event_loop().run_in_executor(None, t.join)
    resp = paused["resp"]
    check(resp["source_version"] == ver and resp["values_read_by_process"] == old_keys,
          "暂停请求恢复后仍返回整份旧版（版号与正文同版）")
    got = await c.get(f"{base}/configmap")
    body = got.json()
    check(body["version"] == ver + 1
          and body["keys"] == {"greeting.txt": new_greeting, "features.txt": new_features},
          "/configmap 的版号与正文属于同一版")
    # 再发一版，验证“目录组在读的请求”与最新版交错时仍自洽
    newer = (await c.post(f"{base}/configmap/publish", json={
        "changes": {"greeting.txt": f"hello v{ver + 2}",
                    "features.txt": f"feature=on v{ver + 2}"},
    })).json()
    check(newer["version"] == ver + 2, f"再发 v{newer['version']}")
    await wait_ready(c, base, timeout=40)


async def scenario_e(c: httpx.AsyncClient, base: str) -> None:
    print("\n=== 场景E：发版写第二个键失败 -> 整批回滚，不换版 ===")
    before_cm = await cm(c, base)
    before_groups = (await groups(c, base))["groups"]
    before_ids = {n: {m["id"] for m in live_members(v)}
                  for n, v in before_groups.items()}
    ver = before_cm["version"]
    r = await c.post(f"{base}/configmap/publish", json={
        "changes": {"greeting.txt": f"hello FAIL v{ver + 1}",
                    "features.txt": f"feature=FAIL v{ver + 1}"},
        "fail_on_second_key": True,
    })
    check(r.status_code >= 500, f"写第二个键失败 -> 错误状态 {r.status_code}")
    after_cm = await cm(c, base)
    check(after_cm["version"] == ver and after_cm["keys"] == before_cm["keys"],
          "失败后配置与版号照旧（未留下半份新配置）")
    after_groups = (await groups(c, base))["groups"]
    check(all(after_groups[n]["status"] == "current" for n in after_groups),
          "失败批次未触发 subPath 换版")
    check(all({m["id"] for m in live_members(after_groups[n])} == before_ids[n]
              for n in before_ids), "所有进程 id 未变（未换版）")
    ro = (await c.get(f"{base}/rollouts")).json()
    check(all(v["last_rollout"] is None or v["last_rollout"]["version"] <= ver
              for v in ro.values()), "rollouts 未记录失败版本")
    failures = (await c.get(f"{base}/configmap/failures")).json()["failures"]
    check(any(f["version_still"] == ver for f in failures), "失败批次已记录且版号仍为旧版")
    rd = await call(c, base, "dir-main")
    check(rd["values_read_by_process"] == before_cm["keys"],
          "目录挂载组读到的仍是上次成功发布的整份配置")


async def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--base", default="http://127.0.0.1:8000")
    args = ap.parse_args()
    async with httpx.AsyncClient(timeout=10) as c:
        await wait_ready(c, args.base, timeout=40)
        print("初始状态就绪：", json.dumps(
            {k: {"ready": v["ready"], "desired": v["desired"]}
             for k, v in (await groups(c, args.base))["groups"].items()}, ensure_ascii=False))
        await scenario_a(c, args.base)
        await scenario_b(c, args.base)
        await scenario_c(c, args.base)
        await scenario_d(c, args.base)
        await scenario_e(c, args.base)
    print("\n==== 汇总 ====")
    if FAILURES:
        seen, uniq = set(), []
        for f in FAILURES:
            if f not in seen:
                seen.add(f)
                uniq.append(f)
        print(f"失败 {len(FAILURES)} 项（去重 {len(uniq)} 项）:")
        for f in uniq:
            print("  -", f)
        sys.exit(1)
    print("全部断言通过。")


if __name__ == "__main__":
    asyncio.run(main())
