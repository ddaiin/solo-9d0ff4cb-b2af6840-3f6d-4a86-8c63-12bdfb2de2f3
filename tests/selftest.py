"""端到端自测：写偏斜（撤班样例）、锁等待、超时回滚与重跑、blocked 未阻塞分支。

用法：
  docker compose up -d --build 之后：
      docker compose exec web python tests/selftest.py
  或对着任意可达的 PostgreSQL：
      PGHOST=... PGPORT=... PGDATABASE=... PGUSER=... PGPASSWORD=... python tests/selftest.py
"""
import os
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "app"))

import psycopg2  # noqa: E402

from advisory_engine import DrillManager  # noqa: E402
from engine import run_experiment  # noqa: E402
from presets import PRESETS  # noqa: E402
from script_parser import ScriptError, parse_script  # noqa: E402

FAILURES = []


def conninfo():
    return {
        "host": os.environ.get("PGHOST", "localhost"),
        "port": int(os.environ.get("PGPORT", "5432")),
        "dbname": os.environ.get("PGDATABASE", "postgres"),
        "user": os.environ.get("PGUSER", "postgres"),
        "password": os.environ.get("PGPASSWORD", ""),
        "connect_timeout": 10,
    }


def preset(pid):
    return next(p for p in PRESETS if p["id"] == pid)


def run_preset(pid, timeout=6.0):
    p = preset(pid)
    steps = parse_script(p["script"])
    return run_experiment(conninfo(), p["init_sql"], steps, p["check_sql"], timeout)


def check(name, cond, detail=""):
    status = "PASS" if cond else "FAIL"
    print(f"  [{status}] {name}" + (f"  ({detail})" if detail and not cond else ""))
    if not cond:
        FAILURES.append(name)


def check_value(rows, col_name, columns):
    idx = columns.index(col_name)
    return rows[0][idx]


def test_parser():
    print("== 脚本解析器 ==")
    steps = parse_script(preset("lock-wait")["script"])
    check("解析行锁等待样例得到 4 步", len(steps) == 4, f"got {len(steps)}")
    check("第 2 步是 B/blocked", steps[1].session == "B" and steps[1].mode == "blocked")
    check("其余步骤是 complete 模式", all(s.mode == "complete" for s in steps if s.index != 1))
    try:
        parse_script("SELECT 1;")
        check("头部之外的 SQL 报错", False)
    except ScriptError:
        check("头部之外的 SQL 报错", True)
    try:
        parse_script("@A complete\n")
        check("空步骤报错", False)
    except ScriptError:
        check("空步骤报错", True)
    try:
        parse_script("@A turbo\nSELECT 1;")
        check("未知模式报错", False)
    except ScriptError:
        check("未知模式报错", True)


def test_write_skew():
    print("== 两人同时撤班（写偏斜） ==")
    rc, ser = run_preset("shift-withdraw")
    check("RC 轮正常完成", not rc["timed_out"] and not rc["error"], rc.get("error"))
    check("RC 两事务都提交",
          rc["outcomes"]["A"]["outcome"] == "committed"
          and rc["outcomes"]["B"]["outcome"] == "committed",
          str(rc["outcomes"]))
    rc_count = check_value(rc["check"]["rows"], "on_duty_count", rc["check"]["columns"])
    check("RC 撤班后无人值守（on_duty_count = 0）", rc_count == 0, f"got {rc_count}")

    check("SER 轮正常完成", not ser["timed_out"] and not ser["error"], ser.get("error"))
    outcomes = sorted(o["outcome"] for o in ser["outcomes"].values())
    check("SER 恰一个提交、一个中止", outcomes == ["aborted", "committed"], str(ser["outcomes"]))
    has_40001 = any(e["kind"] == "step_error" and e.get("pgcode") == "40001"
                    for e in ser["events"])
    check("SER 时间线出现 40001 序列化失败", has_40001)
    ser_count = check_value(ser["check"]["rows"], "on_duty_count", ser["check"]["columns"])
    check("SER 仍有一人在岗（on_duty_count = 1）", ser_count == 1, f"got {ser_count}")


def test_lock_wait():
    print("== 行锁等待（blocked 模式） ==")
    rc, ser = run_preset("lock-wait")
    check("RC 轮正常完成", not rc["timed_out"] and not rc["error"], rc.get("error"))
    blocked_ev = [e for e in rc["events"] if e["kind"] == "blocked" and e["session"] == "B"]
    check("B 被数据库确认阻塞", len(blocked_ev) == 1)
    check("阻塞者正是会话 A", bool(blocked_ev and blocked_ev[0]["by_other"]))
    resumed = [e for e in rc["events"]
               if e["kind"] == "step_ok" and e["session"] == "B" and e.get("after_blocked")]
    check("A 提交后 B 的 UPDATE 解除阻塞并完成", bool(resumed))
    check("RC 两事务都提交",
          rc["outcomes"]["A"]["outcome"] == "committed"
          and rc["outcomes"]["B"]["outcome"] == "committed",
          str(rc["outcomes"]))
    rc_bal = check_value(rc["check"]["rows"], "balance", rc["check"]["columns"])
    check("RC 余额 = 700（B 在 A 的结果上继续）", rc_bal == 700, f"got {rc_bal}")

    check("SER 轮正常完成", not ser["timed_out"] and not ser["error"], ser.get("error"))
    check("SER 下 A 提交、B 中止",
          ser["outcomes"]["A"]["outcome"] == "committed"
          and ser["outcomes"]["B"]["outcome"] == "aborted",
          str(ser["outcomes"]))
    ser_bal = check_value(ser["check"]["rows"], "balance", ser["check"]["columns"])
    check("SER 余额 = 900（只有 A 生效）", ser_bal == 900, f"got {ser_bal}")


def test_timeout_and_rerun():
    print("== 超时回滚与重跑 ==")
    rc, ser = run_preset("timeout-demo", timeout=3.0)
    for rnd, name in ((rc, "RC"), (ser, "SER")):
        check(f"{name} 轮判定为超时", rnd["timed_out"], str(rnd.get("error")))
        check(f"{name} 两事务都被回滚",
              rnd["outcomes"]["A"]["outcome"] == "rolled_back"
              and rnd["outcomes"]["B"]["outcome"] == "rolled_back",
              str(rnd["outcomes"]))
        bal = check_value(rnd["check"]["rows"], "balance", rnd["check"]["columns"])
        check(f"{name} 余额保持 1000（未提交的全部回滚）", bal == 1000, f"got {bal}")
    cancelled = any(e["kind"] == "step_error" and e.get("pgcode") == "57014"
                    for e in rc["events"])
    check("RC 时间线出现语句被取消（57014）", cancelled)

    # 超时之后立刻重跑另一组实验：仍应从初始数据开始并正常完成
    rc2, _ = run_preset("lock-wait")
    bal2 = check_value(rc2["check"]["rows"], "balance", rc2["check"]["columns"])
    check("超时后重跑仍从初始数据开始（锁等待样例 RC 余额 = 700）",
          not rc2["timed_out"] and bal2 == 700, f"got {bal2}")


def test_no_block_branch():
    print("== blocked 模式但语句未阻塞 ==")
    init = preset("lock-wait")["init_sql"]
    script = """@B blocked
UPDATE accounts SET balance = 0 WHERE id = 999;

@B complete
COMMIT;"""
    steps = parse_script(script)
    rc, _ = run_experiment(conninfo(), init, steps,
                           "SELECT balance FROM accounts WHERE id = 1;", 5.0)
    check("语句直接完成、本轮未超时", not rc["timed_out"] and not rc["error"])
    check("时间线记录“未阻塞”事件",
          any(e["kind"] == "no_block" for e in rc["events"]))
    bal = check_value(rc["check"]["rows"], "balance", rc["check"]["columns"])
    check("未命中任何行，余额不变（1000）", bal == 1000, f"got {bal}")


# ---------------------------------------------------------------------------
# advisory lock 锁范围演练


def _wait_for(predicate, limit=5.0):
    deadline = time.monotonic() + limit
    while time.monotonic() < deadline:
        value = predicate()
        if value:
            return value
        time.sleep(0.05)
    return predicate()


def _external_lock_free(key):
    """独立连接：任务号是否空闲（不看演练自己的控制连接）。"""
    conn = psycopg2.connect(**conninfo())
    conn.autocommit = True
    try:
        cur = conn.cursor()
        cur.execute("SELECT pg_try_advisory_lock(%s)", (key,))
        got = bool(cur.fetchone()[0])
        if got:
            cur.execute("SELECT pg_advisory_unlock(%s)", (key,))
        cur.close()
        return got
    finally:
        conn.close()


def _events(drill, kind=None, session=None):
    return [e for e in drill["events"]
            if (kind is None or e["kind"] == kind)
            and (session is None or e["session"] == session)]


def test_advisory_scopes():
    print("== advisory lock：事务级 vs 会话级，回滚不解除会话锁 ==")
    mgr = DrillManager()
    try:
        drill = mgr.start(conninfo(), 914201, 6.0)
        check("试跑启动后处于进行中", drill["state"] == "running", str(drill.get("error")))
        check("事务级锁已持有", drill["locks"]["transaction"]["held"] is True, str(drill["locks"]))
        check("会话级申请排队在事务锁之后（同一任务号互相冲突）",
              drill["connections"]["session"]["status"] == "waiting",
              str(drill["connections"]["session"]))
        check("等待者已申请且在等待",
              _wait_for(lambda: (mgr.state(drill["drill_id"])["drill"]
                                 ["connections"]["waiter"]["status"] == "waiting")),
              str(drill["connections"]["waiter"]))

        # 回滚持锁事务：只有事务级锁释放；会话级申请随即获锁，等待者仍被挡住
        drill = mgr.action(drill["drill_id"], "rollback_tx")
        check("回滚后事务级锁已释放", drill["locks"]["transaction"]["held"] is False)
        check("回滚记录释放时刻", drill["locks"]["transaction"]["at"] is not None)
        check("会话级申请在事务回滚后获锁",
              _wait_for(lambda: mgr.state(drill["drill_id"])["drill"]
                        ["connections"]["session"]["lock_held"] is True),
              str(drill["connections"]["session"]))
        drill = mgr.state(drill["drill_id"])["drill"]
        check("会话连接自己的事务已回滚，但会话锁仍持有",
              drill["connections"]["session"]["transaction"] == "idle"
              and drill["connections"]["session"]["lock_held"] is True,
              str(drill["connections"]["session"]))
        check("时间线确认“回滚后仍持锁（pg_locks）”",
              any(e.get("verified") is True
                  for e in _events(drill, "session_survives_rollback")))
        time.sleep(0.4)  # 给等待者一点时间：事务锁没了也不该获锁
        waiter = mgr.state(drill["drill_id"])["drill"]["connections"]["waiter"]
        check("事务锁释放后等待者仍在等（会话锁仍在）", waiter["status"] == "waiting",
              str(waiter))
        check("等待者阻塞者只剩会话连接 pid",
              drill["connections"]["session"]["pid"] in (waiter["blockers"] or []),
              str(waiter))

        # 释放会话级锁 → 等待者获锁
        drill = mgr.action(drill["drill_id"], "release_session")
        check("释放会话级锁后不再持锁", drill["locks"]["session"]["held"] is False)
        check("会话锁释放时刻已记录", drill["locks"]["session"]["at"] is not None)
        acquired = _wait_for(lambda: (lambda w: w if w["status"] == "acquired" else None)(
            mgr.state(drill["drill_id"])["drill"]["connections"]["waiter"]))
        check("会话锁释放后等待者获锁", bool(acquired),
              str(mgr.state(drill["drill_id"])["drill"]["connections"]["waiter"]))
        check("等待者记录了等待时长", bool(acquired and acquired["wait_s"] and acquired["wait_s"] > 0),
              str(acquired))
        drill = mgr.state(drill["drill_id"])["drill"]
        check("两种锁的释放时刻都可见",
              drill["locks"]["transaction"]["at"] and drill["locks"]["session"]["at"])

        # 结束试跑 → 全新连接验证任务号空闲
        drill = mgr.action(drill["drill_id"], "end")
        check("结束试跑后清理验证通过", drill["cleanup"]["verified"] is True,
              str(drill["cleanup"]))
        check("结束试跑后独立连接可拿到任务号", _external_lock_free(914201))
    finally:
        mgr.shutdown()


def test_advisory_timeout_and_cleanup():
    print("== advisory lock：等待超时 + 结束试跑清理 ==")
    mgr = DrillManager()
    try:
        drill = mgr.start(conninfo(), 914202, 1.0)
        _wait_for(lambda: (mgr.state(drill["drill_id"])["drill"]
                           ["connections"]["waiter"]["status"] == "timeout"), limit=5.0)
        drill = mgr.state(drill["drill_id"])["drill"]
        waiter = drill["connections"]["waiter"]
        check("等待者在时限内未获锁（timeout）", waiter["status"] == "timeout", str(waiter))
        check("时间线出现 57014 取消", any(e.get("pgcode") == "57014"
                                            for e in _events(drill, "wait_timeout")))
        check("超时后事务级锁仍持有（等待者超时不改变持锁状态）",
              drill["locks"]["transaction"]["held"] is True)

        # 待试跑被结束：两种锁都释放，等待者连接关闭，任务号空闲
        drill = mgr.action(drill["drill_id"], "end")
        check("结束试跑后台账显示两种锁都不再持有",
              drill["locks"]["transaction"]["held"] is False
              and drill["locks"]["session"]["held"] is False,
              str(drill["locks"]))
        check("结束试跑后任务号空闲（新连接验证）", drill["cleanup"]["verified"] is True,
              str(drill["cleanup"]))

        # 失败分支：启动后立即结束，另一轮马上开始，不应被上一轮卡住
        drill2 = mgr.start(conninfo(), 914203, 5.0)
        check("新一轮能立即开始（上一轮已被彻底结束）", drill2["state"] == "running",
              str(drill2.get("error")))
        mgr.action(drill2["drill_id"], "end")
        check("新一轮结束后任务号空闲", _external_lock_free(914203))
    finally:
        mgr.shutdown()


def test_advisory_restart_release():
    print("== advisory lock：会话断开（模拟重启）后锁释放 ==")
    mgr = DrillManager()
    key = 914204
    try:
        drill = mgr.start(conninfo(), key, 10.0)
        drill = mgr.action(drill["drill_id"], "rollback_tx")
        _wait_for(lambda: mgr.state(drill["drill_id"])["drill"]
                  ["connections"]["session"]["lock_held"] is True)
        drill = mgr.state(drill["drill_id"])["drill"]
        sess_pid = drill["connections"]["session"]["pid"]
        check("断开前会话级锁由 pg_locks 确认持有", drill["locks"]["session"]["held"] is True)

        # 模拟进程被杀/容器重启：在服务端终止会话连接
        conn = psycopg2.connect(**conninfo())
        conn.autocommit = True
        cur = conn.cursor()
        cur.execute("SELECT pg_terminate_backend(%s)", (sess_pid,))
        check("服务端终止会话连接成功", cur.fetchone()[0] is True)
        cur.close()
        conn.close()

        drill = _wait_for(lambda: (lambda d: d if not d["locks"]["session"]["held"] else None)(
            mgr.state(drill["drill_id"])["drill"]), limit=4.0)
        check("连接断开后会话级锁被 PostgreSQL 释放", bool(drill),
              str(mgr.state(drill["drill_id"])["drill"]["locks"]["session"]))
        check("页面时间线记录锁被强制释放",
              any(e["kind"] == "lock_lost" for e in _events(drill, session="SESSION")))
        drill = mgr.state(drill["drill_id"])["drill"]
        check("会话断开后独立连接可拿到任务号", _external_lock_free(key))
        drill = mgr.action(drill["drill_id"], "end")
        check("结束试跑后清理验证通过", drill["cleanup"]["verified"] is True,
              str(drill["cleanup"]))
    finally:
        mgr.shutdown()


def main():
    test_parser()
    test_write_skew()
    test_lock_wait()
    test_timeout_and_rerun()
    test_no_block_branch()
    test_advisory_scopes()
    test_advisory_timeout_and_cleanup()
    test_advisory_restart_release()
    print()
    if FAILURES:
        print(f"共 {len(FAILURES)} 项失败：")
        for name in FAILURES:
            print("  -", name)
        return 1
    print("全部自测通过。")
    return 0


if __name__ == "__main__":
    sys.exit(main())
