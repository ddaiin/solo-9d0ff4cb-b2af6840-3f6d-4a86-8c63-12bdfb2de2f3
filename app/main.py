"""Flask 入口：页面 + 运行接口。

环境变量：PGHOST / PGPORT / PGDATABASE / PGUSER / PGPASSWORD / PORT
"""
import atexit
import os
import signal
import threading

from flask import Flask, jsonify, render_template, request

from advisory_engine import MAX_WAIT_S, MIN_WAIT_S, DrillError, DrillManager
from engine import run_experiment
from presets import PRESETS
from script_parser import ScriptError, parse_script

app = Flask(__name__)

# advisory lock 演练：进程内同一时刻只允许一轮
DRILLS = DrillManager()
atexit.register(DRILLS.shutdown)


def _on_sigterm(signum, frame):
    """容器 stop 会发 SIGTERM：先结束试跑，再让进程退出。"""
    try:
        DRILLS.shutdown()
    finally:
        raise SystemExit(0)


signal.signal(signal.SIGTERM, _on_sigterm)

DEFAULT_LOCK_KEY = 20261120
DEFAULT_WAIT_TIMEOUT = 8.0

# 所有请求共用一个沙箱库，同一时刻只允许跑一轮实验，避免互相重置数据
RUN_LOCK = threading.Lock()

DEFAULT_TIMEOUT = 5.0
MAX_TIMEOUT = 60.0


def conninfo():
    return {
        "host": os.environ.get("PGHOST", "localhost"),
        "port": int(os.environ.get("PGPORT", "5432")),
        "dbname": os.environ.get("PGDATABASE", "sandbox"),
        "user": os.environ.get("PGUSER", "postgres"),
        "password": os.environ.get("PGPASSWORD", ""),
        "connect_timeout": 10,
    }


@app.get("/")
def index():
    return render_template("index.html")


@app.get("/api/presets")
def get_presets():
    return jsonify(PRESETS)


@app.post("/api/run")
def run():
    body = request.get_json(force=True, silent=True) or {}
    init_sql = (body.get("init_sql") or "").strip()
    script = (body.get("script") or "").strip()
    check_sql = (body.get("check_sql") or "").strip()
    try:
        timeout_s = float(body.get("timeout_s") or DEFAULT_TIMEOUT)
    except (TypeError, ValueError):
        timeout_s = DEFAULT_TIMEOUT
    timeout_s = min(max(timeout_s, 1.0), MAX_TIMEOUT)

    if not init_sql:
        return jsonify({"error": "初始数据 SQL 不能为空"}), 400
    if not check_sql:
        return jsonify({"error": "核对查询不能为空"}), 400
    try:
        steps = parse_script(script)
    except ScriptError as exc:
        return jsonify({"error": f"脚本解析失败：{exc}"}), 400

    if not RUN_LOCK.acquire(blocking=False):
        return jsonify({"error": "已有实验正在运行，请稍候（所有会话共用一个沙箱库）"}), 409
    try:
        rounds = run_experiment(conninfo(), init_sql, steps, check_sql, timeout_s)
    finally:
        RUN_LOCK.release()
    return jsonify({"rounds": rounds, "timeout_s": timeout_s})


# ---------------------------------------------------------------------------
# advisory lock 锁范围演练


@app.get("/locks")
def locks_page():
    return render_template("locks.html",
                           default_key=DEFAULT_LOCK_KEY,
                           default_wait=DEFAULT_WAIT_TIMEOUT,
                           min_wait=MIN_WAIT_S, max_wait=MAX_WAIT_S)


@app.post("/api/locks/start")
def locks_start():
    body = request.get_json(force=True, silent=True) or {}
    try:
        key = int(body.get("key") or DEFAULT_LOCK_KEY)
    except (TypeError, ValueError):
        return jsonify({"error": "任务号必须是整数"}), 400
    try:
        wait_timeout_s = float(body.get("wait_timeout_s") or DEFAULT_WAIT_TIMEOUT)
    except (TypeError, ValueError):
        return jsonify({"error": "申请时限必须是数字"}), 400
    try:
        state = DRILLS.start(conninfo(), key, wait_timeout_s)
    except DrillError as exc:
        return jsonify({"error": str(exc)}), 400
    except Exception as exc:  # 连接失败等，照实带回页面
        return jsonify({"error": f"启动锁范围演练失败：{exc}"}), 500
    return jsonify(state)


@app.post("/api/locks/action")
def locks_action():
    body = request.get_json(force=True, silent=True) or {}
    drill_id = body.get("drill_id") or ""
    action = body.get("action") or ""
    try:
        state = DRILLS.action(drill_id, action)
    except DrillError as exc:
        return jsonify({"error": str(exc)}), 400
    except Exception as exc:
        return jsonify({"error": f"操作失败：{exc}"}), 500
    return jsonify(state)


@app.get("/api/locks/state")
def locks_state():
    return jsonify(DRILLS.state(request.args.get("drill_id")))


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", "8080")), threaded=True)
