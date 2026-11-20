"""PostgreSQL advisory lock 锁范围演练引擎。

一次演练开三条连接，申请同一个任务号（bigint key）：

  TX       事务级：BEGIN 后 SELECT pg_advisory_xact_lock(key)，事务保持打开；
  SESSION  会话级：事务里 SELECT pg_advisory_lock(key)，随后由引擎对该事务执行
           ROLLBACK，并用 pg_locks 验证锁仍然 granted —— 回滚不会释放会话级锁；
  WAITER   带时限：后台线程执行 SELECT pg_advisory_lock(key)，由 statement_timeout
           限定等待上限，记录等待时长、阻塞者、是否获锁。

关键事实：**两种 advisory lock 共用同一个锁命名空间**，同一任务号下它们互相冲突。
因此本演练不伪造“两个连接同时持锁”，而是让会话连接排在事务锁之后申请：

  1. TX 先拿到事务级锁；
  2. SESSION 申请同一任务号，被 TX 挡住（pg_locks granted = false）；
  3. WAITER 在确认 SESSION 已排队后申请，排在两者之后；
  4. 页面“回滚持锁事务” → 事务级锁释放（记录释放时刻），SESSION 随即获锁，
     并把它带在自己的事务回滚之后（再次证明回滚不释放会话级锁）；
  5. WAITER 仍在等，阻塞者变成 SESSION；直到页面“释放会话级锁”或结束试跑，
     它才获锁（或先到 statement_timeout 而超时）。

清理约束：

  * “结束试跑”先取消 WAITER，再取消仍在排队的 SESSION 申请、回滚 TX、
    显式解锁 SESSION，最后关闭全部连接；用一条全新连接 pg_try_advisory_lock(key)
    验证任务号空闲；
  * 开始新一轮前先彻底结束上一轮，超时/失败不会把连接或锁带进下一轮；
  * 进程退出（atexit / SIGTERM）与容器重启都会关闭连接，PostgreSQL 随之释放
    该会话持有的全部 advisory lock。
"""
from __future__ import annotations

import secrets
import threading
import time
from datetime import datetime, timezone

import psycopg2

HOLDER_TIMEOUT_MS = 3000     # 持锁连接申请锁的时限，避免被外部残留锁卡死
CANCEL_GRACE = 3.0           # 结束试跑时等待后台申请/等待线程退出的宽限（秒）
MIN_WAIT_S = 1.0
MAX_WAIT_S = 120.0
INT8_MIN = -(2 ** 63)
INT8_MAX = 2 ** 63 - 1


class DrillError(Exception):
    """演练操作失败（直接展示给页面）。"""


def _now_iso():
    return datetime.now(timezone.utc).astimezone().isoformat(timespec="milliseconds")


def _err_info(exc):
    pgcode = getattr(exc, "pgcode", None)
    diag = getattr(exc, "diag", None)
    msg = getattr(diag, "message_primary", None) if diag else None
    return pgcode, (msg or str(exc).strip())


def _txn_label(conn):
    """psycopg2 事务状态转成人能读的标签；连接已断则返回 unknown。"""
    try:
        from psycopg2 import extensions

        status = conn.get_transaction_status()
    except Exception:
        return "unknown"
    return {
        extensions.TRANSACTION_STATUS_IDLE: "idle",
        extensions.TRANSACTION_STATUS_ACTIVE: "active",
        extensions.TRANSACTION_STATUS_INTRANS: "in_transaction",
        extensions.TRANSACTION_STATUS_INERROR: "in_failed_transaction",
        extensions.TRANSACTION_STATUS_UNKNOWN: "unknown",
    }.get(status, "unknown")


class AdvisoryDrill:
    """一次锁范围演练。所有对外方法都由 DrillManager 串行调用。"""

    def __init__(self, conninfo, key, wait_timeout_s):
        self.conninfo = dict(conninfo)
        self.key = int(key)
        self.wait_timeout_s = float(wait_timeout_s)
        self.drill_id = secrets.token_hex(8)
        self.started_at = _now_iso()
        self.t0 = time.monotonic()

        self._lock = threading.RLock()       # 连接/状态字段
        self._event_lock = threading.Lock()  # 事件时间线
        self._ctl_lock = threading.Lock()    # 控制连接串行使用

        self.events = []
        self.ctl = None
        self.tx = None
        self.sess = None
        self.tx_pid = None
        self.sess_pid = None
        self.tx_status = "idle"              # idle / open / committed / rolled_back / error
        self.session_phase = "idle"          # idle / connecting / waiting / held / cancelled / error
        self.session_held = False
        self.session_attempt = None

        self.tx_release = {"at_s": None, "at": None, "reason": None}
        self.session_release = {"at_s": None, "at": None, "reason": None}

        self.waiter = None
        self.waiter_attempt = 0
        self.ended = False
        self.end_reason = None
        self.error = None
        self.cleanup = None

    # ------------------------------------------------------------------ 基础设施

    def _connect(self, role):
        params = dict(self.conninfo)
        params["application_name"] = f"advisory-drill-{role}"
        conn = psycopg2.connect(**params)
        conn.autocommit = True
        return conn

    def _log(self, session, kind, **kw):
        with self._event_lock:
            self.events.append({
                "t": round(time.monotonic() - self.t0, 3),
                "at": _now_iso(),
                "session": session,
                "kind": kind,
                **kw,
            })

    def _advisory_rows(self, pid):
        """控制连接上查该后端持有的 advisory 锁 granted 列表；失败返回 None。"""
        if pid is None or self.ctl is None:
            return None
        try:
            with self._ctl_lock:
                cur = self.ctl.cursor()
                cur.execute(
                    "SELECT granted FROM pg_locks "
                    "WHERE pid = %s AND locktype = 'advisory'",
                    (pid,),
                )
                rows = [bool(r[0]) for r in cur.fetchall()]
                cur.close()
            return rows
        except Exception:
            return None

    def _blockers(self, pid):
        if pid is None or self.ctl is None:
            return []
        try:
            with self._ctl_lock:
                cur = self.ctl.cursor()
                cur.execute("SELECT pg_blocking_pids(%s)", (pid,))
                row = cur.fetchone()
                cur.close()
            return list(row[0]) if row and row[0] else []
        except Exception:
            return []

    def _holds_lock(self, pid):
        rows = self._advisory_rows(pid)
        return any(rows) if rows is not None else None

    # ------------------------------------------------------------------ 启动

    def start(self):
        try:
            self.ctl = self._connect("ctl")

            # 一开始就确认任务号空闲，避免把外部残留锁误当成自己的。
            cur = self.ctl.cursor()
            cur.execute("SELECT pg_try_advisory_lock(%s)", (self.key,))
            free = bool(cur.fetchone()[0])
            if free:
                cur.execute("SELECT pg_advisory_unlock(%s)", (self.key,))
            cur.close()
            if not free:
                raise DrillError(
                    f"任务号 {self.key} 已被其他会话占用（可能是上一轮残留或外部连接）；"
                    "请换一个任务号，或先手动释放持锁连接"
                )
            self._log("SYS", "drill_start", key=self.key,
                      detail=f"任务号 {self.key} 空闲；等待时限 {self.wait_timeout_s:g}s。"
                             "同一任务号下事务级与会话级锁共用一个命名空间，互相冲突。")

            # --- 连接 1：事务级锁，事务保持打开 ---
            self.tx = self._connect("tx")
            self.tx_pid = self.tx.get_backend_pid()
            cur = self.tx.cursor()
            cur.execute("SET statement_timeout = %s", (HOLDER_TIMEOUT_MS,))
            cur.execute("BEGIN")
            cur.execute("SELECT pg_advisory_xact_lock(%s)", (self.key,))
            cur.fetchall()
            cur.close()
            self.tx_status = "open"
            self._log("TX", "lock_acquired", scope="transaction", pid=self.tx_pid,
                      detail="BEGIN 后 pg_advisory_xact_lock，事务保持打开")

            # --- 连接 2：会话级锁，在事务内申请，随后回滚事务 ---
            self.sess = self._connect("session")
            self.sess_pid = self.sess.get_backend_pid()
            self.session_phase = "connecting"
            self._start_session_acquire()

            # 等会话连接明确“排队中”或“已获锁”，这样等待连接才排在它之后。
            self._wait_session_queued(3.0)

            # --- 连接 3：带时限的等待者 ---
            self._start_waiter()

            if self._holds_lock(self.tx_pid) is not True:
                raise DrillError("事务级锁申请后未在 pg_locks 中看到 granted 记录")
            self._log("SYS", "locks_verified",
                      detail=f"pg_locks 确认 TX pid {self.tx_pid} 持有事务级锁；"
                             f"SESSION pid {self.sess_pid} 状态：{self.session_phase}")
        except Exception as exc:
            pgcode, msg = _err_info(exc)
            self.error = msg
            self._log("SYS", "start_error", pgcode=pgcode, error=msg)
            try:
                self.end("启动失败，清理本轮连接")
            except Exception:
                pass
            raise DrillError(f"启动锁范围演练失败：{msg}") from exc

    def _wait_session_queued(self, limit_s):
        """轮询到会话连接状态不再是 connecting，或确认它已被事务锁挡住。"""
        deadline = time.monotonic() + limit_s
        while time.monotonic() < deadline:
            with self._lock:
                phase = self.session_phase
            if phase in ("held", "error", "cancelled"):
                return
            blockers = self._blockers(self.sess_pid)
            granted = self._advisory_rows(self.sess_pid)
            if blockers or (granted is not None and False in granted):
                with self._lock:
                    if self.session_phase == "connecting":
                        self.session_phase = "waiting"
                self._log("SESSION", "session_waiting", pid=self.sess_pid,
                          blockers=blockers, locked_same_key_scope=True,
                          detail="同一任务号的会话级申请排队在事务级锁之后；"
                                 "阻塞者 pid：" + (", ".join(map(str, blockers)) or "—"))
                return
            time.sleep(0.02)

    def _start_session_acquire(self):
        attempt = {"done": threading.Event(), "cancel_requested": False}
        self.session_attempt = attempt
        thread = threading.Thread(target=self._session_work, args=(attempt,),
                                  name=f"advisory-session-{self.drill_id}",
                                  daemon=True)
        attempt["thread"] = thread
        thread.start()

    def _session_work(self, attempt):
        conn = self.sess
        status = "error"
        note = None
        try:
            cur = conn.cursor()
            cur.execute("SET statement_timeout = 0")
            cur.execute("BEGIN")
            cur.execute("SELECT pg_advisory_lock(%s)", (self.key,))
            cur.fetchall()
            # 会话级锁不随事务结束：回滚后锁应当仍在。
            cur.execute("ROLLBACK")
            cur.close()
            with self._lock:
                if self.ended:
                    # 收尾期间才拿到锁：不能让它带着锁进入下一轮。
                    try:
                        conn.close()
                    except Exception:
                        pass
                    status = "cancelled"
                    note = "结束时才获锁；已立即关闭连接释放"
                    self.session_phase = "cancelled"
                    self.session_held = False
                else:
                    self.session_phase = "held"
                    self.session_held = True
                    status = "held"
            if status != "held":
                return
            still_held = self._holds_lock(self.sess_pid)
            self._log("SESSION", "session_acquired", pid=self.sess_pid,
                      detail="在事务内 pg_advisory_lock，随后 ROLLBACK 事务")
            self._log("SESSION", "session_survives_rollback", pid=self.sess_pid,
                      verified=still_held,
                      detail="事务已回滚；pg_locks 中会话级锁仍 granted = "
                             + {True: "true（回滚没有释放它）", False: "false（异常）",
                                None: "未知"}[still_held])
        except Exception as exc:
            pgcode, msg = _err_info(exc)
            with self._lock:
                cancelled = attempt["cancel_requested"]
            if cancelled:
                status = "cancelled"
                note = "结束试跑：取消排队中的会话级申请"
            else:
                status = "error"
                note = msg
                self._log("SESSION", "session_error", pid=self.sess_pid,
                          pgcode=pgcode, error=msg)
            with self._lock:
                if not (self.session_phase == "held" and status == "held"):
                    self.session_phase = status
        finally:
            if status == "cancelled":
                self._log("SESSION", "session_cancelled", pid=self.sess_pid,
                          detail=note)
            attempt["result"] = status
            attempt["note"] = note
            attempt["done"].set()

    def _start_waiter(self):
        conn = self._connect("waiter")
        pid = conn.get_backend_pid()
        self.waiter_attempt += 1
        attempt = {
            "attempt": self.waiter_attempt,
            "conn": conn,
            "pid": pid,
            "status": "waiting",
            "acquired": None,
            "wait_s": None,
            "error": None,
            "note": None,
            "blockers": [],
            "waiting_logged": False,
            "cancel_requested": False,
            "started_t": round(time.monotonic() - self.t0, 3),
            "t0": time.monotonic(),
            "done": threading.Event(),
        }
        with self._lock:
            self.waiter = attempt
        self._log("WAITER", "wait_start", pid=pid, attempt=attempt["attempt"],
                  limit_s=self.wait_timeout_s,
                  detail=f"statement_timeout = {int(self.wait_timeout_s * 1000)}ms，"
                         "执行 pg_advisory_lock")
        thread = threading.Thread(target=self._waiter_work, args=(attempt,),
                                  name=f"advisory-waiter-{self.drill_id}",
                                  daemon=True)
        attempt["thread"] = thread
        thread.start()

    def _waiter_work(self, attempt):
        conn = attempt["conn"]
        t0 = attempt["t0"]
        status = "error"
        acquired = False
        wait_s = None
        error = None
        note = None
        try:
            cur = conn.cursor()
            cur.execute("SET statement_timeout = %s",
                        (int(self.wait_timeout_s * 1000),))
            cur.execute("SELECT pg_advisory_lock(%s)", (self.key,))
            cur.fetchall()
            acquired = True
            wait_s = round(time.monotonic() - t0, 3)
            status = "acquired"
            # 等待者只是“申请人”：拿到锁后立即解锁并关闭连接，不把锁带走。
            try:
                cur.execute("SELECT pg_advisory_unlock(%s)", (self.key,))
                unlocked = cur.fetchone()
                if not (unlocked and unlocked[0]):
                    note = "获锁后 pg_advisory_unlock 返回 false"
            except Exception as exc:
                pgcode, msg = _err_info(exc)
                note = f"获锁后解锁失败（{pgcode or ''} {msg}），连接关闭时释放"
            cur.close()
        except Exception as exc:
            wait_s = round(time.monotonic() - t0, 3)
            pgcode, msg = _err_info(exc)
            with self._lock:
                cancelled = attempt["cancel_requested"]
            if cancelled:
                status = "cancelled"
                note = "结束试跑时取消等待"
            elif pgcode == "57014":
                status = "timeout"
                error = msg
                note = f"等待超过 {self.wait_timeout_s:g}s，statement_timeout 取消"
            else:
                status = "error"
                error = msg
        finally:
            try:
                conn.close()
            except Exception:
                pass
            with self._lock:
                attempt.update(status=status, acquired=acquired,
                               wait_s=wait_s, error=error, note=note)
            if status == "acquired":
                self._log("WAITER", "wait_acquired", pid=attempt["pid"],
                          attempt=attempt["attempt"], wait_s=wait_s, note=note,
                          detail="获锁后立即 pg_advisory_unlock 并关闭连接")
            elif status == "timeout":
                self._log("WAITER", "wait_timeout", pid=attempt["pid"],
                          attempt=attempt["attempt"], wait_s=wait_s, error=error,
                          pgcode="57014",
                          detail=f"已等待 {wait_s:g}s 仍未获锁；statement_timeout 取消，"
                                 "等待连接已关闭")
            elif status == "cancelled":
                self._log("WAITER", "wait_cancelled", pid=attempt["pid"],
                          attempt=attempt["attempt"], wait_s=wait_s, detail="结束试跑：取消等待并关闭连接")
            else:
                self._log("WAITER", "wait_error", pid=attempt["pid"],
                          attempt=attempt["attempt"], wait_s=wait_s, error=error,
                          detail="等待连接已关闭")
            attempt["done"].set()

    def _observe_waiting(self, attempt):
        """等待期间在控制连接上记录一次“确实在等谁”。"""
        if attempt is None or attempt.get("status") != "waiting":
            return
        blockers = self._blockers(attempt["pid"])
        attempt["blockers"] = blockers
        if blockers:
            with self._event_lock:
                if not attempt.get("waiting_logged"):
                    attempt["waiting_logged"] = True
                    self.events.append({
                        "t": round(time.monotonic() - self.t0, 3),
                        "at": _now_iso(),
                        "session": "WAITER",
                        "kind": "waiting",
                        "blockers": blockers,
                        "detail": "pg_blocking_pids → " + ", ".join(map(str, blockers)),
                    })

    # ------------------------------------------------------------------ 操作

    def _finish_tx(self, command, reason):
        conn = self.tx
        if conn is None or self.tx_status != "open":
            raise DrillError("事务已经结束，无法再次提交或回滚")
        err = None
        try:
            cur = conn.cursor()
            cur.execute(command)
            cur.close()
        except Exception as exc:
            err = _err_info(exc)
        held = self._holds_lock(self.tx_pid)
        at_s = round(time.monotonic() - self.t0, 3)
        if err is None:
            with self._lock:
                self.tx_status = "committed" if command == "COMMIT" else "rolled_back"
                self.tx_release = {"at_s": at_s, "at": _now_iso(), "reason": reason}
            self._log("TX", "lock_released", scope="transaction", pid=self.tx_pid,
                      at_s=at_s, verified=(held is not True), reason=reason,
                      detail=reason + "；pg_locks 确认："
                             + ("已释放" if held is not True else "仍持有（异常）"))
            return at_s

        with self._lock:
            self.tx_status = "error"
            self.tx_release = {"at_s": at_s, "at": _now_iso(),
                               "reason": f"{reason}（失败：{err[0] or ''} {err[1]}，"
                                         "关闭连接释放）"}
        self._log("TX", "rollback_error" if command == "ROLLBACK" else "commit_error",
                  pgcode=err[0], error=err[1], detail="操作失败，关闭事务连接以释放锁")
        try:
            conn.close()
        except Exception:
            pass
        held = self._holds_lock(self.tx_pid)
        self._log("TX", "lock_released", scope="transaction", pid=self.tx_pid,
                  at_s=at_s, verified=(held is not True), reason=reason,
                  detail="COMMIT/ROLLBACK 失败后关闭事务连接，锁随连接关闭释放")
        raise DrillError(f"{command} 失败：{err[1]}；已关闭事务连接，锁已释放")

    def rollback_tx(self):
        return self._finish_tx("ROLLBACK", "页面回滚持锁事务，事务级锁随 ROLLBACK 释放")

    def commit_tx(self):
        return self._finish_tx("COMMIT", "页面提交持锁事务，事务级锁随 COMMIT 释放")

    def release_session(self):
        conn = self.sess
        if conn is None:
            raise DrillError("会话连接不存在")
        with self._lock:
            phase = self.session_phase
            held = self.session_held
        if phase == "waiting":
            raise DrillError("会话级申请仍在事务锁后面排队，尚未获锁；"
                             "先回滚/提交事务，或直接结束试跑")
        if not held:
            raise DrillError("会话级锁尚未持有（可能已释放或申请失败）")

        err = None
        unlocked = False
        try:
            cur = conn.cursor()
            cur.execute("SELECT pg_advisory_unlock(%s)", (self.key,))
            row = cur.fetchone()
            unlocked = bool(row and row[0])
            cur.close()
        except Exception as exc:
            err = _err_info(exc)
        held_now = self._holds_lock(self.sess_pid)
        at_s = round(time.monotonic() - self.t0, 3)
        with self._lock:
            self.session_held = False
            self.session_phase = "released"
        if err is None and unlocked:
            with self._lock:
                self.session_release = {
                    "at_s": at_s, "at": _now_iso(),
                    "reason": "页面显式 pg_advisory_unlock，会话级锁释放",
                }
            self._log("SESSION", "lock_released", scope="session",
                      pid=self.sess_pid, at_s=at_s, verified=(held_now is not True),
                      reason="显式 pg_advisory_unlock",
                      detail="显式 pg_advisory_unlock（与事务无关）")
            return at_s

        detail = "pg_advisory_unlock 返回 false" if err is None else f"{err[0] or ''} {err[1]}"
        try:
            conn.close()
        except Exception:
            pass
        with self._lock:
            self.session_release = {
                "at_s": at_s, "at": _now_iso(),
                "reason": f"显式解锁失败（{detail}），关闭会话连接释放",
            }
        self._log("SESSION", "lock_released", scope="session", pid=self.sess_pid,
                  at_s=at_s, verified=True, reason="关闭会话连接",
                  detail=f"解锁失败：{detail}；关闭连接释放")
        if err is not None:
            raise DrillError(f"释放会话级锁失败：{err[1]}；已关闭会话连接释放")

    def retry_waiter(self):
        with self._lock:
            waiter = self.waiter
            if waiter is not None and not waiter["done"].is_set():
                raise DrillError("等待连接仍在等待，无需重新申请")
        if waiter is not None:
            try:
                waiter["conn"].close()
            except Exception:
                pass
        with self._lock:
            if self.ended:
                raise DrillError("试跑已结束，请开始新一轮")
        self._start_waiter()
        return self.waiter["attempt"]

    # ------------------------------------------------------------------ 结束/清理

    def _verify_key_free(self):
        """用一条全新连接证明任务号确实空闲（短暂重试，吸收取消竞态）。"""
        for attempt in range(6):
            conn = None
            try:
                conn = self._connect("verify")
                cur = conn.cursor()
                cur.execute("SELECT pg_try_advisory_lock(%s)", (self.key,))
                got = bool(cur.fetchone()[0])
                if got:
                    cur.execute("SELECT pg_advisory_unlock(%s)", (self.key,))
                cur.close()
                if got:
                    return True
            except Exception:
                return None
            finally:
                if conn is not None:
                    try:
                        conn.close()
                    except Exception:
                        pass
            if attempt < 5:
                time.sleep(0.1)
        return False

    def _cancel_session_attempt(self):
        with self._lock:
            attempt = self.session_attempt
            phase = self.session_phase
        if attempt is None or attempt["done"].is_set():
            return
        with self._lock:
            attempt["cancel_requested"] = True
        try:
            self.sess.cancel()
        except Exception:
            pass
        if not attempt["done"].wait(CANCEL_GRACE):
            self._log("SESSION", "cancel_timeout",
                      detail="会话级申请未在宽限期内退出；关闭连接兜底")

    def end(self, reason="结束试跑"):
        with self._lock:
            if self.ended:
                return
            self.ended = True
            self.end_reason = reason
            waiter = self.waiter
            tx_status = self.tx_status
            session_held = self.session_held
            session_phase = self.session_phase
        self._log("SYS", "end_start", detail=reason)

        # 1) 先取消仍在等待的第三条连接，避免收尾期间它又拿到锁。
        if waiter is not None and not waiter["done"].is_set():
            with self._lock:
                waiter["cancel_requested"] = True
            try:
                waiter["conn"].cancel()
            except Exception:
                pass
            if not waiter["done"].wait(CANCEL_GRACE):
                self._log("WAITER", "cancel_timeout",
                          detail="等待连接未在宽限期内退出；statement_timeout 到期后会自行退出")
        if waiter is not None:
            try:
                waiter["conn"].close()
            except Exception:
                pass

        # 2) 取消仍在排队的会话级申请（若已获锁则保留，交由第 4 步显式解锁）。
        if session_phase in ("connecting", "waiting") or (
                not session_held and self.sess is not None):
            still_queued = False
            with self._lock:
                still_queued = self.session_phase not in ("held", "released")
            if still_queued:
                self._cancel_session_attempt()

        # 3) 回滚仍未结束的持锁事务（释放事务级锁）。
        if tx_status == "open":
            try:
                self._finish_tx("ROLLBACK", f"{reason}：回滚持锁事务，事务级锁释放")
            except DrillError:
                pass
        if self.tx is not None:
            try:
                self.tx.close()
            except Exception:
                pass

        # 4) 会话级锁：显式 unlock（失败/已断开时关闭连接释放）。
        with self._lock:
            session_held = self.session_held
        if session_held:
            try:
                self.release_session()
            except DrillError:
                pass
        if self.sess is not None:
            try:
                self.sess.close()
            except Exception:
                pass

        # 5) 关闭控制连接，再用全新连接验证任务号空闲。
        if self.ctl is not None:
            try:
                self.ctl.close()
            except Exception:
                pass
            self.ctl = None
        free = self._verify_key_free()
        at_s = round(time.monotonic() - self.t0, 3)
        detail = ("新连接 pg_try_advisory_lock 成功：任务号已空闲，两种锁都没有残留"
                  if free else
                  "新连接仍拿不到锁：任务号仍被占用（可能有外部会话持锁）"
                  if free is False else
                  "验证连接失败，未能确认任务号是否空闲")
        self.cleanup = {"verified": free, "at_s": at_s, "at": _now_iso(),
                        "detail": detail}
        self._log("SYS", "cleanup_verify", verified=free, detail=detail)
        self._log("SYS", "end", detail=reason)

    # ------------------------------------------------------------------ 快照

    def _waiter_view(self, waiter):
        if waiter is None:
            return None
        return {
            "attempt": waiter["attempt"],
            "pid": waiter["pid"],
            "status": waiter["status"],
            "acquired": waiter["acquired"],
            "wait_s": waiter["wait_s"],
            "error": waiter["error"],
            "note": waiter["note"],
            "blockers": list(waiter["blockers"]),
            "started_t": waiter["started_t"],
            "elapsed_s": (round(time.monotonic() - waiter["t0"], 3)
                          if waiter["status"] == "waiting" else waiter["wait_s"]),
        }

    def _note_forced_release(self, target, at_s):
        """pg_locks 显示锁已不在而本地还记着持锁：多半是连接被断开/进程退出。"""
        reason = ("pg_locks 中锁已不存在：连接被断开或进程退出，"
                  "PostgreSQL 已释放该会话的锁")
        if target == "tx":
            with self._lock:
                if self.tx_status != "open":
                    return
                self.tx_status = "lost"
                self.tx_release = {"at_s": at_s, "at": _now_iso(), "reason": reason}
            self._log("TX", "lock_lost", pid=self.tx_pid, at_s=at_s, verified=True,
                      detail=reason)
        else:
            with self._lock:
                if self.session_phase != "held":
                    return
                self.session_phase = "lost"
                self.session_held = False
                self.session_release = {"at_s": at_s, "at": _now_iso(), "reason": reason}
            self._log("SESSION", "lock_lost", pid=self.sess_pid, at_s=at_s, verified=True,
                      detail=reason)

    def snapshot(self):
        with self._lock:
            ended = self.ended
            waiter = self.waiter
        if not ended:
            try:
                self._observe_waiting(waiter)
            except Exception:
                pass

        # 以 pg_locks 的服务器视角为准（控制连接已关闭时退回本地状态）
        with self._lock:
            tx_pid = self.tx_pid
            sess_pid = self.sess_pid
            tx_status = self.tx_status
            session_phase = self.session_phase
            session_held = self.session_held
        tx_held = tx_status == "open"
        sess_held = session_held
        sess_waiting_on = []
        waiter_blockers = []
        if not ended:
            rows = self._advisory_rows(tx_pid)
            if rows is not None:
                tx_held = any(rows)
                if tx_status == "open" and not tx_held:
                    self._note_forced_release("tx", round(time.monotonic() - self.t0, 3))
                    with self._lock:
                        tx_status = self.tx_status
            rows = self._advisory_rows(sess_pid)
            if rows is not None:
                sess_held = any(rows)
                if session_phase == "held" and not sess_held:
                    self._note_forced_release("session", round(time.monotonic() - self.t0, 3))
                    with self._lock:
                        session_phase = self.session_phase
            if not sess_held and session_phase in ("connecting", "waiting"):
                sess_waiting_on = self._blockers(sess_pid)
            with self._lock:
                waiter_view = self._waiter_view(waiter)
            if waiter_view and waiter_view["status"] == "waiting":
                waiter_blockers = self._blockers(waiter_view["pid"])
                waiter_view["blockers"] = waiter_blockers

        with self._lock:
            waiter_view = self._waiter_view(waiter)
            tx_pid = self.tx_pid
            sess_pid = self.sess_pid
            tx_status = self.tx_status
            session_phase = self.session_phase
            session_held = self.session_held
            tx_release = dict(self.tx_release)
            session_release = dict(self.session_release)
            tx_txn = _txn_label(self.tx) if self.tx is not None else None
            sess_txn = _txn_label(self.sess) if self.sess is not None else None
            cleanup = dict(self.cleanup) if self.cleanup else None
            error = self.error
            end_reason = self.end_reason

        with self._event_lock:
            events = list(self.events)

        return {
            "drill_id": self.drill_id,
            "state": "ended" if ended else "running",
            "key": self.key,
            "wait_timeout_s": self.wait_timeout_s,
            "started_at": self.started_at,
            "duration_s": round(time.monotonic() - self.t0, 3),
            "error": error,
            "end_reason": end_reason,
            "connections": {
                "tx": {
                    "pid": tx_pid,
                    "transaction": tx_txn,
                    "lock_held": tx_held,
                    "status": tx_status,
                },
                "session": {
                    "pid": sess_pid,
                    "transaction": sess_txn,
                    "lock_held": sess_held,
                    "status": session_phase,
                    "waiting_on": sess_waiting_on,
                },
                "waiter": waiter_view,
            },
            "locks": {
                "transaction": {"held": tx_held, **tx_release},
                "session": {"held": sess_held, **session_release},
            },
            "cleanup": cleanup,
            "events": events,
        }


class DrillManager:
    """进程内唯一的演练管理：同一时刻只允许一轮。"""

    def __init__(self):
        self._lock = threading.RLock()
        self.current = None

    def start(self, conninfo, key, wait_timeout_s):
        try:
            key = int(key)
        except (TypeError, ValueError):
            raise DrillError("任务号必须是整数")
        if not (INT8_MIN <= key <= INT8_MAX):
            raise DrillError("任务号必须是 64 位整数")
        try:
            wait_timeout_s = float(wait_timeout_s)
        except (TypeError, ValueError):
            raise DrillError("申请时限必须是数字")
        if not (MIN_WAIT_S <= wait_timeout_s <= MAX_WAIT_S):
            raise DrillError(f"申请时限需在 {MIN_WAIT_S:g}–{MAX_WAIT_S:g} 秒之间")
        with self._lock:
            old = self.current
            self.current = None
            if old is not None:
                try:
                    old.end("开始新的试跑，先结束上一轮")
                except Exception:
                    pass
            drill = AdvisoryDrill(conninfo, key, wait_timeout_s)
            try:
                drill.start()
            except Exception:
                self.current = None
                raise
            self.current = drill
            return drill.snapshot()

    def action(self, drill_id, action):
        with self._lock:
            drill = self.current
            if drill is None or drill.drill_id != drill_id:
                raise DrillError("试跑不存在或已被新一轮替换，请重新开始")
            if action == "rollback_tx":
                drill.rollback_tx()
            elif action == "commit_tx":
                drill.commit_tx()
            elif action == "release_session":
                drill.release_session()
            elif action == "retry_waiter":
                drill.retry_waiter()
            elif action == "end":
                drill.end("页面结束试跑")
            else:
                raise DrillError(f"未知操作：{action}")
            return drill.snapshot()

    def state(self, drill_id=None):
        with self._lock:
            drill = self.current
            if drill is None:
                return {"drill": None}
            if drill_id and drill_id != drill.drill_id:
                return {"drill": None, "stale": True}
            return {"drill": drill.snapshot()}

    def shutdown(self):
        with self._lock:
            if self.current is not None:
                try:
                    self.current.end("进程退出，清理试跑连接")
                except Exception:
                    pass