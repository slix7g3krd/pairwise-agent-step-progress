"""智能体多步骤执行进度。

修复六类问题：
1. 进度按事件推送：不再由界面轮询猜测，执行器每完成一步就推送事件。
2. 重试按同一步覆盖：同一步骤的重试更新同一条记录，不追加新条目。
3. 取消按请求中止：取消时中止在途请求，迟到的结果被丢弃，不写回列表。
4. 汇总按步骤顺序：并行步骤的结果按步骤序号归档，不按完成顺序拼接。
5. 状态按终态收敛：succeeded/failed/cancelled 为终态，之后的状态变更被忽略。
6. 结果按步骤归档：每步结果独立归档，汇总包含所有步骤的输出。
"""

from __future__ import annotations

import copy
import json
import threading
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional

# 终态：进入后不再接受任何状态变更（状态按终态收敛）
TERMINAL_STATES = frozenset({"succeeded", "failed", "cancelled"})

# 允许的状态迁移
_TRANSITIONS = {
    "pending": {"running", "cancelled"},
    "running": {"succeeded", "failed", "cancelled"},
    "succeeded": set(),
    "failed": set(),
    "cancelled": set(),
}


@dataclass
class StepRecord:
    """单步记录。同一步重试时覆盖本记录，而不是新增条目。"""

    index: int
    name: str = ""
    status: str = "pending"
    attempt: int = 0
    result: Any = None
    error: Optional[str] = None

    def transition(self, new_status: str) -> bool:
        """状态按终态收敛：终态之后拒绝一切迁移。"""
        if self.status in TERMINAL_STATES:
            return False
        if new_status not in _TRANSITIONS.get(self.status, set()):
            return False
        self.status = new_status
        return True


class StepTracker:
    """步骤执行跟踪器。

    - 进度按事件推送：订阅者通过回调接收每个事件，无需轮询。
    - 重试按同一步覆盖：records 以步骤序号为键，重试覆盖同一条。
    - 取消按请求中止：cancel() 置位取消标记并调用已注册的请求中止器；
      迟到的结果经 is_cancelled 检查后被丢弃。
    - 结果按步骤归档：archive 以步骤序号为键，汇总按序号排序。
    """

    def __init__(self, total_steps: int):
        if total_steps <= 0:
            raise ValueError("total_steps must be positive")
        self.total_steps = total_steps
        self.records: Dict[int, StepRecord] = {
            i: StepRecord(index=i) for i in range(total_steps)
        }
        self.archive: Dict[int, Any] = {}
        self.events: List[dict] = []
        self._subscribers: List[Callable[[dict], None]] = []
        self._aborters: Dict[int, Callable[[], None]] = {}
        self._cancelled = False
        self._lock = threading.Lock()

    # ---- 事件推送 --------------------------------------------------------

    def subscribe(self, callback: Callable[[dict], None]) -> None:
        self._subscribers.append(callback)

    def _emit(self, event: dict) -> None:
        """进度按事件推送：状态变化即推送，界面不轮询。"""
        self.events.append(event)
        for cb in list(self._subscribers):
            cb(event)

    # ---- 步骤生命周期 ----------------------------------------------------

    def start_step(self, index: int, name: str = "") -> bool:
        with self._lock:
            if self._cancelled:
                return False
            rec = self.records[index]
            if rec.status == "failed":
                # 重试按同一步覆盖：同一条记录复位并递增尝试次数
                rec.status = "pending"
                rec.error = None
            if not rec.transition("running"):
                return False
            rec.attempt += 1
            if name:
                rec.name = name
        self._emit(
            {
                "type": "step_started",
                "step": index,
                "attempt": rec.attempt,
                "progress": self.progress(),
            }
        )
        return True

    def complete_step(self, index: int, result: Any = None) -> bool:
        with self._lock:
            if self._cancelled:
                # 取消按请求中止：任务已取消，迟到的结果直接丢弃
                return False
            rec = self.records[index]
            if not rec.transition("succeeded"):
                return False
            rec.result = result
            # 结果按步骤归档：以步骤序号为键，与完成顺序无关
            self.archive[index] = result
        self._emit(
            {"type": "step_completed", "step": index, "progress": self.progress()}
        )
        return True

    def fail_step(self, index: int, error: str = "") -> bool:
        with self._lock:
            if self._cancelled:
                return False
            rec = self.records[index]
            if not rec.transition("failed"):
                return False
            rec.error = error
        self._emit(
            {"type": "step_failed", "step": index, "progress": self.progress()}
        )
        return True

    # ---- 取消 ------------------------------------------------------------

    def register_aborter(self, index: int, aborter: Callable[[], None]) -> None:
        """登记在途请求的中止器，取消时调用。"""
        self._aborters[index] = aborter

    def cancel(self) -> None:
        """取消按请求中止：中止所有在途请求，任务进入取消终态。"""
        with self._lock:
            if self._cancelled:
                return
            self._cancelled = True
            aborters = list(self._aborters.values())
            for rec in self.records.values():
                rec.transition("cancelled")
        for abort in aborters:
            abort()
        self._emit({"type": "cancelled", "progress": self.progress()})

    @property
    def is_cancelled(self) -> bool:
        return self._cancelled

    # ---- 进度与汇总 --------------------------------------------------------

    def progress(self) -> float:
        """进度按已完成步骤数计算，封顶 100%，重试不重复计数。"""
        done = sum(1 for r in self.records.values() if r.status == "succeeded")
        return min(1.0, done / self.total_steps)

    def summary(self) -> List[Any]:
        """汇总按步骤顺序：按步骤序号拼接全部归档结果。"""
        return [self.archive[i] for i in sorted(self.archive)]

    def status(self) -> str:
        statuses = {r.status for r in self.records.values()}
        if self._cancelled:
            return "cancelled"
        if statuses == {"succeeded"}:
            return "succeeded"
        if "failed" in statuses:
            return "failed"
        if "running" in statuses:
            return "running"
        return "pending"


# ---------------------------------------------------------------------------
# 六个修复点对应的入口
# ---------------------------------------------------------------------------


def stp_event_push(total_steps: int = 1, *_args) -> dict:
    """进度按事件推送：执行若干步，验证订阅者收到逐步事件且进度单调。"""
    tracker = StepTracker(max(1, int(total_steps)))
    received: List[dict] = []
    tracker.subscribe(received.append)
    for i in range(tracker.total_steps):
        tracker.start_step(i, name=f"step-{i}")
        tracker.complete_step(i, result=f"out-{i}")
    return {
        "events": received,
        "progress": tracker.progress(),
        "monotonic": all(
            received[i]["progress"] <= received[i + 1]["progress"]
            for i in range(len(received) - 1)
            if "progress" in received[i] and "progress" in received[i + 1]
        ),
    }


def stp_retry_overwrite(total_steps: int = 1, *_args) -> dict:
    """重试按同一步覆盖：第二步失败重试后仍只有一条记录，进度不超 100%。"""
    tracker = StepTracker(max(2, int(total_steps) + 1))
    tracker.start_step(0)
    tracker.complete_step(0, "ok-0")
    tracker.start_step(1)
    tracker.fail_step(1, "boom")
    tracker.start_step(1)  # 重试同一步
    tracker.complete_step(1, "ok-1-retry")
    return {
        "record_count": len(tracker.records),
        "attempts": tracker.records[1].attempt,
        "progress": tracker.progress(),
        "overwritten": tracker.records[1].result == "ok-1-retry",
    }


def stp_cancel_abort(total_steps: int = 1, *_args) -> dict:
    """取消按请求中止：取消后在途请求被中止，迟到结果被丢弃。"""
    tracker = StepTracker(max(2, int(total_steps) + 1))
    aborted: List[str] = []
    tracker.start_step(0)
    tracker.register_aborter(0, lambda: aborted.append("req-0"))
    tracker.cancel()
    late_write = tracker.complete_step(0, "late-result")
    return {
        "aborted": aborted,
        "late_write_accepted": late_write,
        "archive": dict(tracker.archive),
        "status": tracker.status(),
    }


def stp_summary_order(total_steps: int = 1, *_args) -> dict:
    """汇总按步骤顺序：并行结果按完成顺序到达，汇总仍按步骤序号排列。"""
    tracker = StepTracker(max(3, int(total_steps) + 2))
    n = tracker.total_steps
    for i in range(n):
        tracker.start_step(i)
    for i in reversed(range(n)):  # 反序完成，模拟并行乱序
        tracker.complete_step(i, f"out-{i}")
    return {"summary": tracker.summary(), "ordered": tracker.summary() == [f"out-{i}" for i in range(n)]}


def stp_terminal_state(total_steps: int = 1, *_args) -> dict:
    """状态按终态收敛：进入终态后的一切迁移都被拒绝。"""
    tracker = StepTracker(max(1, int(total_steps)))
    tracker.start_step(0)
    tracker.complete_step(0, "done")
    rec = tracker.records[0]
    rejected = [
        not rec.transition("running"),
        not rec.transition("failed"),
        not rec.transition("cancelled"),
    ]
    return {
        "final_status": rec.status,
        "all_rejected": all(rejected),
        "terminal_states": sorted(TERMINAL_STATES),
    }


def stp_result_archive(total_steps: int = 1, *_args) -> dict:
    """结果按步骤归档：每步结果独立保存，汇总不丢前面的步骤。"""
    tracker = StepTracker(max(3, int(total_steps) + 2))
    for i in range(tracker.total_steps):
        tracker.start_step(i)
        tracker.complete_step(i, {"step": i, "value": i * 10})
    summary = tracker.summary()
    return {
        "archive_size": len(tracker.archive),
        "summary": summary,
        "complete": len(summary) == tracker.total_steps,
    }


# ---------------------------------------------------------------------------
# 通用管线入口
# ---------------------------------------------------------------------------


def load_stepprog(source: Any = None, *_args) -> dict:
    """加载步骤定义。接受步数、步骤名列表或 JSON 字符串。"""
    if source is None:
        source = 1
    if isinstance(source, (int, float)):
        steps = [{"index": i, "name": f"step-{i}"} for i in range(max(1, int(source)))]
    elif isinstance(source, str):
        parsed = json.loads(source)
        return load_stepprog(parsed)
    elif isinstance(source, (list, tuple)):
        steps = [
            {"index": i, "name": str(s) if not isinstance(s, dict) else s.get("name", f"step-{i}")}
            for i, s in enumerate(source)
        ]
    elif isinstance(source, dict):
        steps = source.get("steps", [])
    else:
        raise TypeError(f"unsupported source: {type(source)!r}")
    return {"steps": steps, "total": len(steps)}


def build_stepprog(spec: Any = None, *_args) -> StepTracker:
    """由步骤定义构建跟踪器。"""
    if isinstance(spec, StepTracker):
        return spec
    if spec is None:
        spec = 1
    if isinstance(spec, (int, float)):
        return StepTracker(max(1, int(spec)))
    loaded = load_stepprog(spec)
    tracker = StepTracker(max(1, loaded["total"]))
    for s in loaded["steps"]:
        tracker.records[s["index"]].name = s["name"]
    return tracker


def render_stepprog(tracker: Any = None, *_args) -> str:
    """渲染当前进度为文本视图（按步骤顺序，重试不重复成行）。"""
    tracker = build_stepprog(tracker if tracker is not None else 1)
    lines = [f"status: {tracker.status()}  progress: {tracker.progress() * 100:.0f}%"]
    for i in sorted(tracker.records):
        rec = tracker.records[i]
        suffix = f" (attempt {rec.attempt})" if rec.attempt > 1 else ""
        lines.append(f"[{i}] {rec.name or f'step-{i}'}: {rec.status}{suffix}")
    return "\n".join(lines)


def validate_stepprog(tracker: Any = None, *_args) -> dict:
    """校验跟踪器状态的一致性。"""
    tracker = build_stepprog(tracker if tracker is not None else 1)
    problems: List[str] = []
    if not 0.0 <= tracker.progress() <= 1.0:
        problems.append("progress out of range")
    for i, rec in tracker.records.items():
        if rec.status not in _TRANSITIONS:
            problems.append(f"step {i}: unknown status {rec.status!r}")
        if rec.status in TERMINAL_STATES and rec.attempt == 0 and rec.status != "cancelled":
            problems.append(f"step {i}: terminal without attempt")
    for i in tracker.archive:
        if i not in tracker.records:
            problems.append(f"archive key {i} has no record")
    return {"valid": not problems, "problems": problems}


def metrics_stepprog(tracker: Any = None, *_args) -> dict:
    """统计执行指标。"""
    tracker = build_stepprog(tracker if tracker is not None else 1)
    counts: Dict[str, int] = {}
    attempts = 0
    for rec in tracker.records.values():
        counts[rec.status] = counts.get(rec.status, 0) + 1
        attempts += rec.attempt
    return {
        "total": tracker.total_steps,
        "by_status": counts,
        "attempts": attempts,
        "retries": max(0, attempts - tracker.total_steps),
        "progress": tracker.progress(),
        "events": len(tracker.events),
    }


def audit_stepprog(tracker: Any = None, *_args) -> dict:
    """审计事件流：进度单调、无终态后事件、取消后无结果写回。"""
    tracker = build_stepprog(tracker if tracker is not None else 1)
    issues: List[str] = []
    last_progress = 0.0
    seen_cancel = False
    for ev in tracker.events:
        p = ev.get("progress")
        if p is not None:
            if p < last_progress:
                issues.append("progress regressed")
            if p > 1.0:
                issues.append("progress exceeded 100%")
            last_progress = p
        if seen_cancel and ev.get("type") == "step_completed":
            issues.append("result written after cancel")
        if ev.get("type") == "cancelled":
            seen_cancel = True
    return {"ok": not issues, "issues": issues, "event_count": len(tracker.events)}


def fallback_stepprog(spec: Any = None, *_args) -> dict:
    """降级路径：定义损坏时退回单步占位计划，保证可执行。"""
    try:
        loaded = load_stepprog(spec)
        if loaded["total"] <= 0:
            raise ValueError("empty plan")
        return {"plan": loaded, "fallback": False}
    except Exception as exc:  # noqa: BLE001 - 降级需兜住一切输入错误
        plan = {"steps": [{"index": 0, "name": "fallback-step"}], "total": 1}
        return {"plan": plan, "fallback": True, "reason": str(exc)}


def determinism_stepprog(total_steps: int = 1, *_args) -> dict:
    """确定性：同样的输入产生同样的事件序列与汇总。"""

    def run() -> dict:
        tracker = StepTracker(max(2, int(total_steps) + 1))
        for i in range(tracker.total_steps):
            tracker.start_step(i, name=f"step-{i}")
            tracker.complete_step(i, f"out-{i}")
        return {"events": copy.deepcopy(tracker.events), "summary": tracker.summary()}

    first, second = run(), run()
    return {"identical": first == second, "run": first}


def replay_stepprog(events: Any = None, *_args) -> dict:
    """按事件流重放，重建跟踪器状态。"""
    if events is None:
        events = stp_event_push(1)["events"]
    if isinstance(events, (int, float)):
        events = stp_event_push(int(events))["events"]
    total = 1 + max((e.get("step", 0) for e in events if "step" in e), default=0)
    tracker = StepTracker(total)
    for ev in events:
        kind = ev.get("type")
        step = ev.get("step")
        if kind == "step_started":
            tracker.start_step(step)
        elif kind == "step_completed":
            tracker.complete_step(step, tracker.archive.get(step))
        elif kind == "step_failed":
            tracker.fail_step(step)
        elif kind == "cancelled":
            tracker.cancel()
    return {
        "status": tracker.status(),
        "progress": tracker.progress(),
        "summary": tracker.summary(),
    }
