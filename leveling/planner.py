"""调姿作业的纯函数规划器：在整数高度的联合状态空间里找动作数最少的安全路径。

输入全部是普通数据（字典/列表/元组），不接触数据库与 HTTP，便于单测。

状态
====

一个状态是各参与支点高度组成的元组，顺序固定。每个动作只改变其中一个参与点，
变化量 d 满足 ``1 <= |d| <= 该点上限 max_step``，且落点在机械限位内。

安全性
======

规划在开工时刻一次性完成，之后机械限位与差高限制被冻结。未参与支点在整个作业
期间只能在各自既有的许可占用区间（开工时快照）内活动，区间只会因缩短/结束而
变小，因此按开工快照判定安全，就覆盖了它们“任意时刻可能到达的任意高度”。

对每个候选状态检查：

1. 参与点之间有直接差高限制 (a, b, L)：两点此刻都是确定高度，要求 |h_a-h_b| <= L；
2. 参与点 p 与未参与点 o 之间有直接差高限制 (p, o, L)：o 可能落在冻结区间
   [ol, oh] 内任意高度，要求最坏差高 ``max(|h_p-oh|, |ol-h_p|) <= L``；
3. 机械限位由邻域生成时的裁剪保证。

两点都未参与的约束与本作业无关：它们的占用区间在既有许可体系下本来就满足约束。

BFS 按“参与点顺序、变化量从小到大”的固定次序扩展，因此同样短的方案有确定的
任选结果。状态空间规模（各参与点机械区间整数高度组合数）由调用方保证不超过
十万，本模块只负责在其中搜索。
"""

from collections import deque


class NoSafePath(Exception):
    """不存在满足全部边界的安全路径。"""

    def __init__(self, reason, message, details=None):
        super().__init__(message)
        self.reason = reason
        self.message = message
        self.details = details or {}


def _participant_constraints(order, constraints):
    """拆成“参与点-参与点”和“参与点-未参与点”两类约束。"""
    index = {code: i for i, code in enumerate(order)}
    between, outgoing = [], []
    for a, b, limit in constraints:
        if a in index and b in index:
            ia, ib = index[a], index[b]
            if ia > ib:
                ia, ib = ib, ia
            between.append((ia, ib, limit, a, b))
        elif a in index:
            outgoing.append((index[a], b, limit))
        elif b in index:
            outgoing.append((index[b], a, limit))
    return between, outgoing


def _make_safe(order, machines, others, constraints):
    between, outgoing = _participant_constraints(order, constraints)

    def safe(state):
        for ia, ib, limit, a, b in between:
            if abs(state[ia] - state[ib]) > limit:
                return False, {
                    "kind": "participant_pair",
                    "supports": [a, b],
                    "max_diff": limit,
                    "actual_diff": abs(state[ia] - state[ib]),
                    "heights": {a: state[ia], b: state[ib]},
                }
        for i, other, limit in outgoing:
            ol, oh = others[other]
            h = state[i]
            worst = max(abs(h - oh), abs(ol - h))
            if worst > limit:
                return False, {
                    "kind": "participant_other",
                    "supports": [order[i], other],
                    "max_diff": limit,
                    "worst_possible_diff": worst,
                    "other_interval": [ol, oh],
                    "participant_h": h,
                }
        return True, None

    return safe


def plan_actions(order, machines, start, goal, max_steps, others, constraints):
    """返回最短安全动作序列；无路径时抛 :class:`NoSafePath`。

    参数
    ----
    order: 参与支点代码的固定顺序，如 ``["A", "B"]``
    machines: ``{code: (machine_lo, machine_hi)}``
    start: 开工高度元组，顺序同 order
    goal: 目标高度元组，顺序同 order
    max_steps: ``{code: 单次最大变化量}``
    others: 未参与支点开工时刻的占用区间 ``{code: (lo, hi)}``
    constraints: ``[(a, b, max_diff), ...]``
    """
    n = len(order)
    if not order:
        raise NoSafePath("empty_participants", "至少需要一个参与支点")
    if len(set(order)) != n:
        raise NoSafePath("duplicate_participants", "参与支点重复")
    if not (len(start) == len(goal) == n):
        raise NoSafePath("bad_state", "开工/目标高度与参与支点数量不一致")
    caps = []
    for i, code in enumerate(order):
        lo, hi = machines[code]
        if not (lo <= start[i] <= hi) or not (lo <= goal[i] <= hi):
            raise NoSafePath(
                "outside_machine_range",
                f"支点 {code} 的开工或目标高度超出机械限位",
                {"support": code, "machine": [lo, hi],
                 "start_h": start[i], "target_h": goal[i]},
            )
        cap = max_steps[code]
        if not isinstance(cap, int) or cap <= 0:
            raise NoSafePath("bad_max_step", f"支点 {code} 的单次最大变化量必须为正整数")
        caps.append(cap)

    safe = _make_safe(order, machines, others, constraints)
    ok, bad = safe(start)
    if not ok:
        raise NoSafePath("start_not_safe", "开工姿态本身不满足安全边界", bad)
    ok, bad = safe(goal)
    if not ok:
        raise NoSafePath("target_not_safe", "目标姿态不满足机械限位或差高限制", bad)
    if start == goal:
        return []

    # parent[state] = (上一个状态, 动作)
    parent = {start: None}
    queue = deque([start])
    while queue:
        current = queue.popleft()
        if current == goal:
            break
        for i in range(n):
            lo, hi = machines[order[i]]
            cap = caps[i]
            # 固定扩展次序：先降后升、步长从小到大，保证结果确定
            for delta in sorted(range(-cap, cap + 1), key=lambda d: (abs(d), d)):
                if delta == 0:
                    continue
                nh = current[i] + delta
                if not (lo <= nh <= hi):
                    continue
                nxt = current[:i] + (nh,) + current[i + 1:]
                if nxt in parent:
                    continue
                ok, _ = safe(nxt)
                if not ok:
                    continue
                parent[nxt] = (current, {
                    "support": order[i],
                    "from_h": current[i],
                    "to_h": nh,
                    "delta": delta,
                    "max_step": cap,
                })
                queue.append(nxt)

    if goal not in parent:
        raise NoSafePath(
            "unreachable",
            "受机械限位、差高限制与各点单次最大变化量约束，目标姿态不可达",
            {"start": list(start), "goal": list(goal), "supports": list(order)},
        )

    actions = []
    state = goal
    while state != start:
        prev, action = parent[state]
        actions.append(action)
        state = prev
    actions.reverse()
    return actions


def combination_count(order, machines):
    """参与支点机械区间内整数高度的组合数。"""
    total = 1
    for code in order:
        lo, hi = machines[code]
        total *= hi - lo + 1
    return total
