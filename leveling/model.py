"""纯领域计算：整数校验、闭区间、机械限位与高度差约束的安全性判定。

安全性判定的核心思想
====================

调度台并不能确切知道现场站此刻停在哪里，只知道它可能落在某个闭区间内。
对一对受约束的支点 (a, b)，只要 a、b 各自在可能的区间 [la, ha]、[lb, hb]
内任意取值，高度差的最大绝对值就是

    max(|la - hb|, |lb - ha|)

若这个最大值不超过限值 L，那么无论两台现场站以什么顺序、是否同时移动，
高度差都不会超过 L。因此所有可能的瞬时状态都被覆盖，签发许可时只需做
区间到区间的检查，不需要知道具体高度，也不需要等无关站回复。
"""

from .errors import ApiError


def require_int(value, name):
    if isinstance(value, bool) or not isinstance(value, int):
        raise ApiError(400, "invalid_integer", f"{name} 必须是整数")
    return value


def require_str(value, name, allow_empty=False):
    if not isinstance(value, str):
        raise ApiError(400, "invalid_string", f"{name} 必须是字符串")
    if not allow_empty and not value:
        raise ApiError(400, "invalid_string", f"{name} 不能为空")
    return value


def require_interval(lo, hi, name="interval"):
    lo = require_int(lo, f"{name}.lo")
    hi = require_int(hi, f"{name}.hi")
    if lo > hi:
        raise ApiError(400, "invalid_interval", f"{name} 的下界不能大于上界")
    return lo, hi


def worst_distance(interval_a, interval_b):
    """两个闭区间内任意两点高度差绝对值的最大可能值。"""
    la, ha = interval_a
    lb, hb = interval_b
    return max(abs(la - hb), abs(lb - ha))


def canonical_pair(a, b):
    return (a, b) if a <= b else (b, a)


def intervals_summary(intervals):
    return {name: [lo, hi] for name, (lo, hi) in intervals.items()}
