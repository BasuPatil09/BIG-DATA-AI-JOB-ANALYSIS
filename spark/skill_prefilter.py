from __future__ import annotations

import re
from typing import Optional

try:
    from re import _constants as _c, _parser as _p
except ImportError:
    try:
        import sre_constants as _c, sre_parse as _p
    except ImportError:
        _c = _p = None

Literal = tuple[str, bool]
MIN_LITERAL_LEN = 2


def _need(seq, ci: bool) -> Optional[list[Literal]]:
    best: Optional[tuple[int, list[Literal]]] = None
    run: list[str] = []

    def consider(disj: Optional[list[Literal]]) -> None:
        nonlocal best
        if not disj or any(len(t) < MIN_LITERAL_LEN for t, _ in disj):
            return
        score = min(len(t) for t, _ in disj)
        if best is None or score > best[0]:
            best = (score, disj)

    def flush() -> None:
        if run:
            consider([("".join(run), ci)])
            run.clear()

    for op, av in seq:
        if op is _c.LITERAL:
            run.append(chr(av))
            continue
        if op is _c.BRANCH:


            prefix = [(_c.LITERAL, ord(ch)) for ch in run]
            run.clear()
            out: list[Literal] = []
            for branch in av[1]:
                d = _need(prefix + list(branch), ci)
                if d is None:
                    out = []
                    break
                out += d
            consider(out)
            continue
        flush()
        if op is _c.SUBPATTERN:
            _group, add_flags, del_flags, sub = av
            sub_ci = (ci or bool(add_flags & re.IGNORECASE)) and not (del_flags & re.IGNORECASE)
            consider(_need(sub, sub_ci))
        elif op in (_c.MAX_REPEAT, _c.MIN_REPEAT):
            lo, _hi, sub = av
            if lo >= 1:
                consider(_need(sub, ci))

    flush()
    return best[1] if best else None


def required_literals(pattern: str) -> Optional[list[Literal]]:
    if _p is None:
        return None
    try:
        tree = _p.parse(pattern)
        ci = bool(tree.state.flags & re.IGNORECASE)
        found = _need(tree, ci)
    except Exception:
        return None
    if not found:
        return None

    return sorted({(t.lower() if c else t, c) for t, c in found})


def literal_hits(text: str, lower_text: str, lits: list[Literal]) -> bool:
    return any((lt in lower_text) if ci else (lt in text) for lt, ci in lits)

