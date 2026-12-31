"""Устойчивость покрытия. Только фиксированные синтетические входы."""

import argparse
import json
from collections import Counter, defaultdict
from fractions import Fraction
from itertools import combinations
from pathlib import Path
from random import Random
from statistics import median

from bridge import check_panel
from cover import exact, fit, greedy
from experiment import project, sample, summarize


def pools(data, limit=2048):
    """Наблюдения ⊆ с парами ⊆ все непустые пересечения."""
    observed = sorted(set(data.values()), key=sorted)
    if not observed or not all(observed) or len(observed) > limit:
        raise ValueError("Пустой вход или превышен предел кандидатов")
    shared = set(observed)
    for a, b in combinations(observed, 2):
        if a & b:
            shared.add(a & b)
        if len(shared) > limit:
            raise ValueError("Слишком много пересечений")
    pairs = observed + sorted(shared - set(observed), key=sorted)
    # После i-го набора собраны пересечения всех непустых подсемейств префикса.
    closure = set()
    for a in observed:
        closure.update([a & b for b in closure if a & b])
        closure.add(a)
        if len(closure) > limit:
            raise ValueError("Превышен предел замыкания")
    return dict(
        observed=observed,
        pairs=pairs,
        closure=pairs + sorted(closure - shared, key=sorted),
    )


def prune(masks, target):
    chosen = list(greedy(masks, target))
    for i in reversed(chosen.copy()):
        union = 0
        for j in chosen:
            if i != j:
                union |= masks[j]
        if union.bit_count() >= target:
            chosen.remove(i)
    return tuple(chosen)


def compare(a, b):
    """Группы могут пересекаться. Индексы профилей между запусками несопоставимы."""
    common = sorted(a.keys() & b.keys())

    def edges(matches):
        groups = defaultdict(list)
        for key in common:
            for index in matches[key]["within"]:
                groups[index].append(key)
        return {pair for group in groups.values() for pair in combinations(group, 2)}

    x, y = edges(a), edges(b)
    before, after = [{k for k in common if m[k]["within"]} for m in (a, b)]
    return dict(
        shared=len(common),
        retained=len(before & after),
        lost=len(before - after),
        gained=len(after - before),
        pairs=[len(x & y), len(x | y)],
    )


def paired(f, j, threshold):
    if (f >= threshold) != (j >= threshold / (2 - threshold)):
        raise ValueError("Расхождение покрытий")
    return f >= threshold


def score_matrix(data, profiles):
    matrix = {}
    for name, offer in data.items():
        column = []
        for p in profiles:
            f, extra, missing = fit(p, offer, "F1")
            j = fit(p, offer, "Jaccard")[0]
            column.append((f, extra, missing, j))
        matrix[name] = column
    return matrix


def masks_for(matrix, threshold):
    decisions = {}
    masks = [0] * len(next(iter(matrix.values())))
    for bit, column in enumerate(matrix.values()):
        for i, (f, _, _, j) in enumerate(column):
            key = (f.numerator, f.denominator, j.numerator, j.denominator)
            if key not in decisions:
                decisions[key] = paired(f, j, threshold)
            if decisions[key]:
                masks[i] |= 1 << bit
    return masks


def solve(matrix, masks, threshold, target, *, small):
    if not 1 <= target <= len(matrix) or (small and len(matrix) > 12):
        raise ValueError("Недопустимая цель или слишком большой точный поиск")
    j_min = threshold / (2 - threshold)
    capacity = max(map(int.bit_count, masks), default=0)
    if not capacity:
        raise ValueError("Нет допустимых соответствий")
    results = []
    for algorithm in (exact, greedy, prune) if small else (greedy, prune):
        selected = algorithm(masks, target)
        stats = summarize(
            {k: {i: col[i][:3] for i in selected} for k, col in matrix.items()},
            selected,
            threshold,
        )
        matches = stats["matches"]
        for key, m in matches.items():
            m["j"] = matrix[key][m["best"]][3]
        results.append(
            dict(
                method=algorithm.__name__,
                optimal=algorithm is exact,
                f1=threshold,
                jaccard=j_min,
                target=target,
                lower=(target + capacity - 1) // capacity,
                histogram=dict(Counter(str(m["fit"]) for m in matches.values())),
                **stats,
            )
        )
    return results


def control():
    # Два явно взаимоисключающих режима в отдельной синтетической проверке.
    data = {"A": frozenset("abcdA"), "B": frozenset("abcdB")}

    def minimum(group):
        matrix = score_matrix(group, pools(group)["closure"])
        threshold = Fraction(4, 5)
        return solve(
            matrix, masks_for(matrix, threshold), threshold, len(group), small=True
        )[0]["count"]

    return dict(
        unguarded=minimum(data), guarded=sum(minimum({k: v}) for k, v in data.items())
    )


def large_inputs(kind):
    rng = Random(15 if kind == "vacancy" else 16)
    base, detail, drift = {}, {}, {}
    for i in range(126):
        group = i // 21
        name = f"{kind}-{i:03}"
        core = {"common", "stack", f"family-{group}", f"group-{group // 2}"}
        width = 3 if kind == "vacancy" else 2
        extra = rng.sample(range(6), width)
        atoms = core | {f"x{j}" for j in extra}
        base[name] = frozenset(atoms)
        detail[name] = base[name] | {f"stack.d{j}" for j in range(i % 3)}
        if i % 11:
            drift[name] = (
                base[name] if i % 7 else (base[name] - {f"x{extra[0]}"}) | {"new"}
            )
    frequent = dict(base)
    for i in range(42):
        frequent[f"{kind}-repeat-{i}"] = base[f"{kind}-{i % 21:03}"]
    return dict(base=base, detail=detail, frequency=frequent, drift=drift)


def series(panel, kind, variants, excluded):
    reference = {}
    for variant, data in variants.items():
        spaces = pools(data)
        rows = []
        # Индексы двух меньших пространств — префиксы полного списка.
        matrix = score_matrix(data, spaces["closure"])
        for threshold in map(Fraction, ("0.6", "0.8", "0.9", "1")):
            masks = masks_for(matrix, threshold)
            for name, profiles in spaces.items():
                for percent in (75, 100):
                    target = (len(data) * percent + 99) // 100
                    for row in solve(
                        matrix,
                        masks[: len(profiles)],
                        threshold,
                        target,
                        small=panel != "large",
                    ):
                        key = name, threshold, percent, row["method"]
                        if variant == "base":
                            reference[key] = row["matches"]
                        else:
                            row["change"] = compare(reference[key], row["matches"])
                        rows.append(dict(space=name, percent=percent, **row))
        yield dict(
            panel=panel,
            kind=kind,
            variant=variant,
            data={k: sorted(v) for k, v in data.items()},
            excluded=excluded,
            profiles={k: list(map(sorted, v)) for k, v in spaces.items()},
            rows=rows,
        )


def run():
    bridge = check_panel()
    current = bridge["states"][0]
    results = []
    for kind in ("vacancy", "project"):
        inputs = [item for item in sample() if item.kind == kind]
        variants = {}
        excluded = {}
        for level in ("base", "detail"):
            variants[level] = {}
            for item in inputs:
                profile, reasons = project(item, level)
                if reasons:
                    excluded[item.id] = reasons
                else:
                    variants[level][item.id] = profile
        results.extend(series("baseline", kind, variants, excluded))
        accepted = {
            level: {k: frozenset(v) for k, v in current[level][kind].items()}
            for level in ("base", "detail")
        }
        rejected = {
            o["id"]: current["excluded"][o["id"]]
            for o in current["projection"]
            if o["kind"] == kind and o["id"] in current["excluded"]
        }
        results.extend(series("g03", kind, accepted, rejected))
        results.extend(series("large", kind, large_inputs(kind), {}))
    return dict(bridge=bridge, control=control(), series=results)


def markdown(report):
    lines = [
        "# G-04. Устойчивость покрытия на синтетике",
        "",
        "[Методика и выводы](README.md) · [Исходный эксперимент](results.md)",
        "",
        "В каждой тройке указаны наблюдаемые наборы, затем с попарными пересечениями,",
        "затем с замыканием. В малых панелях минимум доказан для каждой колонки",
        "отдельно. В large приведены только размеры найденных решений.",
        "Пороги F1 от 0,6 до 1 соответствуют Jaccard 3/7, 2/3, 9/11 и 1.",
        "",
    ]
    for kind, title in (("vacancy", "Вакансии"), ("project", "Проектные заказы")):
        panels = [s for s in report["series"] if s["kind"] == kind]
        lines.extend(
            [
                f"## {title}",
                "",
                "### Число профилей для полного охвата допустимых предложений",
                "",
                "| Панель | Вход | Допуск | Кандидаты | Метод | 0,6 | 0,8 | 0,9 | 1 |",
                "| --- | --- | --- | --- | --- | --- | --- | --- | --- |",
            ]
        )
        for s in panels:
            n = len(s["data"])
            sizes = " / ".join(str(len(p)) for p in s["profiles"].values())
            for method in ("exact", "greedy", "prune"):
                rows = [
                    r
                    for r in s["rows"]
                    if r["percent"] == 100 and r["method"] == method
                ]
                if rows:
                    cells = [
                        " / ".join(str(r["count"]) for r in rows if r["f1"] == t)
                        for t in sorted({r["f1"] for r in rows})
                    ]
                    lines.append(
                        f"| {s['panel']} | {s['variant']} | {n}/{n + len(s['excluded'])} | {sizes} | {method} | "
                        + " | ".join(cells)
                        + " |"
                    )
        lines.extend(
            [
                "",
                "### Наблюдения с попарными пересечениями при F1 ≥ 0,8",
                "",
                "L — нижняя оценка, K — число профилей. Лишние и пропуски суммируются",
                "по всем допущенным. Совпадение F1 дано как минимум, среднее и медиана.",
                "Пары — пересечение и объединение пар в общих группах относительно base,",
                "потери и прирост охвата также считаются только на общих предложениях.",
                "",
                "| Панель | Вход | Метод | Цель | L | K | Охват | Лишние | Пропуски | F1 | Пары | Потери / прирост |",
                "| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |",
            ]
        )
        for s in panels:
            for r in s["rows"]:
                if r["space"] != "pairs" or r["f1"] != Fraction(4, 5):
                    continue
                pairs = delta = "—"
                if change := r.get("change"):
                    x, y = change["pairs"]
                    pairs = f"{x}/{y}" if y else "нет пар"
                    delta = f"{change['lost']} / {change['gained']}"
                mid = median(m["fit"] for m in r["matches"].values())
                lines.append(
                    f"| {s['panel']} | {s['variant']} | {r['method']} | {r['target']} | {r['lower']} | {r['count']} "
                    f"| {r['covered']}/{len(s['data'])} | {r['extra']} | {r['missing']} "
                    f"| {float(r['worst']):.3f} / {float(r['mean']):.3f} / {float(mid):.3f} | {pairs} | {delta} |"
                )
        lines.append("")
    return "\n".join(lines)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    out = parser.parse_args().output
    report = run()
    out.mkdir(parents=True, exist_ok=True)
    data = json.dumps(report, sort_keys=True, ensure_ascii=False, default=str)
    (out / "stability.json").write_text(data + "\n", encoding="utf8", newline="\n")
    (out / "stability.md").write_text(markdown(report), encoding="utf8", newline="\n")


if __name__ == "__main__":
    main()
