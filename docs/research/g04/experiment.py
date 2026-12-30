"""Воспроизводимый синтетический эксперимент G-04. Входных файлов нет."""

import argparse
import json
from dataclasses import asdict, dataclass
from fractions import Fraction
from itertools import product
from math import ceil
from pathlib import Path
from random import Random

from cover import candidates, exact, fit, greedy

SEED = 11


@dataclass(frozen=True)
class Offer:
    id: str
    kind: str
    required: tuple
    details: tuple = ()
    optional: tuple = ()


def sample():
    # У V3 и V4 совпадает основа. У P1–P3 общее ядро не встречается отдельно.
    rng = Random(SEED)
    offers = []
    for kind, prefix, stacks in (
        (
            "vacancy",
            "V",
            (
                "C R1 R2",
                "C R1",
                "C R1 R2 R3",
                "C R1 R2 R3",
                "C R1 R5",
                "C R1 R2 R3 R4",
                "C++ R6 R7",
                "C# R6 R8",
            ),
        ),
        (
            "project",
            "P",
            (
                "C R1 R2",
                "C R1 R3",
                "C R1 R4",
                "R6 R7",
                "R6 R7 R8",
                "R6 R7 R9",
            ),
        ),
    ):
        for i, stack in enumerate(stacks, 1):
            # Контролируемая вариация числа уточнений первого требования.
            first, *rest = stack.split()
            details = tuple(
                f"{first}.d{j}" for j in range(1, 1 + int(3 * rng.random()))
            )
            offers.append(Offer(f"{prefix}{i}", kind, (first, *rest), details, ("O1",)))
    return offers + [
        Offer("V9", "vacancy", ("R1", {"or": ["C", "C++"]})),
        Offer("V10", "vacancy", ({"and": ["R1", {"or": ["R2", "R3"]}]},)),
        Offer("V11", "vacancy", ("C", {"unknown": None})),
        Offer("P7", "project", ({"not": "R1"},)),
        Offer("P8", "project", ({"if": ["R2", {"and": ["R3", "R4"]}]},)),
        Offer("P9", "project", (), optional=("R1",)),
    ]


def project(offer, level):
    reasons = []
    for fact in offer.required + offer.details:
        if isinstance(fact, dict) and fact:
            reasons.extend(fact.keys())
        elif not isinstance(fact, str) or not fact.strip():
            reasons.append("unknown")
    if reasons:
        return None, sorted(set(reasons))
    if not offer.required:
        return None, ["empty"]
    facts = offer.required + (offer.details if level == "detail" else ())
    return frozenset(facts), []


def dominates(a, b):
    keys = ("covered", "mean", "worst")
    return (
        a["count"] <= b["count"]
        and all(a[k] >= b[k] for k in keys)
        and (a["count"] < b["count"] or any(a[k] > b[k] for k in keys))
    )


def summarize(scores, selected, threshold):
    matches = {}
    nearest = []
    for name, column in scores.items():
        best = max(sorted(selected), key=lambda i: column[i][0])
        score, extra, missing = column[best]
        nearest.append(score)
        matches[name] = dict(
            best=best,
            fit=score,
            extra=extra,
            missing=missing,
            within=[i for i in selected if column[i][0] >= threshold],
        )
    covered = sum(bool(m["within"]) for m in matches.values())
    return dict(
        selected=selected,
        count=len(selected),
        covered=covered,
        coverage=Fraction(covered, len(scores)),
        matches=matches,
        mean=sum(nearest) / len(nearest),
        worst=min(nearest),
        extra=sum(m["extra"] for m in matches.values()),
        missing=sum(m["missing"] for m in matches.values()),
    )


def evaluate(inputs, kind, level, metric):
    offers, excluded = {}, {}
    for item in inputs:
        if item.kind != kind:
            continue
        if item.id in offers or item.id in excluded:
            raise ValueError(f"Повторный ID предложения {item.id}")
        profile, reasons = project(item, level)
        if profile is None:
            excluded[item.id] = reasons
        else:
            offers[item.id] = profile
    profiles = candidates(list(offers.values()))
    observed = len(set(offers.values()))
    scores = {
        name: [fit(p, facts, metric) for p in profiles]
        for name, facts in offers.items()
    }
    rows = []
    for threshold in map(Fraction, ("0.6", "0.8", "0.9", "1")):
        masks = [
            sum(
                1 << j
                for j, col in enumerate(scores.values())
                if col[i][0] >= threshold
            )
            for i in range(len(profiles))
        ]
        points = []
        for target in sorted({ceil(3 * len(offers) / 4), len(offers)} - {0}):
            observed_min = len(exact(masks[:observed], target))
            for solve in (exact, greedy):
                chosen = solve(masks, target)
                result = summarize(scores, chosen, threshold)
                points.append(
                    dict(
                        threshold=threshold,
                        target=target,
                        method=solve.__name__,
                        optimal=solve is exact,
                        observed_min=observed_min,
                        **result,
                    )
                )
        for point in points:
            point["pareto"] = not any(dominates(other, point) for other in points)
        rows.extend(points)
    return dict(
        kind=kind,
        level=level,
        metric=metric,
        excluded=excluded,
        offers={k: sorted(v) for k, v in offers.items()},
        profiles=[sorted(p) for p in profiles],
        observed=observed,
        rows=rows,
    )


def markdown(series):
    lines = [
        "# G-04. Результаты синтетического эксперимента",
        "",
        "Каждая таблица относится к одному типу предложений, уровню детализации и метрике.",
        "Цель и охват даны в предложениях. Знаменатель охвата исключает перечисленные потери.",
        "Набл. — точный минимум только среди наблюдаемых профилей. Число — результат метода",
        "с добавлением пересечений. Ошибки, минимум и среднее рассчитаны по всем допустимым",
        "предложениям. Парето определено в пределах одного порога и таблицы.",
        "",
    ]
    for s in series:
        kind = {"vacancy": "Вакансии", "project": "Заказы"}[s["kind"]]
        level = {"base": "основа", "detail": "с деталями"}[s["level"]]
        dropped = ", ".join(f"{k} ({', '.join(v)})" for k, v in s["excluded"].items())
        n = len(s["offers"])
        lines.extend(
            [
                f"## {kind}, {level}, {s['metric']}",
                "",
                f"Учтено {n} из {n + len(s['excluded'])}. Исключены {dropped}.",
                f"Кандидатов {len(s['profiles'])}, из них наблюдаемых {s['observed']}.",
                "",
                "| Порог | Цель | Метод | Набл. | Число | Охват | Лишнее | Пропуски | Мин. | Среднее | Парето |",
                "| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |",
            ]
        )
        for r in s["rows"]:
            lines.append(
                f"| {float(r['threshold']):.1f} | {r['target']} | {r['method']} | {r['observed_min']} "
                f"| {r['count']} | {r['covered']}/{n} | {r['extra']} | {r['missing']} "
                f"| {float(r['worst']):.3f} | {float(r['mean']):.3f} | {'да' if r['pareto'] else '—'} |"
            )
        lines.append("")
    return "\n".join(lines)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path, help="Каталог отчётов")
    folder = parser.parse_args().output
    inputs = sample()
    axes = product(("vacancy", "project"), ("base", "detail"), ("Jaccard", "F1"))
    series = [evaluate(inputs, *params) for params in axes]
    report = dict(seed=SEED, inputs=[asdict(o) for o in inputs], series=series)
    folder.mkdir(parents=True, exist_ok=True)
    data = json.dumps(
        report, default=float, sort_keys=True, indent=2, ensure_ascii=False
    )
    (folder / "report.json").write_text(data + "\n", encoding="utf-8", newline="\n")
    (folder / "results.md").write_text(markdown(series), encoding="utf-8", newline="\n")


if __name__ == "__main__":
    main()
