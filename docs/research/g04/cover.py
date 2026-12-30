"""Симметричная близость и два метода покрытия одного типа предложений."""

from fractions import Fraction
from itertools import combinations

Profile = frozenset[str]


def fit(profile: Profile, offer: Profile, metric: str) -> tuple[Fraction, int, int]:
    extra = len(profile - offer)
    missing = len(offer - profile)
    common = len(profile & offer) * {"Jaccard": 1, "F1": 2}[metric]
    total = common + extra + missing
    return Fraction(common, total) if total else Fraction(1), extra, missing


def candidates(offers: list[Profile]) -> list[Profile]:
    observed = set(offers)
    shared = {a & b for a, b in combinations(observed, 2)}
    return sorted(observed, key=sorted) + sorted(
        shared - observed - {frozenset()}, key=sorted
    )


def exact(masks: list[int], target: int) -> tuple[int, ...]:
    """Для каждого достижимого объединения храним кратчайший набор индексов."""
    states = {0: ()}
    for index, mask in enumerate(masks):
        for seen, chosen in list(states.items()):
            union = seen | mask
            option = chosen + (index,)
            if union not in states or (len(option), option) < (
                len(states[union]),
                states[union],
            ):
                states[union] = option
    # При равной длине предпочитаем больший охват, затем меньшие индексы.
    return min(
        (len(chosen), -seen.bit_count(), chosen)
        for seen, chosen in states.items()
        if seen.bit_count() >= target
    )[2]


def greedy(masks: list[int], target: int) -> tuple[int, ...]:
    """При равном приросте берём первый профиль в порядке кандидатов."""
    seen = 0
    chosen = []
    while seen.bit_count() < target:
        index = max(range(len(masks)), key=lambda i: (masks[i] & ~seen).bit_count())
        if not masks[index] & ~seen:
            raise ValueError("Недостижимый охват")
        seen |= masks[index]
        chosen.append(index)
    return tuple(chosen)
