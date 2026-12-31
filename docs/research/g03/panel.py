"""Замороженные синтетические наблюдения. Эталон используется только для подсчёта."""

from adapter import Fact, Offer


def offer(name, *facts, kind="vacancy", roots=None):
    return Offer(
        name,
        kind,
        tuple(Fact(f) if isinstance(f, str) else f for f in facts),
        tuple(range(len(facts))) if roots is None else roots,
    )


# Предшествующие наблюдения. Имя оффера служит локальным ключом понятия.
HISTORY = (
    offer("c", "C"),
    offer("cpp", "C++"),
    offer("sharp", "C#"),
    offer("net", "NET"),
    offer("dot", ".NET"),
    offer("py", "Python"),
    offer("sql", "SQL"),
    offer("pg", "PostgreSQL"),
    offer("java", "Java"),
    offer("js", "JavaScript"),
    offer("node", "Node.js"),
    offer("k", "Kubernetes"),
    offer("nest", "NestJS"),
    offer("db", "DBMS"),
    offer("go1", "Go"),
    offer("go2", "Go"),
    offer("need", Fact("сократить простой", scope="goal"), kind="project"),
)
ALIAS = offer("short", Fact("K8s", also="Kubernetes"))

QUERIES = (
    offer("signs", "C", "C++", "C#", "NET", ".NET"),
    offer("near", "SQL", "PostgreSQL", "Java", "JavaScript"),
    offer("base", Fact("Python", limit=(">=", 3, "года")), "NestJS"),
    offer("wish", "NestJS", Fact("Python", mode="optional", limit=(">=", 4, "года"))),
    offer(
        "conditional",
        Fact("Python", limit=(">=", 2, "года")),
        "Java",
        "SQL",
        roots=(("if", "дежурства", ("or", 0, ("and", 1, 2))),),
    ),
    offer("negative", Fact("Python", limit=(">=", 1, "год")), roots=(("not", 0),)),
    offer("order", Fact("сократить простой", scope="goal"), "Python", kind="project"),
    offer("original", "Kubernetes"),
    offer("alias", "K8s", kind="project"),
    offer("repeat", " K8s "),
    offer("extra", Fact("Postgres", also="PostgreSQL"), Fact("NodeJS", also="Node.js")),
    offer("rank", Fact("JS", also="JavaScript")),
    offer("absent", Fact("СУБД", also="DBMS")),
    offer("no-proof", "Postgre SQL"),
    offer(
        "controls",
        "C+",
        "JavaFX",
        "SQLAlchemy",
        "NET++",
        "Go",
        Fact("K8s", scope="code"),
    ),
    offer("invalid", "Python", "SQL", roots=(("or", 0),)),
    offer("pending", Fact("Python", confirmed=False)),
)

# Пустая цель означает, что связывать с текущим каталогом нельзя.
GOLD = {
    "signs": ("c", "cpp", "sharp", "net", "dot"),
    "near": ("sql", "pg", "java", "js"),
    "base": ("py", "nest"),
    "wish": ("nest", "py"),
    "conditional": ("py", "java", "sql"),
    "negative": ("py",),
    "order": ("need", "py"),
    "original": ("k",),
    "alias": ("k",),
    "repeat": ("k",),
    "extra": ("pg", "node"),
    "rank": ("js",),
    "absent": ("db",),
    "no-proof": ("pg",),
    "controls": (None,) * 6,
    "invalid": (None,) * 2,
    "pending": (None,),
}
