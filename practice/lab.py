"""The break-it lab: practise diagnosing Dagster (and Prefect handoff) problems on a broken copy.

    uv run python practice/lab.py list
    uv run python practice/lab.py start 3     # copy the project, break it, show the report
    uv run python practice/lab.py hint 3      # one more hint each time
    uv run python practice/lab.py solve 3     # root cause, evidence, fix, lesson
    uv run python practice/lab.py reset 3     # delete the copy

Every scenario works on practice/.work/<n>/, a copy of this repository;
the real tree is never edited. Standard library only. The scenarios are in
practice/scenarios.py.
"""

import os
import shutil
import subprocess
import sys
import textwrap
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from scenarios import SCENARIOS, EditDoesNotApply, Scenario

ROOT = Path(__file__).resolve().parents[1]
WORK = ROOT / "practice" / ".work"
LAB_DEV_PORT, LAB_PREFECT_PORT = 47252, 47251  # Prefect scenarios, written to the copy's .env
INSTANCE = "telemetry:\n  enabled: false\npython_logs:\n  python_log_level: INFO\n"  # as make home


def apply_edits(scenario: Scenario, tree: Path) -> None:
    """Apply a scenario's (file, old, new) replacements, or call its function.
    Fails loudly unless each `old` occurs exactly once."""
    for edit in scenario.edits:
        if callable(edit):
            edit(tree)
            continue
        name, old, new = edit
        path = tree / name
        if not path.is_file():
            raise EditDoesNotApply(f"{scenario.title}: {name} does not exist")
        text = path.read_text()
        if text.count(old) != 1:
            raise EditDoesNotApply(
                f"{scenario.title}: expected the text below exactly once in {name}, "
                f"found it {text.count(old)} times:\n{old}"
            )
        path.write_text(text.replace(old, new))


# Without git (a ZIP download): leave out what .gitignore leaves out.
SKIP_DIRS = {".git", ".venv", "data", "__pycache__", ".pytest_cache", ".ruff_cache", ".work"}
SKIP_DIRS |= {".ipynb_checkpoints", ".idea", ".vscode", "dist", "build"}
SKIP_FILES = {".DS_Store", "Thumbs.db"}


def project_files() -> list[str]:
    """Tracked and new (not ignored) files, as git lists them. Outside a git
    checkout, every file except local state (.env, data/, .venv) and caches."""
    try:
        return subprocess.run(
            ["git", "ls-files", "--cached", "--others", "--exclude-standard"],
            cwd=ROOT,
            capture_output=True,
            text=True,
            check=True,
        ).stdout.splitlines()
    except (OSError, subprocess.CalledProcessError):  # no git, or not a checkout
        pass
    files = []
    for folder, dirs, names in os.walk(ROOT):
        dirs[:] = [  # os.walk does not enter the folders removed here
            d
            for d in dirs
            if d not in SKIP_DIRS
            and not d.startswith(".tmp_dagster_home_")
            and not d.endswith(".egg-info")
        ]
        for name in names:
            if name in SKIP_FILES or name.endswith((".pyc", ".parquet")):
                continue
            if name == ".env" or (name.startswith(".env.") and name != ".env.example"):
                continue
            files.append((Path(folder) / name).relative_to(ROOT).as_posix())
    return sorted(files)


def copy_project(dest: Path) -> None:
    """Tracked and new (not ignored) files only: no .env, data/ or .venv. The
    lab itself and its test stay out: they need the real checkout."""
    for name in project_files():
        if name.startswith("practice/") or name == "tests/test_practice_lab.py":
            continue
        if not (ROOT / name).is_file():
            continue
        target = dest / name
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(ROOT / name, target)


def number(arg: str) -> tuple[int, Scenario]:
    if not arg.isdigit() or not 1 <= int(arg) <= len(SCENARIOS):
        sys.exit(f"scenario numbers are 1 to {len(SCENARIOS)}")
    return int(arg), SCENARIOS[int(arg) - 1]


def show(title: str, text: str) -> None:
    print(f"\n== {title}\n")
    print(textwrap.dedent(text).strip())


def start(n: int, scenario: Scenario) -> None:
    tree = WORK / str(n)
    if tree.exists():
        sys.exit(f"{tree} exists: `reset {n}` first, or keep working in it")
    copy_project(tree)
    # A persistent instance inside the copy, as `make install` would set up
    # (except where the scenario is about not having one).
    home = tree / "data" / "dagster_home"
    home.mkdir(parents=True)
    (home / "dagster.yaml").write_text(INSTANCE)
    env = f"DAGSTER_HOME={home}\n" if scenario.dagster_home else ""
    if scenario.prefect:  # ports of their own: never 3000, never the main Prefect server's
        env += f"DEV_PORT={LAB_DEV_PORT}\nLOCAL_PREFECT_PORT={LAB_PREFECT_PORT}\n"
        # For Prefect commands run without make (`uv run --env-file shell.env`):
        # a stand-in for a shell where PREFECT_HOME is unset, whose default,
        # ~/.prefect, the lab must not touch. No telemetry either.
        shell_home = tree / "data" / "shell_prefect_home"
        (tree / "shell.env").write_text(
            f"PREFECT_HOME={shell_home}\nPREFECT_SERVER_ANALYTICS_ENABLED=false\nDO_NOT_TRACK=1\n"
        )
    (tree / ".env").write_text(env)
    try:
        apply_edits(scenario, tree)
    except EditDoesNotApply:
        shutil.rmtree(tree)
        raise
    show(f"Scenario {n}: a message from a customer", scenario.symptom)
    show(
        "To see what they saw (in a new terminal)",
        f"cd {tree.relative_to(ROOT)}\n" + "\n".join(scenario.reproduce),
    )
    print(f"\nThen: hint {n} (repeat for more), solve {n} when you have written your reply.")


def hint(n: int, scenario: Scenario) -> None:
    seen_file = WORK / str(n) / ".hints_seen"
    seen = int(seen_file.read_text()) if seen_file.exists() else 0
    if seen >= len(scenario.hints):
        print(f"No more hints. `solve {n}` shows the answer.")
        seen = len(scenario.hints) - 1
    for i, text in enumerate(scenario.hints[: seen + 1], 1):
        print(f"Hint {i}/{len(scenario.hints)}: {text}")
    if seen_file.parent.exists():
        seen_file.write_text(str(seen + 1))


def main(argv: list[str]) -> None:
    if not argv or argv[0] not in {"list", "start", "hint", "solve", "reset"}:
        sys.exit(__doc__)
    if argv[0] == "list":
        for i, s in enumerate(SCENARIOS, 1):
            state = " (started)" if (WORK / str(i)).exists() else ""
            needs = " [Prefect]" if s.prefect else ""
            print(f"{i:2}. {s.title}{needs}{state}")
        return
    if len(argv) != 2:
        sys.exit(f"usage: lab.py {argv[0]} <number>")
    n, scenario = number(argv[1])
    if argv[0] == "start":
        start(n, scenario)
    elif argv[0] == "hint":
        hint(n, scenario)
    elif argv[0] == "solve":
        show(f"Scenario {n}: {scenario.title}", scenario.solution)
        print(f"\nArea: {scenario.area}")  # kept out of the list: it gives the answer away
    elif argv[0] == "reset":
        shutil.rmtree(WORK / str(n), ignore_errors=True)
        print(f"Deleted {(WORK / str(n)).relative_to(ROOT)}")


if __name__ == "__main__":
    main(sys.argv[1:])
