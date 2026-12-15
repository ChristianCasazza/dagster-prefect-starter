"""The break-it lab (practice/): every scenario's edit still applies to the
current tree, and a stale edit is refused loudly."""

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "practice"))
import lab
from scenarios import SCENARIOS, EditDoesNotApply, Scenario


@pytest.fixture(scope="module")
def pristine(tmp_path_factory) -> Path:
    tree = tmp_path_factory.mktemp("pristine")
    lab.copy_project(tree)
    return tree


def snapshot(tree: Path) -> dict[str, str]:
    return {
        str(p.relative_to(tree)): p.read_text()
        for p in tree.rglob("*")
        if p.is_file()
        and (p.suffix in {".py", ".csv", ".sql", ".toml", ".yaml"} or p.name == "Makefile")
    }


def test_copy_excludes_local_state(pristine):
    assert (pristine / "src" / "starter" / "definitions.py").is_file()
    for name in (".env", "data", ".venv", "practice", "tests/test_practice_lab.py"):
        assert not (pristine / name).exists(), name


def test_without_git_the_same_files_are_copied(monkeypatch):
    """A ZIP download has no .git: the lab walks the tree instead, and must
    pick the files git would."""
    if not (lab.ROOT / ".git").exists():
        pytest.skip("not a git checkout: the walk is the only way here")
    with_git = lab.project_files()

    def no_git(*args, **kwargs):
        raise FileNotFoundError("git")

    monkeypatch.setattr(lab.subprocess, "run", no_git)
    assert lab.project_files() == sorted(with_git)


@pytest.mark.parametrize("n", range(1, len(SCENARIOS) + 1))
def test_every_scenario_still_applies(n, pristine, tmp_path):
    scenario = SCENARIOS[n - 1]
    tree = tmp_path / "copy"
    tree.mkdir()
    before = snapshot(pristine)
    for name, text in before.items():
        (tree / name).parent.mkdir(parents=True, exist_ok=True)
        (tree / name).write_text(text)
    lab.apply_edits(scenario, tree)  # raises EditDoesNotApply when stale
    if scenario.edits or not scenario.prefect:  # Prefect ones may break only how things run
        assert snapshot(tree) != before, "the edit changed nothing"
    assert scenario.symptom.strip() and scenario.reproduce and scenario.solution.strip()
    assert len(scenario.hints) >= 2


def test_a_stale_edit_is_refused(pristine, tmp_path):
    stale = Scenario(
        "stale",
        "s",
        ["make check-defs"],
        [("src/starter/definitions.py", "no such text", "x")],
        [],
        "",
    )
    with pytest.raises(EditDoesNotApply, match="found it 0 times"):
        lab.apply_edits(stale, pristine)


def test_the_list_does_not_give_the_answer_away(capsys):
    """What a scenario is about is shown by `solve` only, not by `list` or the README."""
    lab.main(["list"])
    listing = capsys.readouterr().out
    readme = (lab.ROOT / "practice" / "README.md").read_text()
    assert "| Area |" not in readme
    for scenario in SCENARIOS:
        assert scenario.area, scenario.title
        assert scenario.area not in listing, scenario.area
        assert f"| {scenario.area} |" not in readme, scenario.area
    lab.main(["solve", "3"])
    assert f"Area: {SCENARIOS[2].area}" in capsys.readouterr().out
