"""What the human plan lists of unchanged artifacts: a count by default, every row with `--show-unchanged`."""

from __future__ import annotations

import json
from dataclasses import replace
from pathlib import Path

import pytest
from click.testing import Result

from snowflake_semantic_tools.cli.render.report import plan_lines
from snowflake_semantic_tools.cli.render.style import Style
from snowflake_semantic_tools.cli.render.terminal import PLAIN
from snowflake_semantic_tools.domain.model.identifier import SchemaScope
from snowflake_semantic_tools.domain.model.lifecycle import Action, ChangeSet
from tests.helpers import artifact_builders as builders
from tests.helpers.cli_projects import common, compile_project, invoke_with_port, on_a_terminal
from tests.helpers.published_target import published
from tests.helpers.reference_project import project_copy
from tests.helpers.snowflake_fake import FakeSnowflake

_STYLE = Style(PLAIN)


def _plan(*actions: Action) -> ChangeSet:
    """A plan with one semantic view per action, named for its place in the plan."""
    changes = []
    for index, action in enumerate(actions):
        view = builders.rendered(f"V{index}")
        live = None if action is Action.CREATE else builders.observed(view)
        changes.append(builders.change(view, action, live=live))
    return builders.changeset(*changes)


def _rows(lines: list[str]) -> list[str]:
    return [" ".join(line.split()[:3]) for line in lines]


def test_unchanged_rows_are_counted_and_every_other_action_is_listed() -> None:
    plan = _plan(Action.NOOP, Action.CREATE, Action.NOOP, Action.UPDATE, Action.PRUNE, Action.BLOCKED)
    assert _rows(plan_lines(plan, _STYLE)) == [
        "+ create semantic_view:v1",
        "~ update semantic_view:v3",
        "- prune semantic_view:v4",
        "! blocked semantic_view:v5",
        "2 unchanged (--show-unchanged",
    ]


def test_show_unchanged_lists_every_row_in_plan_order_and_drops_the_count() -> None:
    plan = _plan(Action.NOOP, Action.CREATE, Action.NOOP)
    assert _rows(plan_lines(plan, _STYLE, show_unchanged=True)) == [
        "= unchanged semantic_view:v0",
        "+ create semantic_view:v1",
        "= unchanged semantic_view:v2",
    ]


def test_a_plan_with_nothing_to_change_is_one_count_line() -> None:
    plan = _plan(Action.NOOP, Action.NOOP)
    assert plan_lines(plan, _STYLE) == ["  2 unchanged (--show-unchanged lists them)"]
    assert len(plan_lines(plan, _STYLE, show_unchanged=True)) == 2


@pytest.mark.parametrize("show_unchanged", [False, True])
def test_an_empty_plan_prints_nothing(show_unchanged: bool) -> None:
    assert plan_lines(builders.changeset(), _STYLE, show_unchanged=show_unchanged) == []


def test_a_blocked_only_plan_still_lists_the_blocked_change() -> None:
    plan = _plan(Action.BLOCKED, Action.NOOP)
    assert _rows(plan_lines(plan, _STYLE)) == ["! blocked semantic_view:v0", "1 unchanged (--show-unchanged"]


def test_a_report_only_prune_and_the_schemas_to_create_stay_visible() -> None:
    plan = _plan(Action.PRUNE, Action.NOOP)
    report_only = replace(plan.changes[0], prune_executable=False)
    plan = replace(plan, changes=(report_only, plan.changes[1]), schemas=(SchemaScope.parse("DB.NEW"),))
    lines = plan_lines(plan, _STYLE)
    assert lines[0].split() == ["+", "schema", "DB.NEW"]
    assert lines[1].startswith("  - prune") and "report only" in lines[1]
    assert lines[2] == "  1 unchanged (--show-unchanged lists them)"


def test_the_hint_names_the_flag_the_caller_lists_unchanged_artifacts_with() -> None:
    plan = _plan(Action.NOOP)
    assert plan_lines(plan, _STYLE, hint="--verbose lists them") == ["  1 unchanged (--verbose lists them)"]


def _published(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> tuple[Path, FakeSnowflake]:
    """The reference project published to dev, then with one metric edited: a plan updates one view."""
    project = project_copy(tmp_path)
    compile_project(project)
    port = published(project, monkeypatch)
    edited = project / "semantic_models" / "metrics" / "line_item_count.yml"
    edited.write_text(edited.read_text(encoding="utf-8").replace("COUNT({{", "COUNT(DISTINCT {{", 1), encoding="utf-8")
    compile_project(project)
    return project, port


def _invoke(project: Path, port: FakeSnowflake, monkeypatch: pytest.MonkeyPatch, *flags: str) -> Result:
    """Plan `project` against dev; the first flag goes before `plan`, the rest after it."""
    args = ["--project-dir", str(project), "--manifest", common(project)[3], *flags[:1]]
    return invoke_with_port(monkeypatch, port, [*args, "plan", "--target", "dev", "--no-plan-out", *flags[1:]])


def _run(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, *flags: str) -> Result:
    return _invoke(*_published(tmp_path, monkeypatch), monkeypatch, *flags)


@pytest.mark.parametrize(
    ("flags", "listed"),
    [
        (("-q",), False),
        (("-v",), False),
        (("-q", "--show-unchanged"), True),
        (("-v", "--show-unchanged"), True),
        (("-q", "--show-unchanged", "--full"), True),
    ],
)
def test_only_show_unchanged_lists_unchanged_rows_whatever_the_verbosity(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, flags: tuple[str, ...], listed: bool
) -> None:
    result = _run(tmp_path, monkeypatch, *flags)
    assert result.exit_code == 2, result.output
    assert ("= unchanged" in result.stdout) is listed
    assert ("unchanged (--show-unchanged lists them)" in result.stdout) is not listed
    assert "~ update" in result.stdout


@pytest.mark.parametrize("verbose", [False, True])
def test_apply_confirmation_keeps_verbose_as_the_unchanged_switch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, verbose: bool
) -> None:
    project, port = _published(tmp_path, monkeypatch)
    on_a_terminal(monkeypatch)
    flags = ["--verbose"] if verbose else []
    result = invoke_with_port(
        monkeypatch,
        port,
        ["apply", *common(project), "--target", "dev", *flags],
        input="n\n",
    )
    assert result.exit_code == 130, result.output
    assert "Apply this plan?" in result.stderr
    assert "~ update" in result.stdout and "semantic_view:jaffle_menu" in result.stdout
    assert result.stdout.count("= unchanged") == (16 if verbose else 0)
    assert ("16 unchanged (--verbose lists them)" in result.stdout) is not verbose
    assert "--show-unchanged" not in result.output


def test_names_only_wins_over_show_unchanged(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    result = _run(tmp_path, monkeypatch, "-q", "--names-only", "--show-unchanged")
    assert result.exit_code == 2, result.output
    assert result.stdout.split() == ["jaffle_menu"]


def test_json_output_is_the_same_with_or_without_show_unchanged(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project, port = _published(tmp_path, monkeypatch)
    plain = _invoke(project, port, monkeypatch, "--output=json")
    shown = _invoke(project, port, monkeypatch, "--output=json", "--show-unchanged")
    assert plain.exit_code == shown.exit_code == 2
    plain_data, shown_data = (json.loads(item.stdout)["data"] for item in (plain, shown))
    for data in (plain_data, shown_data):
        # When each plan read the target, and the plan identity that hashes that time.
        data["observation"].pop("fetched_at"), data.pop("plan_id")
    assert plain_data == shown_data
    assert any(change["action"] == "noop" for change in plain_data["changes"])
