"""`brasa download` exit codes (WIL-270)."""

from types import SimpleNamespace

import pytest

from brasa import cli
from brasa.engine.download_plan import DownloadPlanReport
from brasa.engine.reporting import TaskReport, TaskResult, TaskStatus, Verbosity


def _report(template: str, status: TaskStatus) -> TaskReport:
    report = TaskReport("download", template, verbosity=Verbosity.QUIET)
    report.start(total=1)
    report.add_result(TaskResult(status, "download", template))
    report.finish()
    return report


@pytest.mark.parametrize(
    ("status", "code"),
    [
        (TaskStatus.FAILED, 1),
        (TaskStatus.ERROR, 1),
        (TaskStatus.PASSED, None),
        (TaskStatus.INVALID, None),
        (TaskStatus.SKIPPED, None),
    ],
)
def test_direct_download_exit_code(monkeypatch, status, code):
    seen = []

    def fake_download(template_name, **kwargs):
        seen.append(template_name)
        # first template carries the status under test, second always passes
        first = len(seen) == 1
        return _report(template_name, status if first else TaskStatus.PASSED)

    monkeypatch.setattr("brasa.cli.download_marketdata", fake_download)
    if code is None:
        cli.main(["download", "tpl-a", "tpl-b", "-q"])
    else:
        with pytest.raises(SystemExit) as exc:
            cli.main(["download", "tpl-a", "tpl-b", "-q"])
        assert exc.value.code == code
    assert seen == ["tpl-a", "tpl-b"]  # a failure does not stop later templates


@pytest.mark.parametrize(
    ("status", "code"), [(TaskStatus.FAILED, 1), (TaskStatus.INVALID, None)]
)
def test_plan_download_exit_code(monkeypatch, status, code):
    def fake_execute(plan, **kwargs):
        report = DownloadPlanReport(plan_name="p")
        report.task_reports["tpl-a"] = _report("tpl-a", status)
        return report

    monkeypatch.setattr(
        "brasa.engine.download_plan.load_plan",
        lambda value: SimpleNamespace(validate=lambda: []),
    )
    monkeypatch.setattr(
        "brasa.engine.download_plan.execute_download_plan", fake_execute
    )
    argv = ["download", "--plan", "p", "-q"]
    if code is None:
        cli.main(argv)
    else:
        with pytest.raises(SystemExit) as exc:
            cli.main(argv)
        assert exc.value.code == code
