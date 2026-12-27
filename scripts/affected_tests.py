#!/usr/bin/env python3
"""Which test files can a set of changed files affect? CI's `changes` job asks this on a branch.

A test file's result can change only when a file it LOADS changed, followed through the
imports exactly as scripts/image_changes.py follows an image's (the same graph), or a
file it READS. So a branch push runs the tests its change can reach; `main` always runs
the whole suite, because every image is built from it (build.yml, `changes`).

  * a changed .py file: every test file that loads it, itself included;
  * the tests that read the repo as FILES (the conventions, the image and chart checks:
    their source reaches above tests/, `_READS_THE_REPO`) run on every push. No import
    shows what they read, and they are quick;
  * docs, charts, CI, Dockerfiles and Markdown reach only those;
  * anything else runs EVERY test: a requirements file, pyproject.toml, tests/conftest.py,
    a recorded history or a fixture, a UI page, a deleted, renamed or unreadable .py.

tests/conftest.py loads every worker's settings for every test. That is not counted as
loading them, or one worker's settings would run everything: settings that no longer
import fail conftest, so every test that runs.

Usage: git diff --name-only <base> | python3 scripts/affected_tests.py
Prints pytest's arguments on one line: `tests` for all, else the test files. Reasons go
to stderr. The caller runs everything when this fails.
"""

from __future__ import annotations

import functools
import re
import sys
from pathlib import Path

try:
    import image_changes
except ImportError:  # imported as scripts.affected_tests (the tests)
    from scripts import image_changes

REPO_ROOT = Path(__file__).resolve().parent.parent
EVERY_TEST = "tests"
CONFTEST = "tests/conftest.py"

_READS_THE_REPO = re.compile(r"parent\.parent|\.parents\[")
# Files no test imports: only the tests that read the repo see them.
_ONLY_READ = re.compile(r"^(docs|deploy|\.github|\.claude|\.agents)/|\.md$|(^|/)Dockerfile$|^\.env\.example$|^\.gitignore$|\.sh$")


@functools.cache
def loaded_by_test(root: Path = REPO_ROOT) -> dict[str, set[str]]:
    """{test file: every repo .py it loads}, conftest's own imports left out."""
    return {
        path.relative_to(root).as_posix(): image_changes.loaded_files(root, (f"tests.{path.stem}",)) - {CONFTEST}
        for path in sorted((root / "tests").glob("test_*.py"))
    }


def reads_the_repo(root: Path, test: str) -> bool:
    return _READS_THE_REPO.search((root / test).read_text(encoding="utf-8")) is not None


def affected_tests(changed: list[str], root: Path = REPO_ROOT) -> tuple[list[str], str]:
    """(pytest's arguments, why)."""
    modules = []
    for path in changed:
        if _ONLY_READ.search(path):
            continue
        if path == CONFTEST or not path.endswith(".py") or not image_changes.is_readable_module(root, path):
            return [EVERY_TEST], f"every test: {path}"
        modules.append(path)
    loaded = loaded_by_test(root)
    tests = [test for test, files in loaded.items() if reads_the_repo(root, test) or files.intersection(modules)]
    return tests, f"{len(tests)} of {len(loaded)} test files"


def main() -> int:
    changed = [line.strip() for line in sys.stdin.read().splitlines() if line.strip()]
    tests, why = affected_tests(changed)
    print(why, file=sys.stderr)
    print(" ".join(tests))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
