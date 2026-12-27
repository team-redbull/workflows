#!/usr/bin/env python3
"""Does each image's requirements.txt declare what the code it loads imports, and no more?

deptry, once per image. deptry checks one source tree against one requirements file, and
an image here is neither a folder nor the repo: it is the files scripts/image_changes.py
follows from its entrypoint (its own folder, `shared/`, the `activities/*.py` libraries,
and other limbs' modules: server-lifecycle-worker loads cluster-upgrade's and
upgrade-gitops'), installed with the one requirements.txt its Dockerfile copies. So those
files are copied, at their repo paths, into a scratch tree beside that requirements.txt,
and deptry runs there with `[tool.deptry]` from pyproject.toml:

  * DEP001 / DEP003, a module the image imports that its requirements do not declare:
    an ImportError in that image alone. The tests cannot see it, since they run with
    every limb's packages installed (requirements-dev.txt);
  * DEP002, a declared package nothing the image loads imports: one more package to
    install, scan and mirror into the air-gap for nothing.

The docs image has no Python. The root requirements.txt (a local brain) and
requirements-dev.txt (the tests and these gates) are no image's.

Usage (the repo root is the working directory, deptry installed):
  python scripts/check_image_dependencies.py
"""

from __future__ import annotations

import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

import image_changes  # scripts/ is sys.path[0]: run as a script

REPO_ROOT = image_changes.REPO_ROOT


def main() -> int:
    failed = []
    for image in image_changes.discover_images():
        if not image.entrypoints:
            continue                      # the docs image: no Python
        requirements = [path for path in image.copied_files if path.endswith("requirements.txt")]
        print(f"{image.name}: {', '.join(requirements)} against the {len(image.loaded)} files it loads", flush=True)
        with tempfile.TemporaryDirectory() as scratch:
            for path in sorted(image.loaded) + requirements:
                target = Path(scratch, path)
                target.parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(REPO_ROOT / path, target)
            done = subprocess.run(
                [sys.executable, "-m", "deptry", ".", "--config", str(REPO_ROOT / "pyproject.toml"),
                 "--requirements-files", ",".join(requirements)],
                cwd=scratch,
            )
        if done.returncode != 0:
            failed.append(image.name)
    if failed:
        print(f"dependency problems in: {', '.join(failed)}", file=sys.stderr)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
