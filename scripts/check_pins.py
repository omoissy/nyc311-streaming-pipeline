"""Fail when a package is pinned differently in two of the places that install it.

The same packages are installed from pyproject.toml (the library, tests and CI),
airflow/requirements.txt (the Airflow image) and dashboard/requirements.txt (the
dashboard image), and Dependabot bumps each file on its own. pyspark in the dev
extras must also match the Spark image the job runs on (spark/Dockerfile).

    python3 scripts/check_pins.py        # exits 1 and lists every mismatch
"""

from __future__ import annotations

import re
import sys
import tomllib
from collections import defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
REQUIREMENT = re.compile(r"^([A-Za-z0-9][A-Za-z0-9._-]*)\s*(.*)$")
SPARK_VERSION = re.compile(r"^ARG SPARK_VERSION=(\S+)\s*$", re.MULTILINE)


def _name(raw: str) -> str:
    return re.sub(r"[-_.]+", "-", raw).lower()


def _parse(line: str) -> tuple[str, str] | None:
    line = line.split("#", 1)[0].strip()
    if not line or line.startswith("-"):
        return None
    match = REQUIREMENT.match(line)
    if match is None:
        raise ValueError(f"cannot read requirement: {line!r}")
    return _name(match.group(1)), match.group(2).replace(" ", "")


def collect(root: Path = ROOT) -> dict[str, dict[str, str]]:
    """Map each package to {source file: version spec}."""
    pins: dict[str, dict[str, str]] = defaultdict(dict)
    project = tomllib.loads((root / "pyproject.toml").read_text())["project"]
    pyproject_lines = list(project["dependencies"])
    for extra in project.get("optional-dependencies", {}).values():
        pyproject_lines.extend(extra)
    for line in pyproject_lines:
        parsed = _parse(line)
        if parsed:
            pins[parsed[0]]["pyproject.toml"] = parsed[1]
    for path in sorted(root.glob("*/requirements.txt")):
        for line in path.read_text().splitlines():
            parsed = _parse(line)
            if parsed:
                pins[parsed[0]][str(path.relative_to(root))] = parsed[1]
    match = SPARK_VERSION.search((root / "spark" / "Dockerfile").read_text())
    if match:
        pins["pyspark"]["spark/Dockerfile"] = f"=={match.group(1)}"
    return pins


def mismatches(pins: dict[str, dict[str, str]]) -> list[str]:
    problems = []
    for name, specs in sorted(pins.items()):
        if len(set(specs.values())) > 1:
            where = ", ".join(f"{source} {spec}" for source, spec in sorted(specs.items()))
            problems.append(f"{name}: {where}")
    return problems


def main() -> int:
    problems = mismatches(collect())
    for problem in problems:
        print(f"pinned differently: {problem}")
    if problems:
        print(f"{len(problems)} package(s) pinned differently; make every file use one version")
        return 1
    print("shared pins match across pyproject.toml, */requirements.txt and spark/Dockerfile")
    return 0


if __name__ == "__main__":
    sys.exit(main())
