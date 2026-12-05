"""Read release notes from CHANGELOG.md.

    python scripts/changelog.py check [VERSION]   # exit 1 if VERSION has no entry
    python scripts/changelog.py notes VERSION     # print that version's entry

VERSION defaults to the version in pyproject.toml.
"""

from __future__ import annotations

import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
HEADING = re.compile(r"^## \[(?P<version>[^\]]+)\](?: - (?P<date>\d{4}-\d{2}-\d{2}))?\s*$")


def project_version() -> str:
    # A regex rather than tomllib, which Python 3.10 lacks.
    text = (ROOT / "pyproject.toml").read_text(encoding="utf-8")
    match = re.search(r'^version = "([^"]+)"', text, re.MULTILINE)
    if not match:
        raise SystemExit("no version in pyproject.toml")
    return match[1]


def entry(version: str, text: str) -> str | None:
    """The body of ``## [version] - date``, or None if missing, undated or empty."""
    lines = text.splitlines()
    for i, line in enumerate(lines):
        match = HEADING.match(line)
        if not match or match["version"] != version:
            continue
        if not match["date"]:
            return None
        body = []
        for following in lines[i + 1 :]:
            if HEADING.match(following):
                break
            body.append(following)
        notes = "\n".join(body).strip()
        return notes or None
    return None


def main(argv: list[str]) -> int:
    if not argv or argv[0] not in {"check", "notes"}:
        print(__doc__, file=sys.stderr)
        return 2
    version = (argv[1] if len(argv) > 1 else project_version()).removeprefix("v")
    notes = entry(version, (ROOT / "CHANGELOG.md").read_text(encoding="utf-8"))
    if notes is None:
        print(
            f"CHANGELOG.md has no dated, non-empty entry for {version}. Add "
            f"'## [{version}] - YYYY-MM-DD' with the changes before releasing.",
            file=sys.stderr,
        )
        return 1
    if argv[0] == "notes":
        print(notes)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
