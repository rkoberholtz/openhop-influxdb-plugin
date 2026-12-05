"""Every version must have release notes before it can be released."""

import runpy
import subprocess
import sys
from pathlib import Path

import openhop_influxdb_plugin

ROOT = Path(__file__).resolve().parent.parent
SCRIPT = ROOT / "scripts" / "changelog.py"
changelog = runpy.run_path(str(SCRIPT))


def test_current_version_has_a_changelog_entry():
    assert changelog["project_version"]() == openhop_influxdb_plugin.__version__
    result = subprocess.run([sys.executable, str(SCRIPT), "check"], capture_output=True, text=True)
    assert result.returncode == 0, result.stderr


def test_entry_needs_a_date_and_content():
    text = """# Changelog

## [Unreleased]

## [1.1.0] - 2026-01-02
### Fixed
- something

## [1.0.1]
- undated

## [1.0.0] - 2026-01-01
"""
    assert changelog["entry"]("1.1.0", text) == "### Fixed\n- something"
    assert changelog["entry"]("1.0.1", text) is None  # no date: not released yet
    assert changelog["entry"]("1.0.0", text) is None  # empty
    assert changelog["entry"]("9.9.9", text) is None
