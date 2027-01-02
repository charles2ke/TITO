"""Exercise the release workflow's version guard."""
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import textwrap
import unittest


@unittest.skipIf(sys.version_info < (3, 11), "tomllib requires Python 3.11")
class ReleaseGuardTests(unittest.TestCase):
    def test_both_versions_must_match_tag(self):
        root = Path(__file__).resolve().parents[1]
        workflow = (root / ".github" / "workflows" / "release.yml").read_text()
        script = workflow.split("          python - <<'PY'\n", 1)[1].split(
            "          PY\n", 1)[0]
        script = textwrap.dedent(script)
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory)
            for tag, package, module, expected in (
                ("v1.2.3", "1.2.3", "1.2.3", True),
                ("v1.2.3", "1.2.4", "1.2.3", False),
                ("v1.2.3", "1.2.3", "1.2.4", False),
                ("1.2.3", "1.2.3", "1.2.3", False),
            ):
                with self.subTest(tag=tag, package=package, module=module):
                    (path / "pyproject.toml").write_text(
                        f'[project]\nversion = "{package}"\n')
                    (path / "tito.py").write_text(f'__version__ = "{module}"\n')
                    result = subprocess.run(
                        [sys.executable, "-c", script],
                        cwd=directory,
                        env={**os.environ, "TAG": tag, "PYTHONDONTWRITEBYTECODE": "1"},
                        capture_output=True,
                        text=True,
                    )
                    self.assertEqual(result.returncode == 0, expected, result.stderr)
