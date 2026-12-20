import re
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
PNPM_URL = "https://github.com/pnpm/pnpm/releases/download/v10.33.2/pnpm-linuxstatic-x64"
PNPM_SHA256 = "a47be715939bafa420fbdc5e34f7f9d8292c032402162c89ccb611e944e526d6"


class TestInstallNativeTestClis(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.script = (ROOT / "scripts/install-native-test-clis.sh").read_text(encoding="utf-8")
        match = re.search(r"^if want zcode; then\n(.*?)^fi\n", cls.script, re.MULTILINE | re.DOTALL)
        if match is None:
            raise AssertionError("zcode installer block not found")
        cls.zcode_block = match.group(1)
        cls.workflow = (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")

    def test_zcode_downloads_verified_standalone_pnpm(self):
        self.assertIn(PNPM_SHA256, self.zcode_block)
        self.assertIn(f"download '{PNPM_URL}'", self.zcode_block)
        self.assertNotIn("npm install --global pnpm", self.zcode_block)
        self.assertNotRegex(self.zcode_block, r"\bpnpm (?:install|--filter)")

    def test_zcode_install_is_frozen_and_ignores_lifecycle_scripts(self):
        self.assertIn(
            "\"$zcode_pnpm\" install --filter '@zcode/cli...' --frozen-lockfile --ignore-scripts",
            self.zcode_block,
        )
        self.assertIn(
            "\"$zcode_pnpm\" --filter '@zcode/cli...' build",
            self.zcode_block,
        )
        self.assertNotIn("--offline", self.zcode_block)

    def test_only_native_clients_checkout_drops_credentials(self):
        match = re.search(
            r"^  native-clients:\n(.*?)(?=^  \S)", self.workflow, re.MULTILINE | re.DOTALL
        )
        self.assertIsNotNone(match)
        native_job = match.group(1)
        self.assertRegex(
            native_job,
            r"- uses: actions/checkout@v6\n\s+with:\n\s+persist-credentials: false",
        )
        other_jobs = self.workflow[: match.start()] + self.workflow[match.end() :]
        self.assertNotIn("persist-credentials", other_jobs)
