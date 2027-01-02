"""Run from the repository root with python3 -m unittest discover -s .codex/rsi."""

import tomllib
import unittest
from pathlib import Path


class RoleContract(unittest.TestCase):
    def test_core_roles_inherit_the_working_parent_model(self):
        directory = Path(__file__).resolve().parents[1] / "agents"
        roles = [tomllib.loads(path.read_text()) for path in directory.glob("*.toml")]
        readers = {"docs-researcher", "multi-agent-coordinator", "quant-analyst", "risk-manager"}
        writers = {
            "backend-developer",
            "fintech-engineer",
            "python-pro",
            "trading_api_specialist",
            "trading_core_api_specialist",
        }
        self.assertEqual({role["name"] for role in roles}, readers | writers)
        for role in roles:
            name = role["name"]
            with self.subTest(role=name):
                self.assertNotIn("model", role.keys(), "Do not pin a model in a role file")
                self.assertEqual(
                    role["sandbox_mode"], "read-only" if name in readers else "workspace-write"
                )
                self.assertEqual(
                    role["model_reasoning_effort"], "medium" if name == "docs-researcher" else "high"
                )

    def test_reviewer_is_read_only_and_uses_the_session_model(self):
        reviewer = tomllib.loads(Path(__file__).with_name("harness-reviewer.toml").read_text())
        self.assertEqual(reviewer["name"], "harness-reviewer")
        self.assertEqual(reviewer["sandbox_mode"], "read-only")
        self.assertNotIn("model", reviewer.keys())
