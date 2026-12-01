import json
import os
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import release


class ReleaseTests(unittest.TestCase):
    def setUp(self):
        self.previous_directory = Path.cwd()
        self.workspace = tempfile.TemporaryDirectory()
        self.addCleanup(self.workspace.cleanup)
        self.addCleanup(os.chdir, self.previous_directory)
        os.chdir(self.workspace.name)
        self.git("init", "-q", "-b", "main")
        self.git("config", "user.name", "Release test")
        self.git("config", "user.email", "release@example.test")
        self.commit("existing deployment")
        self.git("init", "-q", "--bare", "remote.git")
        self.git("remote", "add", "origin", "remote.git")

    def git(self, *args):
        return subprocess.check_output(["git", *args], text=True).strip()

    def commit(self, subject):
        self.git("commit", "-q", "--allow-empty", "-m", subject)
        return self.git("rev-parse", "HEAD")

    def add_workflow(self):
        file = Path(".github/workflows/tag-release.yml")
        file.parent.mkdir(parents=True)
        file.write_text("name: tag test\n", encoding="utf-8")
        self.git("add", str(file))

    def test_out_of_order_events_tag_each_merge_once_and_skip_direct_push(self):
        self.add_workflow()
        first = self.commit("merge first")
        self.commit("push directly")
        last = self.commit("merge second")
        self.git("push", "origin", "main")

        original = release.run

        def run(*args):
            if args[0] == "gh":
                commit = args[-1].split("/")[-2]
                if commit == first:
                    return json.dumps([{"merged_at": "yesterday", "base": {"ref": "main"}, "merge_commit_sha": first}])
                return "[]"
            return original(*args)

        with patch.object(release, "run", side_effect=run):
            release.tag_merges("owner/repo", "main", last)
            release.tag_merges("owner/repo", "main", first)

        self.assertEqual("v0.2.0", release.latest_tag("main"))
        self.assertEqual(first, self.git("rev-parse", "v0.1.0"))
        self.assertEqual(last, self.git("rev-parse", "v0.2.0"))
        self.assertEqual(["v0.1.0", "v0.2.0"], self.git("tag").splitlines())

    def test_latest_tag_is_numeric_and_reachable(self):
        self.git("tag", "v0.9.0")
        self.commit("tenth")
        self.git("tag", "v0.10.0")
        self.git("tag", "v9.0.0-beta")
        self.git("switch", "-qc", "another")
        self.commit("not on main")
        self.git("tag", "v10.0.0")
        self.assertEqual("v0.10.0", release.latest_tag("main"))
        self.assertEqual("v0.11.0", release.next_minor(release.latest_tag("main")))

    def test_notes_include_side_commits_and_skip_unreleased_baseline(self):
        self.git("tag", "v0.1.0")
        self.git("switch", "-qc", "feature")
        feature = self.commit("change from the feature branch")
        self.git("switch", "-q", "main")
        self.git("merge", "-q", "--no-ff", "feature", "-m", "merge feature")
        self.git("tag", "v0.2.0")
        newest = self.commit("change after the candidate")
        self.git("tag", "v0.3.0")

        notes = release.changelog("v0.3.0", ["v0.1.0"], "https://example.test/owner/repo")
        self.assertIn("v0.1.0...v0.3.0", notes)
        self.assertIn(feature, notes)
        self.assertIn(newest, notes)
        self.assertIn("merge feature", notes)
        self.assertNotIn("existing deployment", notes)
        self.assertIn("existing deployment", release.changelog("v0.3.0", [], "https://example.test/owner/repo"))


if __name__ == "__main__":
    unittest.main()
