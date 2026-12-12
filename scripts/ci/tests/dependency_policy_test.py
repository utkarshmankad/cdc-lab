"""Regression tests for the approved alternative-license boundaries."""

import copy
import datetime as dt
import importlib.util
import json
from pathlib import Path
import unittest

ROOT = Path(__file__).resolve().parents[3]
SPEC = importlib.util.spec_from_file_location("dependency_policy", ROOT / "scripts/ci/lib/dependency_policy.py")
POLICY = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(POLICY)


class DependencyPolicyTest(unittest.TestCase):
    def setUp(self):
        self.policy = json.loads((ROOT / "config/dependency-license-exceptions.json").read_text())
        self.today = dt.date(2026, 12, 12)
        self.report = {
            "SchemaVersion": 2,
            "Results": [
                {"Target": "pom.xml", "Packages": [{"Name": "ch.qos.logback:logback-core", "Version": "1.6.6"}]},
                {"Target": "pom.xml", "Licenses": [{"Name": "LGPL-2.1-only", "PkgName": "ch.qos.logback:logback-core", "FilePath": "pom.xml"}]},
            ],
        }

    def test_exact_approved_finding_passes(self):
        self.assertEqual([], POLICY.check(self.report, self.policy, self.today))

    def test_m07_license_boundaries(self):
        api = "modules/control-plane-api/pom.xml"
        for package, version, license_id, paths in (
            ("ch.qos.logback:logback-core", "1.6.6", "LGPL-2.1-only", [api]),
            ("ch.qos.logback:logback-classic", "1.6.6", "LGPL-2.1-only", [api]),
            ("jakarta.annotation:jakarta.annotation-api", "3.0.0", "GPL-2.0-with-classpath-exception", ["pom.xml", api]),
        ):
            for path in paths + ["modules/unapproved/pom.xml"]:
                with self.subTest(package=package, path=path):
                    report = {"SchemaVersion": 2, "Results": [
                        {"Target": path, "Packages": [{"Name": package, "Version": version}]},
                        {"Target": path, "Licenses": [{"Name": license_id, "PkgName": package, "FilePath": path}]},
                    ]}
                    self.assertEqual(bool(POLICY.check(report, self.policy, self.today)), path not in paths)
                    self.assertTrue(POLICY.check(report, self.policy, dt.date(2027, 3, 11)))
                    report["Results"][0]["Packages"][0]["Version"] = "9.9.9"
                    self.assertTrue(POLICY.check(report, self.policy, self.today))

    def test_other_versions_and_ambiguous_versions_fail(self):
        for versions in ([], ["1.6.7"], ["1.6.6", "1.6.7"]):
            with self.subTest(versions=versions):
                self.report["Results"][0]["Packages"] = [
                    {"Name": "ch.qos.logback:logback-core", "Version": version} for version in versions
                ]
                self.assertTrue(POLICY.check(self.report, self.policy, self.today))

    def test_other_package_license_and_path_fail(self):
        for key, value in (("PkgName", "other:library"), ("Name", "GPL-3.0-only"), ("FilePath", "other/pom.xml")):
            with self.subTest(key=key):
                report = copy.deepcopy(self.report)
                report["Results"][1]["Licenses"][0][key] = value
                self.assertTrue(POLICY.check(report, self.policy, self.today))

    def test_unapproved_target_fails(self):
        for result in self.report["Results"]:
            result["Target"] = "other/pom.xml"
        self.report["Results"][1]["Licenses"][0]["FilePath"] = "other/pom.xml"
        self.assertTrue(POLICY.check(self.report, self.policy, self.today))

    def test_expiry_and_future_approval_fail(self):
        for today in (dt.date(2026, 12, 11), dt.date(2027, 3, 11)):
            with self.subTest(today=today):
                self.assertTrue(POLICY.check(self.report, self.policy, today))

    def test_overlong_exception_fails(self):
        self.policy["exceptions"][0]["expired_at"] = "2027-12-12"
        with self.assertRaises(ValueError):
            POLICY.check(self.report, self.policy, self.today)

    def test_vulnerabilities_secrets_and_misconfigurations_never_suppressed(self):
        for category in ("Vulnerabilities", "Secrets", "Misconfigurations"):
            with self.subTest(category=category):
                report = copy.deepcopy(self.report)
                report["Results"][0][category] = [{"PkgName": "ch.qos.logback:logback-core"}]
                self.assertTrue(POLICY.check(report, self.policy, self.today))

    def test_missing_or_unsupported_report_fails(self):
        for report in ({}, {"SchemaVersion": 1, "Results": [{}]}, {"SchemaVersion": 2, "Results": []}):
            with self.subTest(report=report), self.assertRaises(ValueError):
                POLICY.check(report, self.policy, self.today)


if __name__ == "__main__":
    unittest.main()
