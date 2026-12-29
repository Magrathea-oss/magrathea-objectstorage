#!/usr/bin/env python3
"""Focused algorithm contract tests for S3 operation evidence aggregation."""
from __future__ import annotations

import importlib.util
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
GENERATOR_PATH = ROOT / "scripts/generate-s3-api-coverage.py"
SPEC = importlib.util.spec_from_file_location("s3_api_coverage_generator", GENERATOR_PATH)
if SPEC is None or SPEC.loader is None:
    raise RuntimeError(f"Cannot load S3 API coverage generator at {GENERATOR_PATH}")
GENERATOR = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(GENERATOR)


class OperationEvidenceAggregationTest(unittest.TestCase):
    def test_matching_absent_requirement_prevents_operation_promotion(self) -> None:
        validated = (
            "s3-reactive-api-adapter/src/test/features/requirements/validated.feature",
            "DeleteObjectTagging removes the configured tags",
            {"@functional-requirement", "@implemented-and-validated", "@webclient-required"},
            "Scenario: DeleteObjectTagging removes the configured tags\n"
            "  When DeleteObjectTagging is requested\n"
            "  Then the tag set is empty",
        )
        for conflicting_tag in ("@absent", "@partial", "@not-implemented", "@config-only", "@placeholder"):
            conflicting = (
                "s3-reactive-api-adapter/src/test/features/requirements/conflicting.feature",
                "DeleteObjectTagging has an unresolved limitation",
                {"@functional-requirement", conflicting_tag},
                "Scenario: DeleteObjectTagging has an unresolved limitation\n"
                "  When DeleteObjectTagging is requested\n"
                "  Then that behavior is limited",
            )
            status, _, _ = GENERATOR.evidence_for(
                "DeleteObjectTagging", [validated, conflicting])
            self.assertEqual("partial", status, f"Expected partial when conflicting tag is {conflicting_tag}")

    def test_all_validated_requirements_promote_operation_to_implemented_and_validated(self) -> None:
        single_node = (
            "s3-reactive-api-adapter/src/test/features/requirements/single-node.feature",
            "GetBucketTagging returns the configured tag set",
            {"@functional-requirement", "@implemented-and-validated", "@webclient-required", "@awscli-required"},
            "Scenario: GetBucketTagging returns the configured tag set\n"
            "  When GetBucketTagging is requested\n"
            "  Then the tag set matches",
        )
        restart = (
            "s3-reactive-api-adapter/src/test/features/requirements/durability.feature",
            "GetBucketTagging survives full process restart",
            {"@functional-requirement", "@implemented-and-validated", "@ep2-full-process-restart"},
            "Scenario: GetBucketTagging survives full process restart\n"
            "  When GetBucketTagging is requested\n"
            "  Then the tag set matches after restart",
        )
        status, modes, _ = GENERATOR.evidence_for("GetBucketTagging", [single_node, restart])
        self.assertEqual("implemented-and-validated", status)
        self.assertIn("full process restart", modes)


if __name__ == "__main__":
    unittest.main()
