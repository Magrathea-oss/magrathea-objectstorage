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
        absent = (
            "s3-reactive-api-adapter/src/test/features/requirements/absent.feature",
            "DeleteObjectTagging does not support a separately declared behavior",
            {"@functional-requirement", "@absent"},
            "Scenario: DeleteObjectTagging has a separately absent behavior\n"
            "  When DeleteObjectTagging is requested\n"
            "  Then that behavior is not available",
        )

        status, _, _ = GENERATOR.evidence_for(
            "DeleteObjectTagging", [validated, absent])

        self.assertEqual("partial", status)


if __name__ == "__main__":
    unittest.main()
