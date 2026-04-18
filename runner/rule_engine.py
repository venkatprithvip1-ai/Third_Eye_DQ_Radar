# runner/rule_engine.py
# The brain of the framework
# Connects Rules → Checkers → Results

from pyspark.sql import DataFrame
from core.base import Rule, CheckResult
from checkers.all_checkers import (
    PrimaryKeyChecker,
    MandatoryFieldChecker,
    DataTypeChecker,
    ValueRangeChecker,
    AllowedValuesChecker,
    PatternChecker,
    UniquenessChecker,
    LengthChecker,
    WhitespaceChecker,
    CaseChecker,
    CompletenessChecker,
    FreshnessChecker,
    DefaultValuesChecker,
    OutlierChecker,
    PrecisionChecker,
    SpecialCharsChecker,
    ConsistencyChecker,
    CrossColumnChecker,
    ReferentialIntegrityChecker,
    NegativeValueChecker,
)


# ============================================================
# CHECKER REGISTRY
# Maps check_type string → Checker class
# This is the heart of the design!
# ============================================================
CHECKER_REGISTRY = {
    "primary_key"            : PrimaryKeyChecker,
    "mandatory"              : MandatoryFieldChecker,
    "data_type"              : DataTypeChecker,
    "value_range"            : ValueRangeChecker,
    "allowed_values"         : AllowedValuesChecker,
    "pattern"                : PatternChecker,
    "uniqueness"             : UniquenessChecker,
    "length"                 : LengthChecker,
    "whitespace"             : WhitespaceChecker,
    "case"                   : CaseChecker,
    "completeness"           : CompletenessChecker,
    "freshness"              : FreshnessChecker,
    "default_values"         : DefaultValuesChecker,
    "outlier"                : OutlierChecker,
    "precision"              : PrecisionChecker,
    "special_chars"          : SpecialCharsChecker,
    "consistency"            : ConsistencyChecker,
    "cross_column"           : CrossColumnChecker,
    "referential_integrity"  : ReferentialIntegrityChecker,
    "negative_value"         : NegativeValueChecker, 
}


class RuleEngine:
    """
    The engine that runs all rules against your data.

    Simple English:
        - You give it a DataFrame and a list of Rules
        - For each Rule it finds the right Checker class
        - Runs the checker and collects the result
        - If a checker crashes it records ERROR and moves on
        - Returns all results at the end
    """

    def __init__(self, df: DataFrame, dataset_name: str):
        self.df           = df
        self.dataset_name = dataset_name
        self.results      = []

    def run(self, rules: list) -> list:
        """
        Runs all rules and returns list of CheckResult objects.

        Args:
            rules : list of Rule objects from ConfigParser

        Returns:
            list of CheckResult objects — one per rule
        """
        total  = len(rules)
        passed = 0
        failed = 0
        errors = 0

        print(f"\n{'='*60}")
        print(f"  Running {total} rules on dataset: {self.dataset_name}")
        print(f"{'='*60}")

        for i, rule in enumerate(rules, 1):

            print(f"\n[{i}/{total}] {rule.check_type} → {rule.column_name}")

            # Step 1: Find the right checker class
            checker_class = CHECKER_REGISTRY.get(rule.check_type)

            # Step 2: If check_type not found → SKIP it
            if not checker_class:
                result = CheckResult(
                    check_name = rule.check_type,
                    column     = rule.column_name,
                    status     = "SKIP",
                    violations = 0,
                    severity   = rule.severity,
                    dataset    = self.dataset_name,
                    message    = f"Unknown check type: {rule.check_type}"
                )
                self.results.append(result)
                print(f"  ⏭️  SKIP — unknown check type")
                continue

            # Step 3: Run the checker — wrap in try/except
            # so ONE broken checker never stops the whole run
            try:
                checker = checker_class(
                    df       = self.df,
                    column   = rule.column_name,
                    severity = rule.severity,
                    dataset  = self.dataset_name,
                    params   = rule.params,
                )
                result = checker.run()

            except Exception as e:
                result = CheckResult(
                    check_name = rule.check_type,
                    column     = rule.column_name,
                    status     = "ERROR",
                    violations = 0,
                    severity   = rule.severity,
                    dataset    = self.dataset_name,
                    message    = f"Checker crashed: {str(e)}"
                )
                errors += 1
                print(f"  💥 ERROR — {str(e)}")

            # Step 4: Track counts
            if result.status == "PASS":
                passed += 1
                print(f"  ✅ PASS")
            elif result.status == "FAIL":
                failed += 1
                print(f"  ❌ FAIL — {result.violations} violations")
            elif result.status == "ERROR":
                errors += 1

            self.results.append(result)

        # Step 5: Print summary
        print(f"\n{'='*60}")
        print(f"  SUMMARY: {passed} PASS | {failed} FAIL | {errors} ERROR")
        print(f"{'='*60}\n")

        return self.results
