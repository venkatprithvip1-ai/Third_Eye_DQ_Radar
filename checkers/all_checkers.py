# checkers/all_checkers.py
# All 19 DQ checker classes
# Each class checks ONE specific rule using PySpark

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from core.base import CheckResult


# ============================================================
# BASE CHECKER — all checkers inherit from this
# ============================================================
class BaseChecker:
    """
    Parent class for all checkers.
    Every checker gets df, column, severity, dataset, params.
    Every checker must implement the run() method.
    """
    def __init__(self, df: DataFrame, column: str,
                 severity: str = "medium",
                 dataset: str = "",
                 params: dict = None):
        self.df       = df
        self.column   = column
        self.severity = severity
        self.dataset  = dataset
        self.params   = params or {}

    def run(self) -> CheckResult:
        raise NotImplementedError("Each checker must implement run()")

    def _result(self, check_name, status, violations=0, message=""):
        return CheckResult(
            check_name = check_name,
            column     = self.column,
            status     = status,
            violations = violations,
            severity   = self.severity,
            dataset    = self.dataset,
            message    = message
        )


# ============================================================
# 1. PRIMARY KEY CHECKER
# Checks: no NULLs AND no duplicate values
# ============================================================
class PrimaryKeyChecker(BaseChecker):
    """
    Simple English:
        A primary key column must have:
        1. No NULL values
        2. No duplicate values
        Example: employee_id must be unique and never empty
    """
    def run(self) -> CheckResult:
        try:
            total     = self.df.count()
            null_count = self.df.filter(
                F.col(self.column).isNull()
            ).count()

            dup_count = total - self.df.select(
                self.column
            ).distinct().count()

            violations = null_count + dup_count

            if violations == 0:
                return self._result("Primary Key", "PASS", 0,
                    f"Column {self.column} has no nulls or duplicates")
            else:
                return self._result("Primary Key", "FAIL", violations,
                    f"{null_count} nulls + {dup_count} duplicates in {self.column}")

        except Exception as e:
            return self._result("Primary Key", "ERROR", 0, str(e))


# ============================================================
# 2. MANDATORY FIELD CHECKER
# Checks: column must not have any NULL values
# ============================================================
class MandatoryFieldChecker(BaseChecker):
    """
    Simple English:
        Column must always have a value — never empty/NULL
        Example: name column must always be filled
    """
    def run(self) -> CheckResult:
        try:
            violations = self.df.filter(
                F.col(self.column).isNull()
            ).count()

            if violations == 0:
                return self._result("Mandatory", "PASS", 0,
                    f"Column {self.column} has no nulls")
            else:
                return self._result("Mandatory", "FAIL", violations,
                    f"{violations} null values found in {self.column}")

        except Exception as e:
            return self._result("Mandatory", "ERROR", 0, str(e))


# ============================================================
# 3. DATA TYPE CHECKER
# Checks: all values can be cast to expected type
# ============================================================
class DataTypeChecker(BaseChecker):
    """
    Simple English:
        Checks if a column contains the right type of data
        Example: salary column must contain numbers not text
        Supported types: integer, float, date, boolean
    """
    def run(self) -> CheckResult:
        try:
            expected_type = self.params.get("param1", "").lower()

            if expected_type == "integer":
                bad_rows = self.df.filter(
                    F.col(self.column).isNotNull() &
                    F.col(self.column).cast("integer").isNull()
                ).count()

            elif expected_type == "float":
                bad_rows = self.df.filter(
                    F.col(self.column).isNotNull() &
                    F.col(self.column).cast("float").isNull()
                ).count()

            elif expected_type == "date":
                date_fmt = self.params.get("param2", "yyyy-MM-dd")
                bad_rows = self.df.filter(
                    F.col(self.column).isNotNull() &
                    F.to_date(F.col(self.column), date_fmt).isNull()
                ).count()

            elif expected_type == "boolean":
                valid = ["true", "false", "1", "0", "yes", "no"]
                bad_rows = self.df.filter(
                    F.col(self.column).isNotNull() &
                    ~F.lower(F.col(self.column)).isin(valid)
                ).count()

            else:
                return self._result("Data Type", "SKIP", 0,
                    f"Unsupported type: {expected_type}")

            if bad_rows == 0:
                return self._result("Data Type", "PASS", 0,
                    f"All values in {self.column} are valid {expected_type}")
            else:
                return self._result("Data Type", "FAIL", bad_rows,
                    f"{bad_rows} values in {self.column} are not valid {expected_type}")

        except Exception as e:
            return self._result("Data Type", "ERROR", 0, str(e))


# ============================================================
# 4. VALUE RANGE CHECKER
# Checks: numeric values fall between min and max
# ============================================================
class ValueRangeChecker(BaseChecker):
    """
    Simple English:
        Checks if numbers are within allowed range
        Example: salary must be between 10000 and 500000
        param1 = minimum value
        param2 = maximum value
    """
    def run(self) -> CheckResult:
        try:
            min_val = float(self.params.get("param1", 0))
            max_val = float(self.params.get("param2", 999999999))

            violations = self.df.filter(
                F.col(self.column).isNotNull() &
                (
                    (F.col(self.column).cast("float") < min_val) |
                    (F.col(self.column).cast("float") > max_val)
                )
            ).count()

            if violations == 0:
                return self._result("Value Range", "PASS", 0,
                    f"{self.column} values are within {min_val} - {max_val}")
            else:
                return self._result("Value Range", "FAIL", violations,
                    f"{violations} rows in {self.column} outside range {min_val}-{max_val}")

        except Exception as e:
            return self._result("Value Range", "ERROR", 0, str(e))


# ============================================================
# 5. ALLOWED VALUES CHECKER
# Checks: values belong to a fixed allowed list
# ============================================================
class AllowedValuesChecker(BaseChecker):
    """
    Simple English:
        Checks if values are from an approved list
        Example: dept must be HR, IT, or Finance only
        param3 = pipe separated list e.g. HR|IT|Finance
    """
    def run(self) -> CheckResult:
        try:
            allowed_str = self.params.get("param3", "")
            allowed     = [v.strip() for v in allowed_str.split("|") if v.strip()]

            if not allowed:
                return self._result("Allowed Values", "SKIP", 0,
                    "No allowed values provided in param3")

            violations = self.df.filter(
                F.col(self.column).isNotNull() &
                ~F.col(self.column).isin(allowed)
            ).count()

            if violations == 0:
                return self._result("Allowed Values", "PASS", 0,
                    f"All values in {self.column} are in allowed list")
            else:
                return self._result("Allowed Values", "FAIL", violations,
                    f"{violations} rows in {self.column} have invalid values. Allowed: {allowed}")

        except Exception as e:
            return self._result("Allowed Values", "ERROR", 0, str(e))


# ============================================================
# 6. PATTERN CHECKER
# Checks: values match a regular expression
# ============================================================
class PatternChecker(BaseChecker):
    """
    Simple English:
        Checks if values match a pattern (regex)
        Example: email must look like xxx@xxx.xx
        param3 = regex pattern
    """
    def run(self) -> CheckResult:
        try:
            pattern = self.params.get("param3", "")

            if not pattern:
                return self._result("Pattern", "SKIP", 0,
                    "No pattern provided in param3")

            violations = self.df.filter(
                F.col(self.column).isNotNull() &
                ~F.col(self.column).rlike(pattern)
            ).count()

            if violations == 0:
                return self._result("Pattern", "PASS", 0,
                    f"All values in {self.column} match pattern")
            else:
                return self._result("Pattern", "FAIL", violations,
                    f"{violations} rows in {self.column} do not match pattern")

        except Exception as e:
            return self._result("Pattern", "ERROR", 0, str(e))


# ============================================================
# 7. UNIQUENESS CHECKER
# Checks: column has no duplicate values
# ============================================================
class UniquenessChecker(BaseChecker):
    """
    Simple English:
        Checks if all values in a column are unique
        Example: email must be unique across all rows
    """
    def run(self) -> CheckResult:
        try:
            total    = self.df.count()
            distinct = self.df.select(self.column).distinct().count()
            violations = total - distinct

            if violations == 0:
                return self._result("Uniqueness", "PASS", 0,
                    f"All values in {self.column} are unique")
            else:
                return self._result("Uniqueness", "FAIL", violations,
                    f"{violations} duplicate values found in {self.column}")

        except Exception as e:
            return self._result("Uniqueness", "ERROR", 0, str(e))


# ============================================================
# 8. LENGTH CHECKER
# Checks: string length within min/max characters
# ============================================================
class LengthChecker(BaseChecker):
    """
    Simple English:
        Checks if text length is within allowed range
        Example: phone number must be exactly 10 characters
        param1 = minimum length
        param2 = maximum length
    """
    def run(self) -> CheckResult:
        try:
            min_len = int(self.params.get("param1", 0))
            max_len = int(self.params.get("param2", 9999))

            violations = self.df.filter(
                F.col(self.column).isNotNull() &
                (
                    (F.length(F.col(self.column)) < min_len) |
                    (F.length(F.col(self.column)) > max_len)
                )
            ).count()

            if violations == 0:
                return self._result("Length", "PASS", 0,
                    f"All values in {self.column} are within length {min_len}-{max_len}")
            else:
                return self._result("Length", "FAIL", violations,
                    f"{violations} rows in {self.column} have invalid length")

        except Exception as e:
            return self._result("Length", "ERROR", 0, str(e))


# ============================================================
# 9. WHITESPACE CHECKER
# Checks: no leading or trailing spaces
# ============================================================
class WhitespaceChecker(BaseChecker):
    """
    Simple English:
        Checks if values have extra spaces at start or end
        Example: "  John  " is bad — should be "John"
    """
    def run(self) -> CheckResult:
        try:
            violations = self.df.filter(
                F.col(self.column).isNotNull() &
                (F.col(self.column) != F.trim(F.col(self.column)))
            ).count()

            if violations == 0:
                return self._result("Whitespace", "PASS", 0,
                    f"No leading/trailing spaces in {self.column}")
            else:
                return self._result("Whitespace", "FAIL", violations,
                    f"{violations} rows in {self.column} have leading/trailing spaces")

        except Exception as e:
            return self._result("Whitespace", "ERROR", 0, str(e))


# ============================================================
# 10. CASE CHECKER
# Checks: values must be UPPER, lower, or Title case
# ============================================================
class CaseChecker(BaseChecker):
    """
    Simple English:
        Checks if text follows the required case format
        Example: dept values must all be UPPERCASE
        param1 = upper / lower / title
    """
    def run(self) -> CheckResult:
        try:
            expected_case = self.params.get("param1", "").lower()

            if expected_case == "upper":
                violations = self.df.filter(
                    F.col(self.column).isNotNull() &
                    (F.col(self.column) != F.upper(F.col(self.column)))
                ).count()

            elif expected_case == "lower":
                violations = self.df.filter(
                    F.col(self.column).isNotNull() &
                    (F.col(self.column) != F.lower(F.col(self.column)))
                ).count()

            elif expected_case == "title":
                violations = self.df.filter(
                    F.col(self.column).isNotNull() &
                    (F.col(self.column) != F.initcap(F.col(self.column)))
                ).count()

            else:
                return self._result("Case", "SKIP", 0,
                    f"Unknown case type: {expected_case}")

            if violations == 0:
                return self._result("Case", "PASS", 0,
                    f"All values in {self.column} follow {expected_case} case")
            else:
                return self._result("Case", "FAIL", violations,
                    f"{violations} rows in {self.column} do not follow {expected_case} case")

        except Exception as e:
            return self._result("Case", "ERROR", 0, str(e))


# ============================================================
# 11. COMPLETENESS CHECKER
# Checks: at least X% of values must be non-null
# ============================================================
class CompletenessChecker(BaseChecker):
    """
    Simple English:
        Checks what % of rows have a value (not NULL)
        Example: bonus column must be at least 90% filled
        param1 = minimum percentage required
    """
    def run(self) -> CheckResult:
        try:
            min_pct    = float(self.params.get("param1", 100))
            total      = self.df.count()
            non_null   = self.df.filter(
                F.col(self.column).isNotNull()
            ).count()

            actual_pct = (non_null / total * 100) if total > 0 else 0
            violations = total - non_null

            if actual_pct >= min_pct:
                return self._result("Completeness", "PASS", 0,
                    f"{self.column} is {actual_pct:.1f}% complete (required: {min_pct}%)")
            else:
                return self._result("Completeness", "FAIL", violations,
                    f"{self.column} is only {actual_pct:.1f}% complete (required: {min_pct}%)")

        except Exception as e:
            return self._result("Completeness", "ERROR", 0, str(e))


# ============================================================
# 12. FRESHNESS CHECKER
# Checks: date values are not older than N days
# ============================================================
class FreshnessChecker(BaseChecker):
    """
    Simple English:
        Checks if dates are recent enough
        Example: hire_date must be within last 30 days
        param1 = max allowed days old
        param2 = date format e.g. yyyy-MM-dd
    """
    def run(self) -> CheckResult:
        try:
            max_days = int(self.params.get("param1", 30))
            date_fmt = self.params.get("param2", "yyyy-MM-dd")

            violations = self.df.filter(
                F.col(self.column).isNotNull() &
                (
                    F.datediff(
                        F.current_date(),
                        F.to_date(F.col(self.column), date_fmt)
                    ) > max_days
                )
            ).count()

            if violations == 0:
                return self._result("Freshness", "PASS", 0,
                    f"All dates in {self.column} are within {max_days} days")
            else:
                return self._result("Freshness", "FAIL", violations,
                    f"{violations} rows in {self.column} are older than {max_days} days")

        except Exception as e:
            return self._result("Freshness", "ERROR", 0, str(e))


# ============================================================
# 13. DEFAULT VALUES CHECKER
# Checks: no placeholder junk like N/A, null, test
# ============================================================
class DefaultValuesChecker(BaseChecker):
    """
    Simple English:
        Checks for fake/placeholder data that people put in
        Example: name must not contain N/A or unknown or test
        param3 = pipe separated bad values e.g. N/A|unknown|test
    """
    def run(self) -> CheckResult:
        try:
            bad_str = self.params.get("param3", "")
            bad_vals = [v.strip().lower() for v in bad_str.split("|") if v.strip()]

            if not bad_vals:
                return self._result("Default Values", "SKIP", 0,
                    "No bad values provided in param3")

            violations = self.df.filter(
                F.col(self.column).isNotNull() &
                F.lower(F.col(self.column)).isin(bad_vals)
            ).count()

            if violations == 0:
                return self._result("Default Values", "PASS", 0,
                    f"No placeholder values found in {self.column}")
            else:
                return self._result("Default Values", "FAIL", violations,
                    f"{violations} rows in {self.column} contain placeholder values")

        except Exception as e:
            return self._result("Default Values", "ERROR", 0, str(e))


# ============================================================
# 14. OUTLIER CHECKER
# Checks: no statistical outliers using IQR method
# ============================================================
class OutlierChecker(BaseChecker):
    """
    Simple English:
        Checks for extreme values using statistics
        IQR method = anything too far from the middle is an outlier
        Example: salary of 50,000,000 is clearly an outlier
    """
    def run(self) -> CheckResult:
        try:
            quantiles = self.df.filter(
                F.col(self.column).isNotNull()
            ).approxQuantile(self.column, [0.25, 0.75], 0.05)

            if len(quantiles) < 2:
                return self._result("Outlier", "SKIP", 0,
                    "Not enough data to calculate outliers")

            q1, q3 = quantiles
            iqr     = q3 - q1
            lower   = q1 - 1.5 * iqr
            upper   = q3 + 1.5 * iqr

            violations = self.df.filter(
                F.col(self.column).isNotNull() &
                (
                    (F.col(self.column).cast("float") < lower) |
                    (F.col(self.column).cast("float") > upper)
                )
            ).count()

            if violations == 0:
                return self._result("Outlier", "PASS", 0,
                    f"No outliers found in {self.column}")
            else:
                return self._result("Outlier", "FAIL", violations,
                    f"{violations} outliers found in {self.column} (range: {lower:.2f}-{upper:.2f})")

        except Exception as e:
            return self._result("Outlier", "ERROR", 0, str(e))


# ============================================================
# 15. PRECISION CHECKER
# Checks: decimal places within allowed scale
# ============================================================
class PrecisionChecker(BaseChecker):
    """
    Simple English:
        Checks if decimal numbers have too many decimal places
        Example: price must have max 2 decimal places
        param1 = max decimal places allowed
    """
    def run(self) -> CheckResult:
        try:
            max_scale = int(self.params.get("param1", 2))

            violations = self.df.filter(
                F.col(self.column).isNotNull() &
                (
                    F.length(
                        F.regexp_extract(
                            F.col(self.column).cast("string"),
                            r"\.(\d+)$", 1
                        )
                    ) > max_scale
                )
            ).count()

            if violations == 0:
                return self._result("Precision", "PASS", 0,
                    f"All values in {self.column} have at most {max_scale} decimal places")
            else:
                return self._result("Precision", "FAIL", violations,
                    f"{violations} rows in {self.column} exceed {max_scale} decimal places")

        except Exception as e:
            return self._result("Precision", "ERROR", 0, str(e))


# ============================================================
# 16. SPECIAL CHARACTERS CHECKER
# Checks: no unexpected special characters
# ============================================================
class SpecialCharsChecker(BaseChecker):
    """
    Simple English:
        Checks if text contains special characters like @#$%
        Example: customer name must not have @#$%
    """
    def run(self) -> CheckResult:
        try:
            violations = self.df.filter(
                F.col(self.column).isNotNull() &
                F.col(self.column).rlike(r"[^a-zA-Z0-9\s\-_.,]")
            ).count()

            if violations == 0:
                return self._result("Special Chars", "PASS", 0,
                    f"No special characters found in {self.column}")
            else:
                return self._result("Special Chars", "FAIL", violations,
                    f"{violations} rows in {self.column} contain special characters")

        except Exception as e:
            return self._result("Special Chars", "ERROR", 0, str(e))


# ============================================================
# 17. CONSISTENCY CHECKER
# Checks: row-level rule between two columns
# ============================================================
class ConsistencyChecker(BaseChecker):
    """
    Simple English:
        Checks a relationship between two columns in same row
        Example: end_date must be after start_date
        param3 = SQL expression that must be TRUE
    """
    def run(self) -> CheckResult:
        try:
            expression = self.params.get("param3", "")

            if not expression:
                return self._result("Consistency", "SKIP", 0,
                    "No expression provided in param3")

            violations = self.df.filter(
                ~F.expr(expression)
            ).count()

            if violations == 0:
                return self._result("Consistency", "PASS", 0,
                    f"All rows pass consistency rule: {expression}")
            else:
                return self._result("Consistency", "FAIL", violations,
                    f"{violations} rows fail consistency rule: {expression}")

        except Exception as e:
            return self._result("Consistency", "ERROR", 0, str(e))


# ============================================================
# 18. CROSS COLUMN CHECKER
# Checks: math/logic relationship between columns
# ============================================================
class CrossColumnChecker(BaseChecker):
    """
    Simple English:
        Checks a math relationship between columns
        Example: total must equal qty * unit_price
        param3 = SQL expression that must be TRUE
    """
    def run(self) -> CheckResult:
        try:
            expression = self.params.get("param3", "")

            if not expression:
                return self._result("Cross Column", "SKIP", 0,
                    "No expression provided in param3")

            violations = self.df.filter(
                ~F.expr(expression)
            ).count()

            if violations == 0:
                return self._result("Cross Column", "PASS", 0,
                    f"All rows pass cross column rule: {expression}")
            else:
                return self._result("Cross Column", "FAIL", violations,
                    f"{violations} rows fail cross column rule: {expression}")

        except Exception as e:
            return self._result("Cross Column", "ERROR", 0, str(e))


# ============================================================
# 19. REFERENTIAL INTEGRITY CHECKER
# Checks: FK values exist in reference list
# ============================================================
class ReferentialIntegrityChecker(BaseChecker):
    """
    Simple English:
        Checks if values exist in a master/reference list
        Example: dept_id must exist in the dept master list
        param3 = pipe separated valid values
    """
    def run(self) -> CheckResult:
        try:
            ref_str = self.params.get("param3", "")
            ref_vals = [v.strip() for v in ref_str.split("|") if v.strip()]

            if not ref_vals:
                return self._result("Referential Integrity", "SKIP", 0,
                    "No reference values provided in param3")

            violations = self.df.filter(
                F.col(self.column).isNotNull() &
                ~F.col(self.column).isin(ref_vals)
            ).count()

            if violations == 0:
                return self._result("Referential Integrity", "PASS", 0,
                    f"All values in {self.column} exist in reference list")
            else:
                return self._result("Referential Integrity", "FAIL", violations,
                    f"{violations} rows in {self.column} not found in reference list")

        except Exception as e:
            return self._result("Referential Integrity", "ERROR", 0, str(e))

# ============================================================
# 20. NEGATIVE VALUE CHECKER
# Checks: Checks if a numeric column contains negative values
# example: age cannot be negative, salary cannot be negative
# ============================================================
class NegativeValueChecker(BaseChecker):
    """
    Simple English:
        Checks if a numeric column contains negative values
        Example: age cannot be negative, salary cannot be negative
    """
    def run(self) -> CheckResult:
        try:
            violations = self.df.filter(
                (F.col(self.column).isNotNull()) & 
                (F.col(self.column).cast("float") < 0)
            ).count()

            if violations == 0:
                return self._result("Negative Value", "PASS", 0,
                    f"No negative values found in {self.column}")
            else:
                return self._result("Negative Value", "FAIL", violations,
                    f"{violations} rows in {self.column} contain negative values")

        except Exception as e:
            return self._result("Negative Value", "ERROR", 0, str(e))