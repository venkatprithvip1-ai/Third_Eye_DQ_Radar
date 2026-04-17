from runner.data_reader import SparkSessionManager, DataReader
from checkers.all_checkers import (
    PrimaryKeyChecker, MandatoryFieldChecker,
    ValueRangeChecker, AllowedValuesChecker,
    WhitespaceChecker, DataTypeChecker
)

spark  = SparkSessionManager.get_session()
reader = DataReader(spark)
df     = reader.read("data/employees.csv", "csv")

print("\n" + "="*60)
print("       RUNNING CHECKER TESTS")
print("="*60)

tests = [
    PrimaryKeyChecker(df, "employee_id", "critical", "employees"),
    MandatoryFieldChecker(df, "name", "high", "employees"),
    ValueRangeChecker(df, "salary", "high", "employees",
        {"param1": "10000", "param2": "500000"}),
    AllowedValuesChecker(df, "dept", "medium", "employees",
        {"param3": "HR|IT|Finance"}),
    WhitespaceChecker(df, "name", "low", "employees"),
    DataTypeChecker(df, "salary", "high", "employees",
        {"param1": "integer"}),
]

for checker in tests:
    result = checker.run()
    icon = "✅" if result.status == "PASS" else "❌"
    print(f"{icon} {result.check_name:<25} | {result.status:<5} | violations: {result.violations:<5} | {result.message}")

SparkSessionManager.stop()
