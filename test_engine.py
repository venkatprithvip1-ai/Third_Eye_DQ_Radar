from runner.data_reader import SparkSessionManager, DataReader
from runner.rule_engine import RuleEngine
from core.config_parser import ConfigParser, DatasetRegistry

# Step 1: Start Spark
spark = SparkSessionManager.get_session()

# Step 2: Load dataset info
registry = DatasetRegistry()
info     = registry.get_dataset_info("employees")

# Step 3: Load data
reader = DataReader(spark)
df     = reader.read(info["file_path"], info["format"])

# Step 4: Load rules
parser = ConfigParser(info["rules_config"])
rules  = parser.parse()

# Step 5: Run the engine
engine  = RuleEngine(df, "employees")
results = engine.run(rules)

# Step 6: Print final results table
print(f"\n{'CHECK':<25} {'COLUMN':<15} {'STATUS':<8} {'VIOLATIONS':<12} {'SEVERITY'}")
print("-" * 75)
for r in results:
    icon = "✅" if r.status == "PASS" else "❌" if r.status == "FAIL" else "⚠️ "
    print(f"{icon} {r.check_name:<23} {r.column:<15} {r.status:<8} {r.violations:<12} {r.severity}")

SparkSessionManager.stop()
