from runner.data_reader import SparkSessionManager, DataReader
from runner.rule_engine import RuleEngine
from core.config_parser import ConfigParser, DatasetRegistry
from reports.html_report import ReportBuilder
from reports.json_export import JsonExporter

# Step 1: Start Spark
spark = SparkSessionManager.get_session()

# Step 2: Load everything
registry = DatasetRegistry()
info     = registry.get_dataset_info("employees")
reader   = DataReader(spark)
df       = reader.read(info["file_path"], info["format"])
parser   = ConfigParser(info["rules_config"])
rules    = parser.parse()

# Step 3: Run engine
engine  = RuleEngine(df, "employees")
results = engine.run(rules)

# Step 4: Generate reports
reporter = ReportBuilder(results, "employees")
reporter.print_console()
html_file = reporter.build_html()

exporter  = JsonExporter(results, "employees")
json_file = exporter.export()

print(f"\n🎉 Done! Open this file in your browser:")
print(f"   {html_file}")

SparkSessionManager.stop()
