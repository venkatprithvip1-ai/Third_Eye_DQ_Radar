# main.py
# Entry point for Third Eye DQ Radar
# Run: python3 main.py --dataset employees

import argparse
import sys
from runner.data_reader import SparkSessionManager, DataReader
from runner.rule_engine import RuleEngine
from core.config_parser import ConfigParser, DatasetRegistry
from reports.html_report import ReportBuilder
from reports.json_export import JsonExporter


def run_dq(dataset_name: str, no_report: bool = False):
    """
    Runs the full DQ pipeline for a given dataset.

    Simple English:
        1. Start Spark
        2. Find the dataset info from registry
        3. Load the data into Spark
        4. Load the rules from CSV config
        5. Run all rules using RuleEngine
        6. Generate HTML + JSON reports
        7. Stop Spark
    """

    print(f"""
╔══════════════════════════════════════════════════════════╗
║           👁️  THIRD EYE DQ RADAR  v1.0                  ║
║           CSV-Config Driven Data Quality Framework       ║
╚══════════════════════════════════════════════════════════╝
    """)

    spark = None

    try:
        # Step 1: Start Spark
        spark = SparkSessionManager.get_session()

        # Step 2: Find dataset info
        registry = DatasetRegistry()
        info     = registry.get_dataset_info(dataset_name)

        if not info:
            print(f"❌ Dataset '{dataset_name}' not found in registry!")
            print(f"   Please add it to config/datasets.csv first.")
            sys.exit(1)

        print(f"\n📌 Dataset    : {info['dataset_name']}")
        print(f"📁 File       : {info['file_path']}")
        print(f"📋 Rules File : {info['rules_config']}")

        # Step 3: Load data into Spark
        reader = DataReader(spark)
        df     = reader.read(info["file_path"], info["format"])

        # Step 4: Load rules from CSV config
        parser = ConfigParser(info["rules_config"])
        rules  = parser.parse()

        if not rules:
            print(f"⚠️  No active rules found for dataset: {dataset_name}")
            sys.exit(0)

        # Step 5: Run all rules
        engine  = RuleEngine(df, dataset_name)
        results = engine.run(rules)

        # Step 6: Generate reports
        reporter = ReportBuilder(results, dataset_name)
        reporter.print_console()

        if not no_report:
            html_file = reporter.build_html()
            json_file = JsonExporter(results, dataset_name).export()

            print(f"\n{'='*60}")
            print(f"  📄 HTML Report : {html_file}")
            print(f"  📦 JSON Export : {json_file}")
            print(f"{'='*60}")

            # Auto open HTML report in browser
            import subprocess
            subprocess.run(["open", html_file])

        # Step 7: Exit with error code if any FAILs found
        failed = sum(1 for r in results if r.status == "FAIL")
        if failed > 0:
            print(f"\n⚠️  {failed} checks failed — review the report!")
            sys.exit(1)
        else:
            print(f"\n🎉 All checks passed!")
            sys.exit(0)

    except KeyboardInterrupt:
        print("\n\n⚠️  Run cancelled by user")
        sys.exit(1)

    except Exception as e:
        print(f"\n❌ Unexpected error: {e}")
        raise

    finally:
        # Always stop Spark cleanly
        SparkSessionManager.stop()


def main():
    """
    CLI entry point.
    Parses command line arguments and runs DQ checks.
    """
    parser = argparse.ArgumentParser(
        description="👁️  Third Eye DQ Radar — CSV-Config Driven Data Quality Framework",
        formatter_class=argparse.RawTextHelpFormatter
    )

    parser.add_argument(
        "--dataset",
        nargs="+",
        required=True,
        help="Dataset name(s) to run checks on\nExample: --dataset employees\nExample: --dataset employees orders"
    )

    parser.add_argument(
        "--no-report",
        action="store_true",
        help="Skip saving HTML and JSON reports"
    )

    args = parser.parse_args()

    # Run for each dataset provided
    for dataset_name in args.dataset:
        print(f"\n🔍 Processing dataset: {dataset_name}")
        run_dq(dataset_name, no_report=args.no_report)


if __name__ == "__main__":
    main()
