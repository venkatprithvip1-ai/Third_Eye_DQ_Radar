# reports/json_export.py
# Exports CheckResult objects to JSON file
# Useful for downstream pipelines and dashboards

import json
import os
from datetime import datetime
from core.base import CheckResult


class JsonExporter:
    """
    Exports all results to a JSON file.

    Simple English:
        Saves all check results as a JSON file
        so other systems can read and process them.
    """

    def __init__(self, results: list, dataset: str):
        self.results  = results
        self.dataset  = dataset
        self.run_time = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        os.makedirs("reports", exist_ok=True)

    def export(self) -> str:
        """Saves results to JSON file and returns filename"""

        data = {
            "dataset"  : self.dataset,
            "run_time" : self.run_time,
            "summary"  : {
                "total"  : len(self.results),
                "passed" : sum(1 for r in self.results if r.status == "PASS"),
                "failed" : sum(1 for r in self.results if r.status == "FAIL"),
                "errors" : sum(1 for r in self.results if r.status == "ERROR"),
            },
            "results" : [
                {
                    "check_name" : r.check_name,
                    "column"     : r.column,
                    "status"     : r.status,
                    "violations" : r.violations,
                    "severity"   : r.severity,
                    "dataset"    : r.dataset,
                    "message"    : r.message,
                }
                for r in self.results
            ]
        }

        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        filename  = f"reports/dq_results_{self.dataset}_{timestamp}.json"

        with open(filename, "w") as f:
            json.dump(data, f, indent=2)

        print(f"📦 JSON export saved: {filename}")
        return filename
