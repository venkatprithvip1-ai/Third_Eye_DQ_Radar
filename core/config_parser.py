# core/config_parser.py
# This file reads your CSV config and converts each row into a Rule object
# Think of it as the "translator" between Excel/CSV and Python

import pandas as pd
from core.base import Rule


class ConfigParser:
    """
    Reads the rules CSV file and returns a list of Rule objects.
    
    Simple English:
        - Open rules_employees.csv
        - Read each row
        - Convert each row into a Rule object
        - Skip rows where active = N
        - Return the list of rules
    """

    def __init__(self, rules_file: str):
        """
        rules_file = path to your CSV config
        Example: config/rules_employees.csv
        """
        self.rules_file = rules_file

    def parse(self) -> list:
        """
        Reads the CSV and returns a list of Rule objects.
        Only returns ACTIVE rules (where active = Y)
        """
        rules = []

        try:
            # Step 1: Read the CSV file using pandas
            df = pd.read_csv(self.rules_file)

            # Step 2: Clean column names - remove accidental spaces
            df.columns = df.columns.str.strip()

            # Step 3: Fill empty cells with empty string
            df = df.fillna("")

            print(f"📋 Loaded {len(df)} rules from {self.rules_file}")

            # Step 4: Loop through each row and create a Rule object
            for _, row in df.iterrows():

                rule = Rule(
                    dataset_name = str(row["dataset_name"]).strip(),
                    column_name  = str(row["column_name"]).strip(),
                    check_type   = str(row["check_type"]).strip(),
                    params       = {
                        "param1": str(row.get("param1", "")).strip(),
                        "param2": str(row.get("param2", "")).strip(),
                        "param3": str(row.get("param3", "")).strip(),
                    },
                    severity    = str(row.get("severity", "medium")).strip(),
                    active      = str(row.get("active", "Y")).strip(),
                    description = str(row.get("description", "")).strip(),
                )

                # Step 5: Only add active rules
                if rule.is_active():
                    rules.append(rule)
                else:
                    print(f"⏭️  Skipping inactive rule: {rule.check_type} on {rule.column_name}")

        except FileNotFoundError:
            print(f"❌ Config file not found: {self.rules_file}")

        except Exception as e:
            print(f"❌ Error reading config: {e}")

        print(f"✅ {len(rules)} active rules ready to run")
        return rules


class DatasetRegistry:
    """
    Reads config/datasets.csv to find:
        - Where the data file lives
        - Which rules CSV to use
    
    Simple English:
        You give it a dataset name like "employees"
        It tells you:
            - data file  = data/employees.csv
            - rules file = config/rules_employees.csv
    """

    def __init__(self, registry_file: str = "config/datasets.csv"):
        self.registry_file = registry_file

    def get_dataset_info(self, dataset_name: str) -> dict:
        """
        Returns file_path, format, and rules_config for a dataset.
        """
        try:
            df = pd.read_csv(self.registry_file)
            df.columns = df.columns.str.strip()
            df = df.fillna("")

            # Find the row matching dataset_name
            match = df[df["dataset_name"] == dataset_name]

            if match.empty:
                print(f"❌ Dataset '{dataset_name}' not found in registry")
                return {}

            row = match.iloc[0]
            return {
                "dataset_name" : row["dataset_name"],
                "file_path"    : row["file_path"],
                "format"       : row["format"],
                "rules_config" : row["rules_config"],
            }

        except FileNotFoundError:
            print(f"❌ Registry file not found: {self.registry_file}")
            return {}
