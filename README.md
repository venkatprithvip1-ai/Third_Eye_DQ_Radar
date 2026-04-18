
# 👁️ Third Eye DQ Radar

> CSV-Config Driven Data Quality Framework built with PySpark

![Python](https://img.shields.io/badge/Python-3.9+-blue)
![PySpark](https://img.shields.io/badge/PySpark-3.5.0-orange)
![License](https://img.shields.io/badge/License-MIT-green)

---

## 🚀 What is this?

**Third Eye DQ Radar** is a production-grade Data Quality framework where
all rules are driven by a simple CSV config file.

- ✅ **Zero code changes** needed to add or modify rules — just update the CSV
- ✅ **19 built-in checkers** covering all common DQ scenarios
- ✅ **PySpark powered** — handles millions of rows efficiently
- ✅ **Beautiful HTML reports** + JSON export for downstream pipelines
- ✅ **Business Analyst friendly** — rules managed in Excel/CSV

---

## 🏗️ Architecture

CSV Config File
↓
ConfigParser → Rule objects
↓
DataReader → PySpark DataFrame
↓
RuleEngine → 19 Checkers
↓
ReportBuilder → HTML + JSON

---

## 📁 Project Structure

---

## 📁 Project Structure
Third_Eye_DQ_Radar/
├── main.py                      ← Entry point
├── requirements.txt             ← Dependencies
├── config/
│   ├── datasets.csv             ← Dataset registry
│   └── rules_employees.csv      ← DQ rules config
├── core/
│   ├── base.py                  ← CheckResult + Rule classes
│   └── config_parser.py         ← CSV → Rule objects
├── runner/
│   ├── data_reader.py           ← PySpark data loader
│   └── rule_engine.py           ← Wires rules to checkers
├── checkers/
│   └── all_checkers.py          ← All 19 checker classes
├── reports/
│   ├── html_report.py           ← HTML report generator
│   └── json_export.py           ← JSON export
└── data/
└── employees.csv            ← Sample test data

---

## ⚙️ Setup

```bash
# Clone the repo
git clone https://github.com/venkatprithvip1-ai/Third_Eye_DQ_Radar.git
cd Third_Eye_DQ_Radar

# Create virtual environment
python3 -m venv venv
source venv/bin/activate

# Install dependencies
pip install -r requirements.txt
```

### Prerequisites
- Python 3.9+
- Java 11+ (required for PySpark)
- PySpark 3.5.0

---

## ▶️ Run

```bash
# Run DQ checks on employees dataset
python3 main.py --dataset employees

# Run without saving reports
python3 main.py --dataset employees --no-report

# Run on multiple datasets
python3 main.py --dataset employees orders
```

---

## 📋 Supported Check Types (19 Total)

| Check Type | What It Checks |
|---|---|
| `primary_key` | No NULLs and no duplicates |
| `mandatory` | Column must not have NULLs |
| `data_type` | Values match expected type |
| `value_range` | Numbers within min/max range |
| `allowed_values` | Values from approved list only |
| `pattern` | Values match regex pattern |
| `uniqueness` | No duplicate values |
| `length` | String length within limits |
| `whitespace` | No leading/trailing spaces |
| `case` | UPPER / lower / Title case |
| `completeness` | Minimum % of non-null values |
| `freshness` | Dates not older than N days |
| `default_values` | No placeholder junk values |
| `outlier` | No statistical outliers (IQR) |
| `precision` | Decimal places within scale |
| `special_chars` | No unexpected special chars |
| `consistency` | Row-level column relationship |
| `cross_column` | Math relationship between cols |
| `referential_integrity` | FK values in reference list |

---

## 📊 Sample Output
================================================================================
THIRD EYE DQ RADAR — EMPLOYEES — 2026-04-17 22:27:53
✅ PASS: 3  ❌ FAIL: 3  ⚠️  ERROR: 0  📊 TOTAL: 6
CHECK                     COLUMN          STATUS   VIOLATIONS   SEVERITY
❌ Value Range             salary          FAIL     1            high
❌ Allowed Values          dept            FAIL     1            medium
❌ Whitespace              name            FAIL     1            low
✅ Primary Key             employee_id     PASS     0            critical
✅ Mandatory               name            PASS     0            high
✅ Data Type               salary          PASS     0            high

---

## ➕ Adding a New Dataset

1. Add a row to `config/datasets.csv`
2. Create `config/rules_<newdataset>.csv`
3. Run: `python3 main.py --dataset newdataset`

**No Python code changes needed!**

---

## 🛠️ Tech Stack

| Technology | Purpose |
|---|---|
| PySpark 3.5 | Distributed data processing |
| Python 3.9 | Framework language |
| Pandas | Lightweight config file reading |
| Jinja2 | HTML report templating |
| Pytest | Unit testing |
| Java 11 | PySpark runtime requirement |

---

## 👤 Author

**Venkat Prithvi**
- GitHub: [@venkatprithvip1-ai](https://github.com/venkatprithvip1-ai)

---

## 📄 License

MIT License — feel free to use this project!
EOF
Then push to GitHub:
bashgit add README.md
git commit -m "Add professional README"
git push origin main