# reports/html_report.py
# Generates a beautiful HTML report from CheckResult objects
# Uses Jinja2 templating to create the HTML

import os
from datetime import datetime
from jinja2 import Template
from core.base import CheckResult

HTML_TEMPLATE = """
<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>Third Eye DQ Radar — Report</title>
    <style>
        * { margin: 0; padding: 0; box-sizing: border-box; }
        body {
            font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', sans-serif;
            background: #0f172a;
            color: #e2e8f0;
            padding: 2rem;
        }
        .header {
            text-align: center;
            margin-bottom: 2rem;
            padding: 2rem;
            background: linear-gradient(135deg, #1e293b, #0f172a);
            border-radius: 16px;
            border: 1px solid #334155;
        }
        .header h1 {
            font-size: 2rem;
            color: #38bdf8;
            margin-bottom: 0.5rem;
        }
        .header p {
            color: #94a3b8;
            font-size: 0.9rem;
        }
        .summary-cards {
            display: grid;
            grid-template-columns: repeat(4, 1fr);
            gap: 1rem;
            margin-bottom: 2rem;
        }
        .card {
            padding: 1.5rem;
            border-radius: 12px;
            text-align: center;
            border: 1px solid #334155;
        }
        .card-total   { background: #1e293b; }
        .card-pass    { background: #052e16; border-color: #16a34a; }
        .card-fail    { background: #2d0a0a; border-color: #dc2626; }
        .card-error   { background: #2d1f0a; border-color: #d97706; }
        .card h2 { font-size: 2.5rem; font-weight: 700; }
        .card p  { font-size: 0.85rem; color: #94a3b8; margin-top: 0.25rem; }
        .total-num  { color: #38bdf8; }
        .pass-num   { color: #4ade80; }
        .fail-num   { color: #f87171; }
        .error-num  { color: #fbbf24; }
        table {
            width: 100%;
            border-collapse: collapse;
            background: #1e293b;
            border-radius: 12px;
            overflow: hidden;
            border: 1px solid #334155;
        }
        thead {
            background: #0f172a;
        }
        th {
            padding: 1rem;
            text-align: left;
            font-size: 0.75rem;
            text-transform: uppercase;
            letter-spacing: 0.05em;
            color: #94a3b8;
            border-bottom: 1px solid #334155;
        }
        td {
            padding: 0.875rem 1rem;
            border-bottom: 1px solid #1e293b;
            font-size: 0.875rem;
        }
        tr:hover td { background: #263548; }
        .badge {
            padding: 0.25rem 0.75rem;
            border-radius: 9999px;
            font-size: 0.75rem;
            font-weight: 600;
        }
        .badge-pass     { background: #052e16; color: #4ade80; }
        .badge-fail     { background: #2d0a0a; color: #f87171; }
        .badge-skip     { background: #1e293b; color: #94a3b8; }
        .badge-error    { background: #2d1f0a; color: #fbbf24; }
        .sev-critical   { color: #f87171; font-weight: 600; }
        .sev-high       { color: #fb923c; font-weight: 600; }
        .sev-medium     { color: #fbbf24; }
        .sev-low        { color: #94a3b8; }
        .footer {
            text-align: center;
            margin-top: 2rem;
            color: #475569;
            font-size: 0.8rem;
        }
    </style>
</head>
<body>
    <div class="header">
        <h1>👁️ Third Eye DQ Radar</h1>
        <p>Dataset: <strong>{{ dataset }}</strong> &nbsp;|&nbsp;
           Run Time: <strong>{{ run_time }}</strong> &nbsp;|&nbsp;
           Total Rules: <strong>{{ total }}</strong>
        </p>
    </div>

    <div class="summary-cards">
        <div class="card card-total">
            <h2 class="total-num">{{ total }}</h2>
            <p>Total Checks</p>
        </div>
        <div class="card card-pass">
            <h2 class="pass-num">{{ passed }}</h2>
            <p>Passed</p>
        </div>
        <div class="card card-fail">
            <h2 class="fail-num">{{ failed }}</h2>
            <p>Failed</p>
        </div>
        <div class="card card-error">
            <h2 class="error-num">{{ errors }}</h2>
            <p>Errors</p>
        </div>
    </div>

    <table>
        <thead>
            <tr>
                <th>Check</th>
                <th>Column</th>
                <th>Status</th>
                <th>Violations</th>
                <th>Severity</th>
                <th>Message</th>
            </tr>
        </thead>
        <tbody>
            {% for r in results %}
            <tr>
                <td>{{ r.check_name }}</td>
                <td><code>{{ r.column }}</code></td>
                <td>
                    <span class="badge badge-{{ r.status | lower }}">
                        {{ r.status }}
                    </span>
                </td>
                <td>{{ r.violations }}</td>
                <td>
                    <span class="sev-{{ r.severity }}">
                        {{ r.severity }}
                    </span>
                </td>
                <td style="color:#94a3b8">{{ r.message }}</td>
            </tr>
            {% endfor %}
        </tbody>
    </table>

    <div class="footer">
        <p>Generated by Third Eye DQ Radar v1.0 — Built with PySpark</p>
    </div>
</body>
</html>
"""


class ReportBuilder:
    """
    Generates HTML and JSON reports from CheckResult objects.

    Simple English:
        - Takes all CheckResult objects
        - Counts PASS / FAIL / ERROR
        - Generates a beautiful HTML file
        - Saves it to reports/ folder
    """

    def __init__(self, results: list, dataset: str):
        self.results = results
        self.dataset = dataset
        self.run_time = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        os.makedirs("reports", exist_ok=True)

    def _get_counts(self):
        passed = sum(1 for r in self.results if r.status == "PASS")
        failed = sum(1 for r in self.results if r.status == "FAIL")
        errors = sum(1 for r in self.results if r.status == "ERROR")
        return passed, failed, errors

    def build_html(self) -> str:
        """Generates HTML report and saves to reports/ folder"""
        passed, failed, errors = self._get_counts()

        # Sort results — FAILs first for quick triage
        sorted_results = sorted(
            self.results,
            key=lambda r: ["FAIL", "ERROR", "SKIP", "PASS"].index(r.status)
            if r.status in ["FAIL", "ERROR", "SKIP", "PASS"] else 99
        )

        template  = Template(HTML_TEMPLATE)
        html      = template.render(
            dataset  = self.dataset,
            run_time = self.run_time,
            total    = len(self.results),
            passed   = passed,
            failed   = failed,
            errors   = errors,
            results  = sorted_results,
        )

        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        filename  = f"reports/dq_report_{self.dataset}_{timestamp}.html"

        with open(filename, "w") as f:
            f.write(html)

        print(f"📄 HTML report saved: {filename}")
        return filename

    def print_console(self):
        """Prints a clean summary table to console"""
        passed, failed, errors = self._get_counts()

        print(f"\n{'='*80}")
        print(f"  THIRD EYE DQ RADAR — {self.dataset.upper()} — {self.run_time}")
        print(f"{'='*80}")
        print(f"  ✅ PASS: {passed}  ❌ FAIL: {failed}  ⚠️  ERROR: {errors}  📊 TOTAL: {len(self.results)}")
        print(f"{'='*80}")
        print(f"\n  {'CHECK':<25} {'COLUMN':<15} {'STATUS':<8} {'VIOLATIONS':<12} {'SEVERITY'}")
        print(f"  {'-'*70}")

        sorted_results = sorted(
            self.results,
            key=lambda r: ["FAIL", "ERROR", "SKIP", "PASS"].index(r.status)
            if r.status in ["FAIL", "ERROR", "SKIP", "PASS"] else 99
        )

        for r in sorted_results:
            icon = "✅" if r.status == "PASS" else "❌" if r.status == "FAIL" else "⚠️ "
            print(f"  {icon} {r.check_name:<23} {r.column:<15} {r.status:<8} {r.violations:<12} {r.severity}")

        print(f"\n{'='*80}\n")
