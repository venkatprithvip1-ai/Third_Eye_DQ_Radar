from runner.data_reader import SparkSessionManager, DataReader

spark  = SparkSessionManager.get_session()
reader = DataReader(spark)
df     = reader.read("data/employees.csv", "csv")

print("\n📋 All employee_ids:")
df.select("employee_id", "name", "salary", "dept").show()

print(f"\n Total rows     : {df.count()}")
print(f" Distinct emp_id: {df.select('employee_id').distinct().count()}")

SparkSessionManager.stop()
