from runner.data_reader import SparkSessionManager, DataReader
from pyspark.sql import functions as F

spark  = SparkSessionManager.get_session()
reader = DataReader(spark)
df     = reader.read("data/employees.csv", "csv")

print("\n📋 Salary column — original vs cast to integer:")
df.select(
    "employee_id",
    "name",
    F.col("salary"),
    F.col("salary").cast("integer").alias("salary_as_int")
).show()

SparkSessionManager.stop()
