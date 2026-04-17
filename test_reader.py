from runner.data_reader import SparkSessionManager, DataReader

# Start Spark
spark = SparkSessionManager.get_session()

# Load employees data
reader = DataReader(spark)
df = reader.read("data/employees.csv", "csv")

# Show the data
print("\n📋 Sample Data:")
df.show()

# Stop Spark
SparkSessionManager.stop()
