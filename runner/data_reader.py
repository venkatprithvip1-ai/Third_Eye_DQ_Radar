# runner/data_reader.py
# This file loads your actual data into a PySpark DataFrame
# Think of it as the "data loader" that brings your huge files into Spark

from pyspark.sql import SparkSession, DataFrame


class SparkSessionManager:
    """
    Creates and manages the Spark engine.

    Simple English:
        PySpark needs an engine to run — like a car needs an engine.
        SparkSession IS that engine.
        We create it once and reuse it everywhere.
    """

    _instance = None  # We only ever create ONE Spark session

    @staticmethod
    def get_session(app_name: str = "Third_Eye_DQ_Radar") -> SparkSession:
        """
        Returns the Spark session.
        Creates it if it doesn't exist yet.
        """
        if SparkSessionManager._instance is None:
            print("🚀 Starting Spark engine...")
            SparkSessionManager._instance = (
                SparkSession.builder
                .appName(app_name)
                .master("local[*]")        # use all CPU cores on your Mac
                .config("spark.sql.shuffle.partitions", "4")  # good for local dev
                .config("spark.driver.memory", "2g")          # 2GB memory
                .getOrCreate()
            )
            # Reduce noisy Spark logs — only show errors
            SparkSessionManager._instance.sparkContext\
                .setLogLevel("ERROR")
            print("✅ Spark engine ready!")

        return SparkSessionManager._instance

    @staticmethod
    def stop():
        """Stops the Spark engine cleanly"""
        if SparkSessionManager._instance is not None:
            SparkSessionManager._instance.stop()
            SparkSessionManager._instance = None
            print("🛑 Spark engine stopped")


class DataReader:
    """
    Reads your data files into a PySpark DataFrame.

    Simple English:
        You give it a file path and format (csv/parquet/delta)
        It loads the file into Spark so we can run checks on it
        All columns are loaded as strings first — checkers will
        cast them to the right type when needed
    
    Supported formats:
        csv     → most common, what we use for testing
        parquet → compressed columnar format, used in data lakes
        delta   → Delta Lake format, used in Databricks
    """

    def __init__(self, spark: SparkSession):
        self.spark = spark

    def read(self, file_path: str, file_format: str = "csv") -> DataFrame:
        """
        Reads a file and returns a Spark DataFrame.

        Args:
            file_path   : path to your data file
            file_format : csv / parquet / delta

        Returns:
            Spark DataFrame with all your data loaded
        """
        print(f"📂 Loading data from: {file_path} (format: {file_format})")

        try:
            if file_format == "csv":
                df = (
                    self.spark.read
                    .option("header", "true")       # first row = column names
                    .option("inferSchema", "false")  # load everything as string
                    .option("multiLine", "true")     # handle multi-line values
                    .csv(file_path)
                )

            elif file_format == "parquet":
                df = self.spark.read.parquet(file_path)

            elif file_format == "delta":
                df = self.spark.read.format("delta").load(file_path)

            else:
                raise ValueError(f"Unsupported format: {file_format}")

            row_count = df.count()
            col_count = len(df.columns)
            print(f"✅ Loaded {row_count} rows x {col_count} columns")
            print(f"📊 Columns: {df.columns}")
            return df

        except FileNotFoundError:
            print(f"❌ File not found: {file_path}")
            raise

        except Exception as e:
            print(f"❌ Error loading data: {e}")
            raise
