from pyspark.sql import SparkSession


def open_jdbc_connection(
    spark: SparkSession,
    driver_class_name: str,
    jdbc_url: str,
    username: str,
    password: str,
):
    class_loader = spark._jvm.java.lang.Thread.currentThread().getContextClassLoader()
    driver_class = class_loader.loadClass(driver_class_name)
    driver = driver_class.newInstance()
    properties = spark._jvm.java.util.Properties()
    properties.setProperty("user", username)
    properties.setProperty("password", password)
    connection = driver.connect(jdbc_url, properties)
    if connection is None:
        raise RuntimeError(
            f"JDBC driver {driver_class_name} does not accept URL {jdbc_url}"
        )
    return connection
