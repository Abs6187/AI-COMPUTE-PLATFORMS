import os
import subprocess
import sys


def main():
    script_dir = os.path.dirname(os.path.abspath(__file__))
    py_script = os.path.join(script_dir, "q3_transactions_roundtrip.py")

    if not os.path.isfile(py_script):
        print(f"Error: {py_script} not found", file=sys.stderr)
        sys.exit(1)

    subprocess.run(
        [
            "docker",
            "cp",
            py_script,
            "spark-master:/tmp/spark-work/shared/q3_transactions_roundtrip.py",
        ],
        check=True,
    )

    spark_cmd = [
        "docker",
        "exec",
        "spark-master",
        "/opt/spark/bin/spark-submit",
        "--master",
        "spark://spark-master:7077",
        "--deploy-mode",
        "client",
        "--executor-memory",
        "512m",
        "--total-executor-cores",
        "1",
        "--packages",
        "com.mysql:mysql-connector-j:8.4.0",
        "--conf",
        "spark.jars.ivy=/tmp/.ivy2",
        "--conf",
        "spark.driver.extraJavaOptions=-Dlog4j2.configurationFile=file:/tmp/spark-work/shared/log4j2.properties",
        "--conf",
        "spark.executor.extraJavaOptions=-Dlog4j2.configurationFile=file:/tmp/spark-work/shared/log4j2.properties",
        "/tmp/spark-work/shared/q3_transactions_roundtrip.py",
    ]

    subprocess.run(spark_cmd, check=True)
    print("Transactions workflow complete!")


if __name__ == "__main__":
    main()
