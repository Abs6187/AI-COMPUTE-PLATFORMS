# AI Compute Platforms, Applications & Trends (PGCP-AI)

Course labs, assignments, and setup notes for **C-DAC ACTS, Pune — PGCP-AI (August 2026)**, forked/extended from the upstream course repository [`vinod-kayartaya/AI-COMPUTE-PLATFORMS`](https://github.com/vinod-kayartaya/AI-COMPUTE-PLATFORMS).

## Folder Structure

```text
AI-COMPUTE-PLATFORMS/
├── .gitignore                                         # Ignores .venv, caches, __pycache__, Spark outputs
├── 08_AI Compute Platforms, Applications & Trends.txt # Full module syllabus (Sessions 1–26)
├── System_Config_and_Low_End_Software_Guide.md        # PC specs & lightweight software guide
├── README.md                                          # Project overview & folder structure
└── day-1/
    ├── Assignment/
    │   ├── Day_01_Assignment.pdf                      # Day 01 assignment brief
    │   └── solutions/
    │       ├── Day_01_Assignment_Report.md            # Full Q1–Q4 report & answers
    │       ├── q1_hadoop_streaming/                   # Q1: mapper.py, reducer.py, input.txt
    │       ├── q2_spark_partitions.py                 # Q2: 4-partition RDD & Spark UI inspection
    │       ├── q2_input_1000.txt                      # Q2: 1,200-line sample dataset
    │       ├── q3_log_analytics.py                    # Q3: Log analytics with RDD transformations
    │       └── server.log                             # Q3: Sample web server log file
    ├── Self-Study/
    │   └── Day_01_Reading_Material.pdf                # Day 01 reading material
    └── workspace/                                     # Upstream Day 01 class exercises (ex01–ex06)
```

*(Local runtime tools such as `.venv/`, `.uv-cache/`, `hadoop/bin/winutils.exe`, and `reference-books/` live one level up in `D:\ai-compute-labs\` and are excluded from Git.)*

## Local Setup (Windows 11)
- **Python Environment:** `D:\ai-compute-labs\.venv` (`pyspark==4.3.0`, `jupyterlab`, `pandas<3`, `polars`, `matplotlib`, `mrjob`)
- **Java:** `JAVA_HOME = C:\Program Files\Java\jdk-22`
- **Hadoop Winutils:** `HADOOP_HOME = D:\ai-compute-labs\hadoop`
