# AI Compute Platforms, Applications & Trends (PGCP-AI)

![Day 1 Architecture: Hadoop MapReduce vs. Apache Spark Core](assets/day1_architecture.jpg)

Course labs, assignments, and setup notes for **C-DAC ACTS, Pune — PGCP-AI (August 2026)**, forked/extended from the upstream course repository [`vinod-kayartaya/AI-COMPUTE-PLATFORMS`](https://github.com/vinod-kayartaya/AI-COMPUTE-PLATFORMS).

## Folder Structure

```text
AI-COMPUTE-PLATFORMS/
├── .gitignore                                         # Ignores .venv, caches, __pycache__, Spark outputs
├── 08_AI Compute Platforms, Applications & Trends.txt # Full module syllabus (Sessions 1–26)
├── System_Config_and_Low_End_Software_Guide.md        # PC specs & lightweight software guide
├── README.md                                          # Project overview & folder structure
├── assets/
│   └── day1_architecture.jpg                          # Day 1 Hadoop vs Spark Core architecture diagram
├── day-1/
│   ├── Assignment/
│   │   ├── Day_01_Assignment.pdf                      # Day 01 assignment brief
│   │   └── solutions/
│   │       ├── Day_01_Assignment_Report.md            # Full Q1–Q4 report & answers
│   │       ├── q1_hadoop_streaming/                   # Q1: mapper.py, reducer.py, input.txt
│   │       ├── q2_spark_partitions.py                 # Q2: 4-partition RDD & Spark UI inspection
│   │       ├── q2_input_1000.txt                      # Q2: 1,200-line sample dataset
│   │       ├── q3_log_analytics.py                    # Q3: Log analytics with RDD transformations
│   │       └── server.log                             # Q3: Sample web server log file
│   └── Self-Study/
│       └── Day_01_Reading_Material.pdf                # Day 01 reading material
├── day-2/
│   ├── Assignment/
│   │   ├── Day_02_Assignment.pdf                      # Day 02 assignment brief
│   │   └── solutions/
│   │       ├── Day_02_Assignment_Report.md            # Full Q1–Q4 report & metrics
│   │       ├── q1_reduceby_vs_groupby.py              # Q1: 600k-row benchmark + Spark UI metrics
│   │       ├── q2_broadcast_accumulator.py            # Q2: Broadcast join & Accumulator validation
│   │       ├── q3_cluster_submit/                     # Q3: main.py, utils.py, sample_data.csv
│   │       └── q4_rdd_to_dataframe.py                 # Q4: Pair RDD to DataFrame & Catalyst plan
│   ├── Self-Study/
│   │   └── Day_02_Reading_Material.pdf                # Day 02 reading material
│   └── workspace/                                     # Day 02 Pair RDD, broadcast & DataFrame demos
└── pyspark-workspace/                                 # Upstream Day 01 & Day 02 class exercises
```

