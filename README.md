# AI Compute Platforms, Applications & Trends (PGCP-AI)

![Apache Spark Architecture Overview](day-1/Apache%20Spark%20Architecture%20Overview.png)

Course labs, assignments, and setup notes for **C-DAC ACTS, Pune — PGCP-AI (August 2026)**, forked/extended from the upstream course repository [`vinod-kayartaya/AI-COMPUTE-PLATFORMS`](https://github.com/vinod-kayartaya/AI-COMPUTE-PLATFORMS).

## Folder Structure

```text
AI-COMPUTE-PLATFORMS/
├── .gitignore                                         # Ignores .venv, caches, __pycache__, Spark outputs
├── 08_AI Compute Platforms, Applications & Trends.txt # Full module syllabus (Sessions 1–26)
├── System_Config_and_Low_End_Software_Guide.md        # PC specs & lightweight software guide
├── AI_Compute_Platforms_Days1_to_5_Study_Guide.html   # Interactive Days 1–5 study guide
├── README.md                                          # Project overview & folder structure
├── day-1/
│   ├── Apache Spark Architecture Overview.png         # Spark Core architecture overview diagram
│   ├── Assignment/
│   │   ├── Day_01_Assignment.pdf                      # Day 01 assignment brief
│   │   └── solutions/
│   │       ├── Day_01_Assignment_Report.md            # Full Q1–Q4 report & answers
│   │       ├── q1_hadoop_streaming/                   # Q1: mapper.py, reducer.py, input.txt
│   │       ├── q2_spark_partitions.py                 # Q2: 4-partition RDD & Spark UI inspection
│   │       ├── q2_input_1000.txt                      # Q2: 1,200-line sample dataset
│   │       ├── q3_log_analytics.py                    # Q3: Log analytics with RDD transformations
│   │       └── server.log                             # Q3: Sample web server log file
│   ├── Self-Study/
│   │   └── Day_01_Reading_Material.pdf                # Day 01 reading material
│   └── workspace/                                     # Day 01 class exercises (ex01–ex06)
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
├── day-3/
│   ├── Assignment/
│   │   ├── Day_03_Assignment.md                       # Day 03 Docker lab guide
│   │   ├── Day_03_Assignment.pdf                      # Day 03 assignment brief
│   │   └── solutions/
│   │       └── Day_03_Assignment_Report.md            # Deliverables 1–7 verified outputs
│   └── Self-Study/
│       └── Day_03_Reading_Material.md                 # Day 03 reading material
├── day-4/
│   ├── Assignment/
│   │   ├── Day_04_Assignment.pdf                      # Day 04 assignment brief
│   │   └── solutions/
│   │       └── Day_04_Assignment_Report.md            # Deliverables 1–4 verified outputs
│   ├── Examples/                                      # Upstream Compose, custom NGINX & multi-stage React
│   ├── Self-Study/
│   │   └── Day_04_Reading_Material.pdf                # Day 04 reading material
│   └── Day_04_Docker_Networking_Theory.pdf            # Docker Networking theory & architecture PDF
└── day-5/
    ├── Dockerfile                                     # Custom Spark 4.3.0 + pandas/pyarrow image
    ├── docker-compose.yaml                            # Spark Master + Workers on spark-net
    ├── data/                                          # orders.csv & orders_corrupt.csv
    ├── shared/                                        # ex01_schema_inference.py
    └── Day_05_Troubleshooting_and_Fixes.pdf           # WSL/Docker/Spark error fixes & schema output
└── day-6/
    ├── Assignment/
    │   ├── Day_06_Assignment.pdf                      # Day 06 assignment brief
    │   ├── transactions.sql                           # 10,000-row MySQL transactions dataset
    │   └── solutions/
    │       ├── Day_06_Assignment_Report.md            # Verified Q1–Q4 report & physical plans
    │       ├── Day_06_Assignment_Report.pdf           # UML diagrams, outputs & troubleshooting PDF
    │       ├── q1_read_transactions.py                # Q1: Parallel JDBC read (3 partitions)
    │       ├── q2_transactions_sql.py                 # Q2: Spark SQL queries & .explain() plan
    │       ├── q3_transactions_roundtrip.py           # Q3: JDBC subquery pushdown & MySQL write
    │       ├── run_transactions_job.sh                # Q4: Bash workflow + MySQL verification
    │       └── run_transactions_job.py                # Q4: Python subprocess workflow
    ├── Self-Study/
    │   └── Day_06_Reading_Material.pdf                # Day 06 reading material
    └── workspace/                                     # Spark + MySQL Compose stack, class exercises & Day_06_Workspace_Summary_and_Notes.pdf
└── day-7/
    ├── Assignment/
    │   ├── Day_07_Assignment.pdf                      # Day 07 assignment brief
    │   └── solutions/
    │       ├── Day_07_Assignment_Report.md            # Verified Q1–Q4 report & streaming outputs
    │       ├── q2_producer.py                         # Q2: 3-broker acks=all JSON producer
    │       ├── q2_consumer.py                         # Q2: sensor-group-1 consumer
    │       ├── q3_stream_agg.py                       # Q3: Spark Structured Streaming 30s window agg
    │       └── q4_connect.properties                  # Q4: FileStreamSourceConnector + InsertField SMT
    ├── Self-Study/
    │   └── Day_07_Reading_Material.pdf                # Day 07 reading material
    └── workspace/                                     # 3-broker KRaft + Spark Compose, demos & Day_07_Kafka_Quiz.html
└── day-8/
    ├── Assignment/
    │   ├── Day_08_Assignment.pdf                      # Day 08 assignment brief
    │   └── solutions/                                 # Low-config Compose, SQL seed, products.csv, producer & streaming jobs
    ├── Self-Study/
    │   └── Day_08_Reading_Material.pdf                # Day 08 reading material
    └── workspace/                                     # Day 8 Dockerfile, Compose, submit.sh & ex01–ex03 streaming labs
```

