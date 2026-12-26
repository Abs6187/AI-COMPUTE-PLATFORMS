# PC System Configuration & Low-End Software Guide

**Module:** `08_AI Compute Platforms, Applications & Trends` (C-DAC ACTS, Pune — PGCP-AI August 2026)  
**Generated:** 2026-12-14  

---

## 1. Current PC Configuration & Storage

| Component | Detected Specification | Notes / Bottleneck |
| :--- | :--- | :--- |
| **OS** | Microsoft Windows 11 Home Single Language (`10.0.26300`, 64-bit) | Supports WSL2 & modern dev tools |
| **CPU** | 11th Gen Intel Core i3-1115G4 @ 3.00 GHz (2 Cores / 4 Threads) | Dual-core CPU — avoid running multiple heavy services simultaneously |
| **RAM** | **15.65 GB Total** (`4.91 GB` Free at check time) | Sufficient for **one lab stack at a time** if browser/background apps are closed |
| **GPU** | Intel UHD Graphics (`0.12 GB` reported VRAM) | Integrated GPU only (no NVIDIA CUDA) — use CPU PyTorch or Google Colab |
| **Drive `C:`** | **39.30 GB Free** (`240.47 GB` Used) | Includes WSL `Ubuntu-24.04` JDK 21, `~/.venv`, and Docker `cdac-spark-kafka:4.3.0-python3` |
| **Drive `D:`** | **95.31 GB Free** (`100.00 GB` Used) | **Recommended** — stores repo, `.venv`s (including `day-9\Examples\.venv`), and Day 5–9 data |

### Already Installed Tools
- **Python:** `C:\Python313\python.exe` + `D:\ai-compute-labs\.venv` (PySpark `4.3.0`, `uv`) + `day-9\Examples\.venv` (minimal `fastapi 0.168.5`, `starlette 1.11.2`, `pydantic 2.14.4`, `uvicorn 0.58.0`) + WSL `~/.venv` (`pyspark 4.3.0`, `pandas 3.1.2`, `pyarrow 26.0.1`, `kafka-python-ng 2.2.3`)
- **Java:** Windows Java 22 (`javapath\java.exe`) + WSL OpenJDK `21.0.13.1` (`JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64`)
- **Git:** `C:\Program Files\Git\cmd\git.exe` + `push_all.ps1` (syncs `origin` + `abiads` via `C:\Users\conne\.git-credentials`)
- **WSL 2:** `Ubuntu-24.04` (default, user `conne` in `docker` group) + `docker-desktop` (`C:\Users\conne\.wslconfig` capped at `4GB` RAM / `2` CPUs / `2GB` swap)
- **Docker:** Docker Desktop `4.103.0` / Engine `29.10.2` (`overlayfs`) — `cdac-spark-kafka:4.3.0-python3`, `cdac-spark:4.3.0-python3`, `mysql:8`, `apache/kafka:3.9.0`, `provectuslabs/kafka-ui:latest`, `nginx:alpine` (`5.27 GB` total images; `mysql-connector-j:8.4.0` & `spark-sql-kafka-0-10_2.13:4.3.0` cached in `/tmp/.ivy2`)

---

## 2. Essential System Tweaks Before Installing Anything

1. **Keep `C:` clean — use `D:\` for everything:**
   - Create a dedicated lab workspace on `D:\` (e.g., `D:\ai-compute-labs\`) for virtual environments, Spark/Kafka binaries, and datasets.
   - If using Docker Desktop or WSL2, move the WSL/Docker virtual disk (`ext4.vhdx`) to `D:\` so it does not consume the remaining 33.67 GB on `C:`.
2. **Cap WSL2 RAM & CPU usage:**
   Create `C:\Users\<YourUser>\.wslconfig` so WSL2/Docker doesn't starve Windows of RAM:
   ```ini
   [wsl2]
   memory=6GB
   processors=2
   swap=2GB
   ```
3. **Run one stack at a time:**
   With 2 CPU cores and ~5 GB currently free RAM, stop Kafka/Spark before starting Kubernetes or Jenkins.

---

## 3. Low-End Software Recommendations by Syllabus Session

### Part I: PySpark (Sessions 1–10)

| Sessions | Syllabus Topics & Labs | Heavy / Standard Option (Avoid) | Recommended Low-End Software | Est. RAM / Disk |
| :--- | :--- | :--- | :--- | :--- |
| **1–2** | Hadoop Streaming, Spark Init, RDDs, DataFrames | Full Hadoop HDFS + YARN cluster + PyCharm + Anaconda | **PySpark (`local[2]` mode)** in a lightweight `venv` on `D:\` + **VS Code** (or **JupyterLab**). For Hadoop Streaming: run `mapper.py \| sort \| reducer.py` in Git Bash/WSL or `mrjob` locally. | ~1–1.5 GB RAM / ~600 MB disk |
| **3–4** | EDA & ETL using PySpark | Multi-node Spark cluster | **PySpark (`local[2]`, `spark.driver.memory=1g`)** + **Polars/Pandas** for small-data checks | ~1 GB RAM |
| **5–6** | Kafka, Spark Streaming, Producer/Consumer, Kafka Connect | Kafka + Zookeeper multi-broker cluster | **Apache Kafka in KRaft mode** (no Zookeeper needed — cuts RAM in half) or **Redpanda** (single lightweight container/binary) | ~300 MB (Redpanda) to ~1 GB (Kafka KRaft) |
| **7** | Machine Learning with Spark MLlib | Distributed Spark ML cluster | **PySpark MLlib** in `local[2]` mode on sampled CSV/Parquet datasets | ~1–1.5 GB RAM |
| **8** | Deep Learning with Spark, FastAPI model serving | Local GPU training / TensorFlow full suite | **CPU-only PyTorch** (`--index-url https://download.pytorch.org/whl/cpu`) or **Google Colab** (free GPU) for training + **FastAPI + Uvicorn** for serving | ~150 MB RAM (FastAPI) |
| **9** | Spark SQL, Election data analysis | Heavy BI tools / large cluster | **Spark SQL** in `local[2]` mode (or **DuckDB** for quick SQL checks) | ~1 GB RAM |
| **10** | Connecting DBs with Spark, Workflows | Full MySQL/Oracle + Apache Airflow stack | **SQLite** (zero-config, built into Python) or **`postgres:16-alpine`** container + **Python/Bash scripts** (or **Prefect** instead of Airflow) | ~30 MB RAM (`postgres:alpine`) |

---

### Part II: DevOps for AI/ML (Sessions 11–26)

| Sessions | Syllabus Topics & Labs | Heavy / Standard Option (Avoid) | Recommended Low-End Software | Est. RAM / Disk |
| :--- | :--- | :--- | :--- | :--- |
| **11–12** | Git & GitHub (create repo from CLI) | GUI-heavy Git clients | **Git** *(already installed)* + **GitHub CLI (`gh`)** | <50 MB disk |
| **13–14** | Docker containers, `httpd` (`web5`), Dockerfile | Docker Desktop with unlimited WSL2 RAM + Ubuntu-based images | **Docker Engine inside WSL2** (no Docker Desktop GUI overhead) or **Podman**; use **Alpine images** (`httpd:alpine`, `nginx:alpine`, `python:3.11-alpine`) | ~300–600 MB RAM / ~5–50 MB per image |
| **15–16** | Kubernetes cluster, Pods, Deployments, Services | Full Minikube VM (VirtualBox) or multi-node Vagrant | **`k3d`** (runs lightweight **k3s** inside Docker) or **`kind`**; if using Minikube, use `--driver=docker --cpus=2 --memory=2048` | ~400–700 MB RAM |
| **17–18** | CI/CD with Jenkins, Docker, GitHub (NGINX / `httpd`) | Always-on Jenkins server + heavy plugins | **`jenkins/jenkins:lts-alpine`** container started *only* during the lab, then stopped (`docker stop`); optionally pair with **GitHub Actions** (0 local RAM) | ~500–800 MB RAM (when active) |
| **19–26** | Cloud Basics (AWS/Azure/GCP), SaaS/PaaS/IaaS, Cloud Deployment & AI/ML | Local cloud emulators (LocalStack full / OpenStack) | **Cloud Free Tiers** in browser + lightweight CLIs (`aws-cli`, `gcloud`, `az`): **AWS Free Tier**, **GCP Free Tier / Colab**, **Azure for Students**, **Render / Hugging Face Spaces** | ~0 MB local RAM |

---

## 4. Minimal Recommended Toolkit Summary

<details>
<summary>Show Minimal Recommended Toolkit Summary</summary>

Install only these on **`D:\`** (plus lightweight CLIs) to cover **all 26 sessions** smoothly on your i3 / 16 GB / 97 GB free `D:` setup:

1. **Editor:** VS Code (with Python & Jupyter extensions)
2. **Python Environment:** `uv` (ultra-fast package/Python manager) + Python 3.11 `venv` on `D:\` with `pyspark`, `fastapi`, `uvicorn`, `jupyterlab`, `scikit-learn`
3. **GitHub CLI:** `winget install GitHub.cli`
4. **Containers & K8s:** WSL2 (Ubuntu moved to `D:\`) + Docker Engine (or Docker Desktop capped at 6 GB RAM) + `k3d` + `kubectl`
5. **Streaming & DB (run on demand):** `apache/kafka` (KRaft mode) or `redpandadata/redpanda`, `postgres:16-alpine`, `httpd:alpine`, `nginx:alpine`, `jenkins/jenkins:lts-alpine`
6. **Cloud & Deep Learning:** Google Colab (free GPU) + AWS / GCP / Azure free-tier accounts

</details>

---

## 5. System, Software & Storage Changelog (Days 1–9)

| Date | Change / Action | Storage & Resource Impact |
| :--- | :--- | :--- |
| **2026-12-14** | Baseline system audit; created `D:\ai-compute-labs\.venv` with PySpark `4.3.0` | `C:` `33.67 GB` free; `D:` `97.94 GB` free |
| **2026-12-16** | Lowered Day 02 Spark datasets (`50,000` / `20,000` rows, `local[2]`) | Prevents Windows Python worker socket resets & OOM |
| **2026-12-17** | Created `C:\Users\conne\.wslconfig` (`memory=4GB`, `processors=2`, `swap=2GB`); installed & later uninstalled `SUSE.RancherDesktop`; installed `Docker.DockerDesktop` (`4.103.0` / Engine `29.10.2`); configured `MCP_DOCKER` (`ai_coding`) | Caps WSL2 VM to `~3.83 GiB` RAM; avoids Rancher/Docker duplication |
| **2026-12-18** | Completed Day 03–04 Docker labs; pruned unused images (`wordpress`, `mysql:8`, `phpmyadmin`, `postgres:16-alpine`, custom builds), volumes, and build cache | Reclaimed **`2.836 GB`** (morning) + **`1.54 GB`** cache + **`~3.9 GB`** images/volumes (afternoon); kept `nginx:alpine` (`103 MB`) |
| **2026-12-21** | Installed WSL2 `Ubuntu-24.04` (default, `conne` added to `docker` group), `openjdk-21-jdk-headless`, `python3-pip`, `python3-venv`, and WSL `~/.venv` (`pyspark==4.3.0`, `pandas`, `pyarrow`); unregistered `rancher-desktop` & `rancher-desktop-data`; tuned `day-5/docker-compose.yaml` (`1` core / `512m` per worker), built `cdac-spark:4.3.0-python3`, added `day-5/submit.sh` + `log4j2.properties`, verified Day 05 Q1–Q4, and added `push_all.ps1` + local Git credentials | `C:` **`43.24 GB` free** (`236.53 GB` used); `D:` **`95.36 GB` free**; active images: `cdac-spark:4.3.0-python3` (`2.59 GB`) + `nginx:alpine` (`103 MB`) |
| **2026-12-22** | Organized `day-6/workspace/` (removed `pyspark-workspace/`, removed macOS `${PWD}` bind mounts, capped Spark workers to `1` core / `512m` RAM); pulled `mysql:8`, started `mysql8server` + `spark-master` + `spark-worker-1`, loaded `transactions.sql` (`10,000` rows), cached `mysql-connector-j:8.4.0` in `/tmp/.ivy2`, and verified Day 06 Q1–Q4 | `C:` **`43.85 GB` free** (`235.92 GB` used); `D:` **`95.35 GB` free**; Docker: `3.793 GB` images, `31.38 MB` active containers, `228.9 MB` `workspace_mysql8server_volume` |
| **2026-12-23** | Set up `day-7/workspace/` with single-broker KRaft `docker-compose-kafka-single.yml` (`KAFKA_HEAP_OPTS="-Xms256m -Xmx256m"`, `kafka-ui` `JAVA_OPTS="-Xms128m -Xmx256m"`, replacing 3-broker `docker-compose-kafka.yml`); pulled `apache/kafka:3.9.0` & `provectuslabs/kafka-ui:latest`; created topic `new-orders` (`1` partition, `cleanup.policy=delete`, `min.insync.replicas=1`, `7d` retention); installed `kafka-python-ng==2.2.3` in WSL `~/.venv` and added `ex01_kafka_producer_demo.py` & `ex02_publish_bulk_records.py` (all containers stopped when idle) | `C:` **`41.46 GB` free** (`238.31 GB` used); `D:` **`95.35 GB` free**; Docker: `4.87 GB` total images (`5` images), `32.47 MB` stopped containers, `228.9 MB` local volumes |
| **2026-12-24** | Pulled upstream Day 7–8 labs (`441de22`), organized into `day-7/workspace/` & `day-8/workspace/` (removed `pyspark-workspace/`); built `cdac-spark-kafka:4.3.0-python3` (`pandas`, `pyarrow`, `kafka-python-ng`); tuned `day-7/workspace/docker-compose.yml` & `day-8/workspace/docker-compose.yml` (`KAFKA_HEAP_OPTS="-Xms256m -Xmx256m"`, `JAVA_OPTS="-Xms128m -Xmx256m"`, `1` core / `512m` Spark worker, removed `${PWD}` mounts); cached `spark-sql-kafka-0-10_2.13:4.3.0` in `/tmp/.ivy2`, verified Day 07 Q1–Q4 (`sensor-events` 3×3 ISR + Spark Structured Streaming `spark.sql.shuffle.partitions=3`), and stopped idle containers | `C:` **`38.29 GB` free** (`241.48 GB` used); `D:` **`95.35 GB` free**; Docker: `5.27 GB` total images (`6` images, `500.1 MB` reclaimable), `337.9 MB` stopped containers, `228.9 MB` local volumes |
| **2026-12-26** | Created minimal `day-9/Examples/.venv` on `D:\` (`pip install --no-cache-dir fastapi uvicorn` without `[standard]` extras: 15 packages total — `fastapi 0.168.5`, `starlette 1.11.2`, `pydantic 2.14.4`, `pydantic_core 2.50.5`, `uvicorn 0.58.0`); added `requirements.txt` & `ex01_hello_fastapi.py` | `C:` **`39.30 GB` free** (`240.47 GB` used); `D:` **`95.31 GB` free** (`100.00 GB` used); zero bloat on `C:` |
