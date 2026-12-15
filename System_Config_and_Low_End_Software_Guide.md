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
| **Drive `C:`** | **33.67 GB Free** / 279.77 GB Total | **Tight** — keep heavy virtual disks, Docker images, and datasets off `C:` |
| **Drive `D:`** | **97.94 GB Free** / 195.31 GB Total | **Recommended** — store all project files, Python venvs, Docker/WSL data, and datasets here |

### Already Installed Tools
- **Python:** `C:\Python313\python.exe` *(Note: Python 3.13 is installed; for PySpark 3.5.x compatibility, a Python 3.10/3.11 virtual environment is recommended, or use PySpark 4.0+)*
- **Java:** `C:\Program Files\Common Files\Oracle\Java\javapath\java.exe`
- **Git:** `C:\Program Files\Git\cmd\git.exe`
- **WSL:** `C:\WINDOWS\system32\wsl.exe`
- **Docker / kubectl:** Not installed yet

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
