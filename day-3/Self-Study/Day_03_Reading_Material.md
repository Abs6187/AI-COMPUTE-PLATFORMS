# Day 03: Docker Architecture, Core CLI, MySQL Container & Volumes

**Comprehensive Self-Study Reading Material (20-Minute Paced Guide) — Module I: Distributed Compute Foundations & Containerized Infrastructure (4T + 4L + 20m Self-Study)**

*Course: AI Compute Platforms, Applications & Trends (PGCP-AI) | Instructor: Vinod Kumar Kayartaya*

---

> **How to Use This Reading Material (20-Minute Paced Study):** This guide supports Day 03 (4H Theory + 4H Lab). Focus on **Docker Architecture** (Section 1), **Essential Docker CLI Commands** (Section 2), **Running MySQL 8 in a Container** (Section 3), and **Persistent Storage with Volumes** (Section 4).

## Learning Objectives

After studying this chapter, you will be able to:
1. Explain Docker's layered architecture—from physical hardware and host OS kernel to the Docker Engine (`dockerd`), runtime resource pool, and container internals.
2. Trace how host port mapping (`-p 3306:3306`) routes traffic from local apps (`localhost:3306`) and remote clients (`<host-ip>:3306`) into a container's private IP.
3. Manage images and containers using core Docker CLI commands (`version`, `pull`, `run`, `ps`, `image`, `logs`, `stop`, `start`, `kill`, `exec`, `rm`, `* prune`).
4. Launch and interact with a containerized MySQL 8 server using environment variables and volume mounts.
5. Differentiate between ephemeral container storage, **Bind Mounts**, and **Named Volumes** to persist database and application data safely.

---

## 1. Docker Overview & Architecture

### 1.1 Why Containers Right After Spark Core?

In Days 01–02, you worked with Apache Spark Core and DataFrames. In upcoming sessions, you will connect Spark to relational databases (MySQL), stream events through Apache Kafka, and run multi-node Spark clusters. Installing each of these services directly on your laptop pollutes your OS with conflicting Java, Python, C++, and port configurations. **Docker** solves this by packaging each service (MySQL, Kafka, Spark Master/Worker) into an isolated, reproducible **container** that runs identically on macOS, Windows, and Linux.

### 1.2 The Docker Architecture Stack

Docker uses a **client–server architecture** layered directly on top of your machine's hardware and operating system:

![Docker Architecture Overview](docker-architecture.png)

Key architectural components:
1. **Hardware & Host OS Kernel:** Physical CPU, RAM, Storage, Network, and I/O managed by your host OS (`macOS`, `Windows`, or `Linux`).
2. **Docker Engine / Daemon (`dockerd`):** The background server process that manages images, containers, networks, and volumes.
   - On **Linux**, containers share the host Linux kernel directly.
   - On **macOS and Windows**, Docker Desktop runs a lightweight **Linux Kernel VM** under the hood because Linux containers require Linux kernel features (**Namespaces** for isolation and **cgroups** for CPU/RAM/IO limits).
3. **Docker Runtime Pool:** Docker Desktop allocates a slice of your host resources (for example, 8 GB RAM, 6 CPU cores, 60 GB virtual disk) to run all containers.
4. **Docker Storage:** Dedicated storage managed by Docker for read-only **Images**, ephemeral **Container Cache (writable) layers**, and persistent **Volumes**.
5. **Container Internals:** Every running container receives its own private IP on Docker's default bridge network (e.g., `172.17.0.2`), its own base OS binaries and libraries (e.g., Oracle Linux inside `mysql:8`), the application files, and an **entrypoint** script (e.g., `docker-entrypoint.sh`) that initializes and starts the main process (`PID 1`).
6. **Port Forwarding (`-p host_port:container_port`):** By default, container ports are isolated inside the `172.17.0.x` bridge network. Mapping `-p 3306:3306` opens port `3306` on your host machine and forwards incoming traffic—whether from a local Java/Python app via `localhost:3306` or a remote client via `<host-lan-ip>:3306`—directly to `172.17.0.2:3306`.

### 1.3 Containers vs. Virtual Machines

| Dimension | Virtual Machine (VM) | Docker Container |
| --- | --- | --- |
| **Isolation** | Hypervisor + full Guest OS Kernel per VM | Linux **Namespaces** + **cgroups** (shared kernel) |
| **Startup Time** | 1–3 minutes | Milliseconds to < 2 seconds |
| **Disk & RAM Footprint** | Gigabytes per VM | Tens to hundreds of Megabytes |
| **Portability** | Heavy VM disk images | Lightweight layered images (OCI standard) |

---

## 2. Essential Docker CLI Commands

Remember the fundamental distinction:
- **Image:** A read-only blueprint/template (like a **class** in OOP), e.g., `mysql:8`.
- **Container:** A live, runnable instance of an image (like an **object** in OOP), e.g., `mysql8server`.

| Command | Purpose & Common Flags |
| --- | --- |
| `docker version` | Verify both Docker **Client** and **Server (Engine)** versions and confirm the daemon is running. |
| `docker info` | Inspect total CPUs, RAM, storage driver, and running/stopped container counts. |
| `docker pull <image>:<tag>` | Download an image from Docker Hub without starting a container (e.g., `docker pull mysql:8`). |
| `docker image ls` | List all locally cached images with their tags, IDs, and sizes (alias: `docker images`). |
| `docker image rm <img_or_id>` | Delete a local image (fails if a container—even stopped—still references it). |
| `docker run [opts] <image>` | Create and start a new container. Common flags: `-d` (detached/background), `-p host:container` (port map), `--name <name>`, `-e KEY=VAL` (env var), `-v host:container` (volume), `--rm` (auto-delete on exit). |
| `docker ps` / `docker ps -a` | List **running** containers (`docker ps`) or **all** containers including stopped ones (`docker ps -a`). |
| `docker logs [-f] <name>` | Print `stdout`/`stderr` output from the container's main process (`-f` follows live logs). |
| `docker stop <name>` | Gracefully stop a running container (sends `SIGTERM`, waits 10s, then `SIGKILL`). |
| `docker start <name>` | Restart an existing stopped container (preserves its filesystem layer and configuration). |
| `docker kill <name>` | Immediately terminate a container (`SIGKILL`) without waiting for graceful shutdown. |
| `docker rm [-f] <name>` | Remove a stopped container (`-f` force-removes a running container). |
| `docker exec -it <name> <cmd>` | Run an interactive command inside a **running** container (e.g., `docker exec -it mysql8server bash`). |
| `docker container prune` | Remove all stopped containers. |
| `docker image prune` | Remove dangling (untagged) images (`-a` removes all unused images). |
| `docker volume prune` | Remove all unused named volumes (be careful—deletes unreferenced data!). |
| `docker system prune` | Clean up stopped containers, unused networks, dangling images, and build cache in one step. |

---

## 3. Running MySQL 8 in Docker (Dissecting the Command)

In today's lecture, we launched a MySQL 8 database server with a single command:

```bash
docker run -dp 3306:3306 --name mysql8server \
  -e MYSQL_ROOT_PASSWORD=Welcome#123 \
  -v ./Desktop/mysql-datafiles:/var/lib/mysql \
  mysql:8
```

Every flag has a specific architectural purpose:

1. **`-d` (Detached):** Runs the container in the background and prints its 64-character Container ID so your terminal stays free. (Combined with `-p` as `-dp`).
2. **`-p 3306:3306` (Port Mapping):** Binds host port `3306` to container port `3306`. Now MySQL Workbench, DBeaver, Java JDBC, or PySpark on your host can connect to `localhost:3306`.
3. **`--name mysql8server`:** Assigns a human-readable name instead of a random name like `fervent_bohr`.
4. **`-e MYSQL_ROOT_PASSWORD=Welcome#123`:** Passes an environment variable into the container. MySQL's `docker-entrypoint.sh` reads this variable on first boot to set the `root` password.
5. **`-v ./Desktop/mysql-datafiles:/var/lib/mysql`:** Mounts a host directory into `/var/lib/mysql` (where MySQL stores all databases, tables, and redo logs). *Note: Relative paths like `./Desktop/mysql-datafiles` resolve relative to your current working directory (`pwd`). If you are not in your home folder, use `~/Desktop/mysql-datafiles` or `$HOME/Desktop/mysql-datafiles`.*
6. **`mysql:8`:** The image repository (`mysql`) and tag (`8`). If not present locally, Docker pulls it from Docker Hub automatically.

---

## 4. Persistent Storage: Why Containers Need Volumes

Every container has a thin **writable layer** on top of its read-only image layers. When you run `docker rm mysql8server`, **that writable layer is permanently destroyed**. If MySQL stored your tables inside the container's writable layer, deleting or upgrading the container would wipe your entire database!

Docker provides two primary ways to persist data outside the container lifecycle:

| Mechanism | Syntax Example | Managed By | Best Used For |
| --- | --- | --- | --- |
| **Bind Mount** | `-v ~/Desktop/mysql-datafiles:/var/lib/mysql` | You (explicit host path) | Inspecting/editing files directly on your host OS, local development, sharing host datasets. |
| **Named Volume** | `-v mysql_vol:/var/lib/mysql` | Docker Engine (inside Docker storage) | Production-style DB persistence, cross-OS portability, better I/O performance on macOS/Windows. |

```bash
# Creating and inspecting a Named Volume
docker volume create mysql_vol
docker volume ls
docker volume inspect mysql_vol
```

---

## 5. Troubleshooting & Self-Check Review

| Symptom | Root Cause | Fix |
| --- | --- | --- |
| `port is already allocated` | Local MySQL or another container is already using host port `3306`. | Stop the conflicting service/container, or map a different host port: `-p 3307:3306`. |
| `Conflict. The container name "/mysql8server" is already in use` | A stopped or running container already uses that name. | Run `docker rm -f mysql8server` or choose a new `--name`. |
| `docker exec` says container is not running | Container exited due to missing `MYSQL_ROOT_PASSWORD` or error. | Check `docker logs mysql8server` to see the exact startup error. |
| `includes invalid characters for a local volume name` | `-v` path didn't start with `./`, `/`, or `~/` (so Docker treated it as a volume name). | Use an absolute path (`$HOME/Desktop/...`) or `./relative/path`. |

### Self-Check Questions
1. **Q: On macOS and Windows, why does Docker Desktop need a Linux Kernel VM?**  
   *A:* Linux containers rely on Linux kernel primitives (**Namespaces** and **cgroups**). macOS (Darwin/XNU) and Windows (NT) kernels do not provide Linux namespaces, so Docker Desktop runs a lightweight Linux VM to host `dockerd` and containers.
2. **Q: What is the difference between `docker stop` and `docker kill`?**  
   *A:* `docker stop` sends `SIGTERM` so processes like MySQL can flush buffers and shut down cleanly (falling back to `SIGKILL` after 10 seconds). `docker kill` sends `SIGKILL` immediately, terminating the process without cleanup.
3. **Q: If you run `docker rm -f mysql8server` when using `-v ~/Desktop/mysql-datafiles:/var/lib/mysql`, is your database lost?**  
   *A:* No. The database files live on your host in `~/Desktop/mysql-datafiles`. Launching a new `mysql:8` container pointing to the same host directory immediately restores all databases and tables.

> **Bridge to Day 04:** Tomorrow we cover the remaining Docker topics: building custom images with `Dockerfile`, copying files with `docker cp`, Docker networking & container DNS, CPU/RAM resource limits (`docker stats`), and orchestrating multi-container stacks (Spark, Kafka, DBs) with **Docker Compose**.

---
*Vinod Kumar Kayartaya | vinod@vinod.co | +91 97314 24784 | https://vinod.co*
