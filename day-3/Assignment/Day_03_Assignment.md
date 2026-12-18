# Day 03 Assignment & Micro-Detailed Lab Guide: Docker Architecture, CLI, MySQL & Volumes

**Module I: Distributed Compute Foundations & Containerized Infrastructure**  
*Course: AI Compute Platforms, Applications & Trends (PGCP-AI) | Instructor: Vinod Kumar Kayartaya*

> **How to Complete This Assignment:** This document is written as a step-by-step, micro-detailed lab guide. Follow every command in order, read the **"Why This Happens"** explanations after each step, and capture the **Deliverables** listed at the end of each part for submission.

---

## Prerequisites
1. Ensure **Docker Desktop** (macOS/Windows) or **Docker Engine** (Linux) is installed and running.
2. Open a fresh Terminal (`Terminal` / `iTerm2` on macOS, `PowerShell` / `Git Bash` on Windows, or `bash` on Linux).
3. Verify you are in your home directory (or know your current directory) by running:
   ```bash
   pwd
   ```

---

## Part 1: Exploring Docker Architecture & Runtime Resources

**Goal:** Verify that the Docker CLI (Client) can talk to the Docker Daemon (Server) and inspect the CPU, Memory, and Storage allocated to your Docker Runtime.

### Step 1.1 — Check Docker Client and Server Versions
Run:
```bash
docker version
```
**What to Observe:**
- You should see **two** sections: `Client:` and `Server: Docker Engine - Community`.
- Notice the `OS/Arch` under `Server:`—even on macOS or Windows, the Server OS is **`linux/amd64`** or **`linux/arm64`** because Docker Desktop runs a lightweight Linux Kernel VM!
- *Troubleshooting:* If you see `Cannot connect to the Docker daemon`, start Docker Desktop and wait 15–30 seconds before retrying.

### Step 1.2 — Inspect Docker Runtime Capacity
Run:
```bash
docker info
```
**What to Observe:** Look for these lines in the output:
- `Containers:` (Total, Running, Paused, Stopped)
- `Images:` (Number of locally cached images)
- `Storage Driver:` (typically `overlay2`)
- `CPUs:` and `Total Memory:` (This is the **Docker Runtime** pool—e.g., 6 CPUs, 8 GB RAM—shared by all containers).

**Deliverable 1:** Paste the output of `docker version` and list your `CPUs`, `Total Memory`, and `Storage Driver` from `docker info`.

---

## Part 2: Basic Docker Commands & Container Lifecycle

**Goal:** Practice `pull`, `image ls`, `run`, `ps`, `logs`, `stop`, `start`, `kill`, `exec`, `rm`, and `image rm`.

### Step 2.1 — Pull Images Without Running Them
Download two small official images from Docker Hub:
```bash
docker pull hello-world
docker pull nginx:alpine
```
Verify they are stored in Docker's local image cache:
```bash
docker image ls
```
**Why This Happens:** `docker pull` downloads read-only image layers into Docker Storage without creating a container. Notice `nginx:alpine` is much smaller than standard Linux images because Alpine Linux is minimal (~40–50 MB).

### Step 2.2 — Run a Short-Lived Container vs. a Detached Background Container
1. Run `hello-world`:
   ```bash
   docker run hello-world
   ```
   **What to Observe:** It prints `"Hello from Docker!"` and **exits immediately**.
2. Run `nginx:alpine` in the background (`-d`) with a custom name (`--name`) and port mapping (`-p 8080:80`):
   ```bash
   docker run -d --name myweb -p 8080:80 nginx:alpine
   ```
3. Check running containers vs. all containers:
   ```bash
   docker ps
   docker ps -a
   ```
   **Why This Happens:**
   - `docker ps` only shows **currently running** containers (`myweb`).
   - `docker ps -a` shows **all** containers, including `hello-world` with status `Exited (0)`.

### Step 2.3 — Inspect Logs & Execute Commands Inside a Running Container
1. Open `http://localhost:8080` in your browser (or run `curl http://localhost:8080` in terminal). You should see *"Welcome to nginx!"*.
2. Check the container's logs:
   ```bash
   docker logs myweb
   ```
   Notice your HTTP `GET /` request is logged with status `200`!
3. Open an interactive shell inside `myweb`:
   ```bash
   docker exec -it myweb sh
   ```
   Inside the container shell, run:
   ```sh
   hostname -i
   ls /usr/share/nginx/html
   exit
   ```
   **Why This Happens:** `hostname -i` prints the container's private bridge IP (e.g., `172.17.0.2`). Your host port `8080` forwards traffic to `172.17.0.2:80`.

### Step 2.4 — Stop, Start, Kill, and Remove
1. Gracefully stop `myweb` and verify it is stopped:
   ```bash
   docker stop myweb
   docker ps -a
   ```
2. Start the same container again:
   ```bash
   docker start myweb
   docker ps
   ```
3. Forcefully terminate `myweb` with `kill` (sends `SIGKILL` immediately) and then remove it:
   ```bash
   docker kill myweb
   docker rm myweb
   ```
4. Remove the `hello-world` container and image:
   ```bash
   docker ps -a
   docker rm <hello-world-container-id-or-name>
   docker image rm hello-world
   ```

**Deliverable 2:** Paste the terminal output showing `docker logs myweb`, `hostname -i` from inside `myweb`, and `docker image ls` after removing `hello-world`.

---

## Part 3: Running MySQL 8 Server with Port Mapping & Bind Mount Volume

**Goal:** Launch a MySQL 8 database server inside Docker, map port `3306`, configure the root password via an environment variable, and persist database files to a host folder.

### Step 3.1 — Prepare the Host Data Directory
Navigate to your home directory and create the folder where MySQL will store its files on your host machine:
```bash
cd ~
mkdir -p ./Desktop/mysql-datafiles
ls -la ./Desktop/mysql-datafiles
```
*(Verify the folder is currently empty.)*

### Step 3.2 — Launch the MySQL 8 Container
Run the exact command demonstrated in class:
```bash
docker run -dp 3306:3306 --name mysql8server \
  -e MYSQL_ROOT_PASSWORD=Welcome#123 \
  -v ./Desktop/mysql-datafiles:/var/lib/mysql \
  mysql:8
```
> **Note for Windows PowerShell users:** Use `${PWD}/Desktop/mysql-datafiles:/var/lib/mysql` (from `C:\Users\<yourname>`) or `%USERPROFILE%\Desktop\mysql-datafiles:/var/lib/mysql` in Command Prompt.
> **Note if port 3306 is already in use:** If you already have a local MySQL installed on your machine, use `-dp 3307:3306` instead of `-dp 3306:3306`.

### Step 3.3 — Monitor Startup Logs
MySQL takes 15–30 seconds on first boot to initialize system tables. Watch the logs live:
```bash
docker logs -f mysql8server
```
Wait until you see:
`ready for connections. Version: '8.x.x' socket: '/var/run/mysqld/mysqld.sock' port: 3306`
Press **`Ctrl + C`** to stop following logs (this does NOT stop the container).

### Step 3.4 — Inspect the Host Volume Directory
Check your host directory now:
```bash
ls -la ./Desktop/mysql-datafiles
```
**Why This Happens:** Even though MySQL is running inside an isolated Linux container (`Oracle Linux` base OS), its `/var/lib/mysql` directory is **bind-mounted** to your host's `~/Desktop/mysql-datafiles`. All InnoDB datafiles (`ibdata1`, `mysql/`, `sys/`, etc.) are written directly to your host disk!

**Deliverable 3:** Screenshot or terminal output of `docker ps` showing `mysql8server` running, plus `ls -la ./Desktop/mysql-datafiles` showing the generated MySQL files on your host.

---

## Part 4: Using `docker exec` & Proving Data Persistence Across Container Deletion

**Goal:** Create a database and table inside `mysql8server`, **delete** the container completely, launch a **new** container, and prove that your data survived.

### Step 4.1 — Connect to MySQL Inside the Container
Use `docker exec -it` to launch the `mysql` CLI client inside `mysql8server`:
```bash
docker exec -it mysql8server mysql -uroot -pWelcome#123
```
*(You are now at the `mysql>` prompt!)*

### Step 4.2 — Create a Database, Table, and Sample Data
Run the following SQL statements at the `mysql>` prompt:
```sql
CREATE DATABASE cdac_ai;
USE cdac_ai;

CREATE TABLE students (
    id INT PRIMARY KEY AUTO_INCREMENT,
    name VARCHAR(100) NOT NULL,
    topic VARCHAR(100) NOT NULL
);

INSERT INTO students (name, topic) VALUES
('Aarav', 'Spark Core'),
('Diya', 'Docker Volumes'),
('Kabir', 'MySQL in Containers');

SELECT * FROM students;
EXIT;
```

### Step 4.3 — Destroy the Container!
Now simulate a container crash, upgrade, or accidental deletion:
```bash
docker stop mysql8server
docker rm mysql8server
docker ps -a
```
Confirm `mysql8server` no longer exists anywhere in `docker ps -a`.

### Step 4.4 — Recreate a New Container Using the Same Volume
Launch a brand-new container named `mysql8server_v2` pointing to the **same** host folder:
```bash
docker run -dp 3306:3306 --name mysql8server_v2 \
  -e MYSQL_ROOT_PASSWORD=Welcome#123 \
  -v ./Desktop/mysql-datafiles:/var/lib/mysql \
  mysql:8
```
Wait 5–10 seconds for MySQL to start, then query your table:
```bash
docker exec -it mysql8server_v2 mysql -uroot -pWelcome#123 -e "SELECT * FROM cdac_ai.students;"
```
**What to Observe:** All 3 rows (`Aarav`, `Diya`, `Kabir`) are still intact!
**Why This Happens:** Container writable layers are ephemeral, but **Volumes / Bind Mounts** decouple data from the container lifecycle.

**Deliverable 4:** Paste the terminal output showing `docker rm mysql8server` followed by `SELECT * FROM cdac_ai.students;` returning all 3 rows from `mysql8server_v2`.

---

## Part 5: Named Volumes & `* prune` Cleanup Commands

**Goal:** Compare Bind Mounts with Docker **Named Volumes**, and learn how to reclaim disk space safely using `prune`.

### Step 5.1 — Create and Use a Named Volume
1. Create a Docker-managed Named Volume:
   ```bash
   docker volume create lab_notes_vol
   docker volume ls
   docker volume inspect lab_notes_vol
   ```
2. Run a temporary Alpine container (`--rm` auto-deletes the container when it exits), write a file into `/data`, and exit:
   ```bash
   docker run --rm -v lab_notes_vol:/data alpine sh -c "echo 'Docker Day 03 Persistence Test' > /data/notes.txt"
   ```
3. Launch a second temporary container and read the file back:
   ```bash
   docker run --rm -v lab_notes_vol:/data alpine cat /data/notes.txt
   ```

### Step 5.2 — Check Disk Usage & Clean Up with `prune`
1. Check how much disk space Docker is using:
   ```bash
   docker system df
   ```
2. Stop and remove your MySQL test container (`mysql8server_v2`) when you are done:
   ```bash
   docker stop mysql8server_v2
   ```
3. Run targeted prune commands:
   ```bash
   docker container prune -f
   docker image prune -f
   docker volume rm lab_notes_vol
   ```
   *(Note: `docker system prune` cleans stopped containers, unused networks, dangling images, and build cache all at once. Adding `--volumes` also deletes unused named volumes—use with caution!)*

**Deliverable 5:** Paste the output of `docker volume inspect lab_notes_vol`, `cat /data/notes.txt` from the second Alpine container, and `docker system df`.

---

## Part 6: Running a Robust PostgreSQL 16 Container (Production Options)

**Goal:** Combine everything learned today—detached mode, port mapping, environment variables, named volumes, restart policies, resource limits, log rotation, and healthchecks—to launch a production-grade **PostgreSQL 16** container.

### Step 6.1 — Launch `pg16server` with All Useful Production Flags
Run:
```bash
docker run -d \
  --name pg16server \
  -p 5432:5432 \
  -e POSTGRES_USER=aiadmin \
  -e POSTGRES_PASSWORD=StrongPass#2026 \
  -e POSTGRES_DB=ml_metadata \
  -v pg16_data:/var/lib/postgresql/data \
  --restart unless-stopped \
  --memory=512m \
  --cpus=1.0 \
  --log-opt max-size=10m \
  --log-opt max-file=3 \
  --health-cmd="pg_isready -U aiadmin -d ml_metadata" \
  --health-interval=10s \
  --health-timeout=5s \
  --health-retries=5 \
  postgres:16-alpine
```

**Understanding Every Flag:**
- `--restart unless-stopped`: Automatically restarts PostgreSQL if it crashes or when your machine/Docker Desktop reboots (unless you explicitly ran `docker stop`).
- `--memory=512m --cpus=1.0`: Prevents a runaway query from exhausting your host RAM/CPU.
- `--log-opt max-size=10m --log-opt max-file=3`: Caps log files at 3 × 10 MB = 30 MB max so logs never fill your disk.
- `--health-cmd=...`: Tells Docker to periodically run `pg_isready` inside the container and report `(healthy)` in `docker ps`.

### Step 6.2 — Verify Health Status & Interact via `psql`
1. Wait ~10 seconds, then check `docker ps` until `STATUS` shows `(healthy)`:
   ```bash
   docker ps --filter "name=pg16server"
   ```
2. Connect using `docker exec -it` and create a table:
   ```bash
   docker exec -it pg16server psql -U aiadmin -d ml_metadata -c "
   CREATE TABLE model_runs (
       run_id SERIAL PRIMARY KEY,
       model_name VARCHAR(64),
       accuracy NUMERIC(4,2)
   );
   INSERT INTO model_runs (model_name, accuracy) VALUES ('xgboost_v1', 0.94);
   SELECT * FROM model_runs;
   "
   ```
3. Clean up when finished:
   ```bash
   docker rm -f pg16server
   docker volume rm pg16_data
   ```

**Deliverable 6:** Paste `docker ps --filter "name=pg16server"` showing `(healthy)` status and the `SELECT * FROM model_runs;` output.

---

## Part 7: Running a Robust WordPress Container Connected to MySQL (`docker run`)

**Goal:** Launch a **WordPress** container using `docker run` with all production options (named volume, restart policy, resource caps, log rotation, and environment variables) and connect it to your running `mysql8server` container.

### Step 7.1 — Ensure `mysql8server` Is Running & Create `wordpress_db`
If you stopped `mysql8server_v2` in Part 5, start it again (or launch `mysql8server` on port `3306`):
```bash
docker start mysql8server_v2
```
Create a dedicated database for WordPress inside MySQL:
```bash
docker exec -it mysql8server_v2 mysql -uroot -pWelcome#123 -e "CREATE DATABASE IF NOT EXISTS wordpress_db;"
```

### Step 7.2 — Launch `wp_server` with All Useful Production Flags
Run:
```bash
docker run -d \
  --name wp_server \
  -p 8090:80 \
  --add-host=host.docker.internal:host-gateway \
  -e WORDPRESS_DB_HOST=host.docker.internal:3306 \
  -e WORDPRESS_DB_USER=root \
  -e WORDPRESS_DB_PASSWORD=Welcome#123 \
  -e WORDPRESS_DB_NAME=wordpress_db \
  -v wp_content:/var/www/html \
  --restart unless-stopped \
  --memory=512m \
  --cpus=1.0 \
  --log-opt max-size=10m \
  --log-opt max-file=3 \
  wordpress:latest
```

**Understanding Every Flag:**
- `--add-host=host.docker.internal:host-gateway`: Lets the WordPress container reach your host machine's port `3306` (`mysql8server_v2`) across macOS, Windows, and Linux.
- `-e WORDPRESS_DB_*`: Automatically configures WordPress's database connection on first boot.
- `-v wp_content:/var/www/html`: Persists uploaded media, themes, plugins, and `wp-config.php` in a Named Volume.
- `--restart unless-stopped`, `--memory=512m`, `--cpus=1.0`, `--log-opt ...`: Production reliability, cgroup resource caps, and log rotation.

### Step 7.3 — Verify WordPress in Browser & Clean Up
1. Check container status and logs:
   ```bash
   docker ps --filter "name=wp_server"
   docker logs --tail 15 wp_server
   ```
2. Open `http://localhost:8090` in your browser (or run `curl -I http://localhost:8090`). You should see the **WordPress Language / Setup** page (`HTTP/1.1 200 OK` or redirect to `/wp-admin/install.php`).
3. Clean up when finished:
   ```bash
   docker rm -f wp_server mysql8server_v2
   docker volume rm wp_content
   ```

**Deliverable 7:** Paste `docker ps --filter "name=wp_server"` and `curl -I http://localhost:8090` (or a browser screenshot of the WordPress setup screen).

---

## Summary Submission Checklist
Submit a single PDF/Markdown report containing:
1. **Deliverable 1:** `docker version` + runtime specs (`CPUs`, `Total Memory`, `Storage Driver`) from `docker info`.
2. **Deliverable 2:** `docker logs myweb`, `hostname -i` inside `myweb`, and `docker image ls`.
3. **Deliverable 3:** `docker ps` showing `mysql8server` + `ls -la ./Desktop/mysql-datafiles`.
4. **Deliverable 4:** Proof of persistence (`docker rm mysql8server` + `SELECT * FROM cdac_ai.students;` from `mysql8server_v2`).
5. **Deliverable 5:** `docker volume inspect lab_notes_vol`, Alpine volume read output, and `docker system df`.
6. **Deliverable 6:** `docker ps` showing `(healthy)` for `pg16server` + `SELECT * FROM model_runs;` output.
7. **Deliverable 7:** `docker ps` for `wp_server` + `curl -I http://localhost:8090` (or WordPress setup screenshot).
