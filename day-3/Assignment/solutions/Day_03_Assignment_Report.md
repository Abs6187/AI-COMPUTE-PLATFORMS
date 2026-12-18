# Day 03 Assignment Report: Docker Architecture, CLI, MySQL & Volumes

**Module:** I — Distributed Compute Foundations & Containerized Infrastructure | **Course:** AI Compute Platforms, Applications & Trends

---

## Deliverable 1: Docker Architecture & Runtime Resources

### `docker version`
```text
Client: Docker Engine - Community
 Version:           29.10.2
 API version:       1.57
 Go version:        go1.27.5
 Git commit:        57d3ebd
 Built:             Thu Dec 10 20:28:42 2026
 OS/Arch:           windows/amd64
 Context:           desktop-linux

Server: Docker Desktop 4.103.0 (249122)
 Engine:
  Version:          29.10.2
  API version:      1.57 (minimum version 1.40)
  Go version:       go1.27.5
  Git commit:       d47b472
  Built:            Thu Dec 10 20:26:38 2026
  OS/Arch:          linux/amd64
  Experimental:     false
 containerd:
  Version:          v2.4.2
  GitCommit:        b7a25261e029d68978bbf290df0a62fc819b3c51
 runc:
  Version:          1.5.3
  GitCommit:        v1.5.3-0-g46365c62
 docker-init:
  Version:          0.19.0
  GitCommit:        de40ad0
```

### Runtime Capacity (`docker info`)
- **CPUs:** `2`
- **Total Memory:** `4,107,382,784` bytes (~`3.83 GiB`, capped via `.wslconfig`)
- **Storage Driver:** `overlayfs`

---

## Deliverable 2: Basic Docker Commands & Container Lifecycle

### `docker logs myweb` (after `GET http://localhost:8080` → `200`)
```text
/docker-entrypoint.sh: Launching /docker-entrypoint.d/10-listen-on-ipv6-by-default.sh
...
/docker-entrypoint.sh: Configuration complete; ready for start up
172.17.0.1 - - [18/Dec/2026:04:12:17 +0000] "GET / HTTP/1.1" 200 896 "-" "Mozilla/5.0 (Windows NT; Windows NT 10.0; en-IN) WindowsPowerShell/5.1.26100.10248" "-"
2026/12/18 04:12:15 [notice] 1#1: nginx/1.31.11
2026/12/18 04:12:15 [notice] 1#1: OS: Linux 6.18.33.1-microsoft-standard-WSL2
```

### `docker exec myweb sh -c "hostname -i; ls /usr/share/nginx/html"`
```text
172.17.0.2
50x.html
index.html
```

### `docker image ls` (after `docker image rm hello-world`)
```text
IMAGE           ID             DISK USAGE   CONTENT SIZE   EXTRA
alpine:latest   deacde40308b       13.1MB         3.97MB
nginx:alpine    25a0ee122bb0        103MB         29.7MB
```

---

## Deliverable 3: MySQL 8 Server with Port Mapping & Bind Mount

### `docker ps --filter "name=mysql8server"`
```text
CONTAINER ID   IMAGE     COMMAND                  CREATED          STATUS          PORTS                                         NAMES
c73f16fbbc5b   mysql:8   "docker-entrypoint.s…"   23 seconds ago   Up 22 seconds   0.0.0.0:3306->3306/tcp, [::]:3306->3306/tcp   mysql8server
```

### Host Bind Mount Directory (`mysql-datafiles/`)
Generated InnoDB & system files on host (`ibdata1`, `ibtmp1`, `mysql.ibd`, `undo_001`, `undo_002`, `binlog.000001`, `mysql/`, `performance_schema/`, `sys/`, and TLS certificates).

---

## Deliverable 4: Data Persistence Across Container Deletion

1. Created `cdac_ai.students` inside `mysql8server` and inserted 3 rows.
2. Destroyed `mysql8server`:
   ```text
   docker stop mysql8server
   docker rm mysql8server
   docker ps -a --filter "name=mysql8server"   # Empty
   ```
3. Launched `mysql8server_v2` mounted to the same host directory and queried `SELECT * FROM cdac_ai.students;`:
   ```text
   id	name	topic
   1	Aarav	Spark Core
   2	Diya	Docker Volumes
   3	Kabir	MySQL in Containers
   ```

---

## Deliverable 5: Named Volumes & `docker system df`

### `docker volume inspect lab_notes_vol`
```json
[
    {
        "CreatedAt": "2026-12-18T04:15:03Z",
        "Driver": "local",
        "Labels": null,
        "Mountpoint": "/var/lib/docker/volumes/lab_notes_vol/_data",
        "Name": "lab_notes_vol",
        "Options": null,
        "Scope": "local"
    }
]
```

### Read Back from Second Alpine Container (`cat /data/notes.txt`)
```text
Docker Day 03 Persistence Test
```

### `docker system df`
```text
TYPE            TOTAL     ACTIVE    SIZE      RECLAIMABLE
Images          4         0         2.413GB   2.413GB (99%)
Containers      0         0         0B        0B
Local Volumes   1         0         31B       31B (100%)
Build Cache     0         0         0B        0B
```

---

## Deliverable 6: Production-Grade PostgreSQL 16 (`pg16server`)

### `docker ps --filter "name=pg16server"`
```text
CONTAINER ID   IMAGE                COMMAND                  CREATED          STATUS                    PORTS                                         NAMES
e447287518ec   postgres:16-alpine   "docker-entrypoint.s…"   11 seconds ago   Up 10 seconds (healthy)   0.0.0.0:5432->5432/tcp, [::]:5432->5432/tcp   pg16server
```

### `SELECT * FROM model_runs;`
```text
CREATE TABLE
INSERT 0 1
 run_id | model_name | accuracy
--------+------------+----------
      1 | xgboost_v1 |     0.94
(1 row)
```

---

## Deliverable 7: WordPress (`wp_server`) Connected to MySQL (`mysql8server_v2`)

### `docker ps --filter "name=wp_server"`
```text
CONTAINER ID   IMAGE              COMMAND                  CREATED          STATUS          PORTS                                     NAMES
fe3d9605bfbe   wordpress:latest   "docker-entrypoint.s…"   10 seconds ago   Up 10 seconds   0.0.0.0:8090->80/tcp, [::]:8090->80/tcp   wp_server
```

### WordPress Initialization & HTTP Endpoint (`http://localhost:8090`)
- Container logs confirmed WordPress copied files to `/var/www/html`, generated `wp-config.php` with `WORDPRESS_DB_HOST=host.docker.internal:3306` (`wordpress_db`), and started Apache (`AH00094: Command line: 'apache2 -D FOREGROUND'`).
- HTTP check on `http://localhost:8090` returned a redirect to the WordPress setup wizard (`/wp-admin/install.php`).
- Cleaned up all temporary containers and volumes (`wp_server`, `mysql8server_v2`, `wp_content`, `pg16server`, `pg16_data`, `lab_notes_vol`, and `mysql-datafiles/`).
