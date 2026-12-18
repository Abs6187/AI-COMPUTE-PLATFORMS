# Day 04 Assignment Report: Docker Compose, Custom Images & Docker Hub

**Module:** I — Distributed Compute Foundations & Containerized Infrastructure | **Course:** AI Compute Platforms, Applications & Trends

---

## Deliverable 1: Multi-Container Stack (`day-4/Examples/example1`)

- **Compose File:** [docker-compose.yaml](../../Examples/example1/docker-compose.yaml) (`mysql8` + `wordpress` + `phpmyadmin`)
- **`docker compose ps`:**
  ```text
  NAME                   IMAGE               COMMAND                  SERVICE      CREATED          STATUS          PORTS
  example1-wordpress-1   wordpress:latest    "docker-entrypoint.s…"   wordpress    25 seconds ago   Up 22 seconds   0.0.0.0:8080->80/tcp, [::]:8080->80/tcp
  mysql8server           mysql:8             "docker-entrypoint.s…"   mysql8       25 seconds ago   Up 23 seconds   0.0.0.0:3306->3306/tcp, [::]:3306->3306/tcp, 0.0.0.0:33060->33060/tcp, [::]:33060->33060/tcp
  phpmyadmin             phpmyadmin:latest   "/docker-entrypoint.…"   phpmyadmin   25 seconds ago   Up 21 seconds   0.0.0.0:1234->80/tcp, [::]:1234->80/tcp
  ```
- **Auto-Created Network & Volumes:**
  - Network: `35a49f610ad8   example1_default    bridge    local`
  - Volumes: `example1_mysql-datafiles`, `example1_wp_volume`
- **Database Verification (`wpdb` tables):**
  ```text
  wp_commentmeta, wp_comments, wp_links, wp_options, wp_postmeta, wp_posts,
  wp_term_relationships, wp_term_taxonomy, wp_termmeta, wp_terms, wp_usermeta, wp_users
  ```
- **Web Endpoints:** `http://localhost:8080/` → **HTTP `200`** | `http://localhost:1234/` → **HTTP `200`**
- **Cleanup:** `docker compose down -v` removed containers, network, and volumes cleanly.

---

## Deliverable 2: Custom Static Website Image (`day-4/Examples/example2`)

- **Files:** [Dockerfile](../../Examples/example2/Dockerfile), [docker-compose.yml](../../Examples/example2/docker-compose.yml), [index.html](../../Examples/example2/src/index.html)
- **Manual Build & Run (`:8085`):**
  ```powershell
  docker build -t my-awesome-site:v1 .
  docker run -d --name mysite-test -p 8085:80 my-awesome-site:v1
  ```
  - Verified `http://localhost:8085/` → **HTTP `200`**
- **Compose Build & Run (`:80`):**
  ```text
  NAME      IMAGE             COMMAND                  SERVICE   CREATED         STATUS         PORTS
  mysite    example2-mysite   "/docker-entrypoint.…"   mysite    2 seconds ago   Up 2 seconds   0.0.0.0:80->80/tcp, [::]:80->80/tcp
  ```
  - Verified `http://localhost:80/` → **HTTP `200`**

---

## Deliverable 3: Multi-Stage Docker Build (`day-4/Examples/example3`)

- **Dockerfile:** [Dockerfile](../../Examples/example3/Dockerfile) (`node:alpine` builder → `nginx:alpine` runtime)
- **Image Size Comparison (`docker image ls`):**
  ```text
  nginx:alpine              25a0ee122bb0        103MB         29.7MB
  react-movie-browser:v1    461d86b18b9a        103MB           29MB
  ```
  *(Only `553 kB` of compiled React assets were copied into the final `nginx:alpine` stage; Node, Git, and `node_modules` were excluded.)*
- **`docker history react-movie-browser:v1` (top layers):**
  ```text
  461d86b18b9a   CMD ["nginx" "-g" "daemon off;"]                0B
  <missing>      EXPOSE 80/tcp                                   0B
  <missing>      COPY /vinod/build /usr/share/nginx/html         553kB
  ```
- **Live Verification:** `docker run -d --name movie-app -p 8088:80 react-movie-browser:v1` → `http://localhost:8088/` → **HTTP `200`**.

---

## Deliverable 4: Offline Export (`save`/`load`), `buildx` & Docker Hub Push

- **`docker buildx version`:** `github.com/docker/buildx v0.39.0 360040a78d6113dc84e5d4dcdf0f438e1be7a41f`
- **Offline `.tar` Export & Import:**
  - `docker save -o my-awesome-site.tar my-awesome-site:v1` → **`28,884,992` bytes** (~`27.5 MB`)
  - `docker load -i my-awesome-site.tar` → `Loaded image: my-awesome-site:v1`
- **Docker Hub Push Commands (run after `docker login`):**
  ```powershell
  docker login
  docker tag my-awesome-site:v1 <your-dockerhub-username>/my-awesome-site:v1
  docker push <your-dockerhub-username>/my-awesome-site:v1
  ```
