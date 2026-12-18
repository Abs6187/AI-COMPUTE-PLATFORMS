FROM nginx:alpine

# Bake static website files from ./src directly into the NGINX web root
COPY ./src /usr/share/nginx/html

EXPOSE 80

# Run NGINX in the foreground so the container stays alive
CMD ["nginx", "-g", "daemon off;"]

# ------------------------------------------------------------------------------
# Reference: Installing Node.js & Python inside a Dockerfile
# ------------------------------------------------------------------------------
# Option 1 — On Alpine-based images (lightweight, uses `apk`):
#   RUN apk add --no-cache nodejs npm python3 py3-pip
#
# Option 2 — On Debian/Ubuntu-based images (uses `apt-get`):
#   RUN apt-get update && apt-get install -y --no-install-recommends \
#       nodejs npm python3 python3-pip \
#       && rm -rf /var/lib/apt/lists/*
#
# Option 3 — Use official prebuilt base images directly (recommended):
#   FROM node:20-alpine        # Node.js + npm pre-installed
#   FROM python:3.11-alpine    # Python 3.11 + pip pre-installed
# ------------------------------------------------------------------------------
