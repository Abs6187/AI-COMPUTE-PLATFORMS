# Stage 1: Build the React app using Node.js
FROM node:20-alpine AS builder
WORKDIR /app

# Copy package manifests first to leverage Docker layer caching
COPY package*.json ./
RUN npm ci

# Copy source code and produce production build in /app/build
COPY . .
RUN npm run build

# Stage 2: Serve static build via lightweight NGINX
FROM nginx:alpine
COPY --from=builder /app/build /usr/share/nginx/html

EXPOSE 80
CMD ["nginx", "-g", "daemon off;"]
