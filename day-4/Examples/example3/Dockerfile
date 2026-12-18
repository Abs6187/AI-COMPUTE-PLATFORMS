FROM node:alpine AS builder
RUN apk add --no-cache git
WORKDIR /vinod
RUN git clone https://github.com/vinod-kayartaya/react-movie-browser.git .
RUN npm install
RUN npm run build

FROM nginx:alpine
COPY --from=builder /vinod/build /usr/share/nginx/html
EXPOSE 80
CMD ["nginx", "-g", "daemon off;"]

