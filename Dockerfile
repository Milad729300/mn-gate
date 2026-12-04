# Optional: same gate as a Docker service (Render "Docker" runtime). The Node runtime works too via "npm install" postinstall.
FROM node:22-alpine
RUN apk add --no-cache curl unzip ca-certificates
WORKDIR /app
COPY . .
RUN sh setup.sh
ENV NODE_ENV=production
CMD ["node", "server.js"]
