FROM node:22-alpine AS build
WORKDIR /opt/dashboard
COPY web/dashboard/package.json web/dashboard/package-lock.json ./
RUN npm ci --no-audit --no-fund
COPY web/dashboard/index.html web/dashboard/tsconfig.json web/dashboard/vite.config.ts ./
COPY web/dashboard/public/ ./public/
COPY web/dashboard/src/ ./src/
RUN npm run build

FROM nginx:1.28-alpine
COPY infra/docker/dashboard/default.conf /etc/nginx/conf.d/default.conf
COPY --from=build /opt/dashboard/dist/ /usr/share/nginx/html/
