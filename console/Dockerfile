# syntax=docker/dockerfile:1

FROM node:24-alpine AS build
WORKDIR /app

COPY package.json package-lock.json ./
# No dependency needs an install-time lifecycle script; --ignore-scripts blocks
# arbitrary install-time code execution (esbuild/vite optional deps ship binaries
# in their packages and work without postinstall).
RUN npm ci --ignore-scripts

COPY . .
RUN npm run build

FROM nginx:1.27-alpine AS runtime
# nginx:1.27-alpine ships the `nginx` user/group as uid/gid 101.
RUN rm -rf /usr/share/nginx/html/* \
 && mkdir -p /tmp/client_temp /tmp/proxy_temp /tmp/fastcgi_temp /tmp/uwsgi_temp /tmp/scgi_temp \
 && chown -R 101:101 /tmp/client_temp /tmp/proxy_temp /tmp/fastcgi_temp /tmp/uwsgi_temp /tmp/scgi_temp
COPY --chown=101:101 --from=build /app/dist /usr/share/nginx/html
# Replace the stock main config (no `user` directive, pid/temp/logs non-root).
COPY --chown=101:101 nginx.main.conf /etc/nginx/nginx.conf
COPY --chown=101:101 nginx.conf /etc/nginx/conf.d/default.conf

USER 101:101
EXPOSE 8080
HEALTHCHECK --interval=30s --timeout=3s --start-period=5s --retries=3 \
  CMD wget -q -O /dev/null http://127.0.0.1:8080/healthz || exit 1

# Skip /docker-entrypoint.sh: its scripts expect root and a writable rootfs.
ENTRYPOINT []
CMD ["nginx", "-g", "daemon off;"]
