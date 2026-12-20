# syntax=docker/dockerfile:1

# ---------------------------------------------------------------------------
# build：全量依赖，构建 Vite SPA（dist/）并做一次 tsc --noEmit 类型检查
# ---------------------------------------------------------------------------
FROM node:24-bookworm-slim@sha256:115c0283a4266dd3efe6c0cd3841738842d8fd66fb8b4fd2eebbaee2ff7d27b8 AS build
WORKDIR /app
COPY package.json package-lock.json tsconfig.json ./
RUN npm ci --ignore-scripts
COPY index.html vite.config.ts postcss.config.js ./
COPY src ./src
COPY server ./server
RUN npm run build && npm prune --omit=dev --ignore-scripts

# ---------------------------------------------------------------------------
# runtime：单镜像同时跑 BFF + 静态 SPA（Node 24 原生跑 server/index.ts）
# ---------------------------------------------------------------------------
FROM node:24-bookworm-slim@sha256:115c0283a4266dd3efe6c0cd3841738842d8fd66fb8b4fd2eebbaee2ff7d27b8
ENV NODE_ENV=production \
    STUDIO_STATIC_DIR=/app/dist \
    PORT=8787 \
    HOST=0.0.0.0 \
    STUDIO_DB_SCHEMA=studio
WORKDIR /app
COPY --from=build --chown=node:node /app/node_modules ./node_modules
COPY --from=build --chown=node:node /app/server ./server
COPY --from=build --chown=node:node /app/dist ./dist
COPY --from=build --chown=node:node /app/package.json ./package.json
USER node
EXPOSE 8787
CMD ["node", "server/index.ts"]
