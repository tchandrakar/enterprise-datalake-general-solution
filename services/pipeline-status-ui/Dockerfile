# Multi-stage Dockerfile for pipeline-status-ui
#
# stage 1: build the Vite bundle with node:20-alpine
# stage 2: serve dist/ with nginx:alpine (small final image, non-root)
#
# The runtime image proxies /api -> control-plane-api inside the compose network.

# ---------------- build stage ----------------
FROM node:20-alpine AS builder

WORKDIR /app

# Install deps separately for better layer caching. All deps resolve from the
# public npm registry (no private @hilabs registry); peer ranges are clean so no
# --legacy-peer-deps is needed. Use `npm ci` when a lockfile is present.
COPY package.json package-lock.json* ./
RUN if [ -f package-lock.json ]; then npm ci --no-audit --no-fund; \
    else npm install --no-audit --no-fund; fi

COPY . .

# Vite reads VITE_* at build time; allow override via build arg
ARG VITE_API_BASE=/api/v1
ARG VITE_POLL_INTERVAL_MS=2000
ENV VITE_API_BASE=${VITE_API_BASE}
ENV VITE_POLL_INTERVAL_MS=${VITE_POLL_INTERVAL_MS}

RUN npm run build

# ---------------- runtime stage ----------------
FROM nginx:1.27-alpine AS runtime

# Create non-root nginx user space (nginx user already exists in the image,
# but we need to make /var/cache writable for it).
RUN addgroup -S app && adduser -S -G app app \
 && chown -R app:app /var/cache/nginx /var/log/nginx /etc/nginx/conf.d \
 && touch /var/run/nginx.pid \
 && chown -R app:app /var/run/nginx.pid

# Remove the default site and drop ours in
RUN rm /etc/nginx/conf.d/default.conf
COPY nginx.conf /etc/nginx/conf.d/pipeline-status-ui.conf

# Bundled assets
COPY --from=builder --chown=app:app /app/dist /usr/share/nginx/html

USER app
EXPOSE 8080

HEALTHCHECK --interval=30s --timeout=3s --start-period=5s --retries=3 \
  CMD wget --quiet --spider http://localhost:8080/ || exit 1

CMD ["nginx", "-g", "daemon off;"]
