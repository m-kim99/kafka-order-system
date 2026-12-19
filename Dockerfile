# syntax=docker/dockerfile:1
# One image for all services; pick one with `command: node services/<name>/dist/main.js`.

FROM node:22-alpine AS build
WORKDIR /app
COPY package.json package-lock.json* ./
COPY web/package.json web/
RUN npm ci --no-audit --no-fund
COPY . .
RUN npm run build -w web && node scripts/build.mjs

FROM node:22-alpine AS prod-deps
WORKDIR /app
COPY package.json package-lock.json* ./
COPY web/package.json web/
RUN npm ci --omit=dev --workspaces=false --no-audit --no-fund

FROM node:22-alpine AS runtime
ENV NODE_ENV=production
WORKDIR /app
RUN apk add --no-cache tini wget
COPY --from=prod-deps /app/node_modules ./node_modules
COPY package.json ./
COPY --from=build /app/services/gateway/dist ./services/gateway/dist
COPY --from=build /app/services/order-service/dist ./services/order-service/dist
COPY --from=build /app/services/inventory-service/dist ./services/inventory-service/dist
COPY --from=build /app/services/payment-service/dist ./services/payment-service/dist
COPY --from=build /app/services/notification-service/dist ./services/notification-service/dist
COPY --from=build /app/web/dist ./web/dist
USER node
EXPOSE 8080
ENTRYPOINT ["/sbin/tini", "--"]
CMD ["node", "--enable-source-maps", "services/gateway/dist/main.js"]
