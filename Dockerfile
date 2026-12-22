# syntax=docker/dockerfile:1
FROM node:22-alpine AS build
WORKDIR /app
COPY package.json package-lock.json tsconfig.base.json ./
COPY packages/verify/package.json packages/verify/
COPY apps/server/package.json apps/server/
COPY apps/dashboard/package.json apps/dashboard/
COPY tools/chaos/package.json tools/chaos/
RUN npm ci --ignore-scripts
COPY packages packages
COPY apps apps
COPY tools tools
RUN npm run build -w @hookrelay/verify \
 && npm run build -w @hookrelay/server \
 && npm run build -w @hookrelay/dashboard \
 && npm run build -w @hookrelay/chaos

FROM node:22-alpine AS runtime
ENV NODE_ENV=production
WORKDIR /app
COPY package.json package-lock.json ./
COPY packages/verify/package.json packages/verify/
COPY apps/server/package.json apps/server/
COPY apps/dashboard/package.json apps/dashboard/
COPY tools/chaos/package.json tools/chaos/
RUN npm ci --omit=dev --ignore-scripts -w @hookrelay/server -w @hookrelay/verify -w @hookrelay/chaos && npm cache clean --force
COPY --from=build /app/packages/verify/dist packages/verify/dist
COPY --from=build /app/apps/server/dist apps/server/dist
COPY --from=build /app/tools/chaos/dist tools/chaos/dist
COPY apps/server/migrations apps/server/migrations
COPY --from=build /app/apps/dashboard/dist /app/dashboard
ENV DASHBOARD_DIR=/app/dashboard
USER node
EXPOSE 3000 9465
CMD ["node", "apps/server/dist/api-main.js"]
