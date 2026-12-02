# syntax=docker/dockerfile:1

# =============================================================================
# Imagen de la demo UI (React + Vite) servida como archivos estáticos
# =============================================================================
# Ojo con el contexto: es la RAÍZ del repo, no apps/demo-ui. La UI depende del
# workspace igual que las apps NestJS (lockfile, @poc/contracts), así que
# necesita ver el monorepo entero:
#
#   docker build -f apps/demo-ui/Dockerfile -t demo-ui .
#
# Etapas:
#   build   → instala dependencias, compila contracts y arma el bundle
#   runtime → nginx sirviendo dist/ (sin Node ni Vite en producción)
# =============================================================================

# ---------------------------------------------------------------------------
# 1. BUILD
# ---------------------------------------------------------------------------
FROM node:24.21.0-bookworm-slim AS build

# La misma versión que fija el package.json raíz (packageManager).
RUN npm install -g pnpm@12.11.2

WORKDIR /app

# Manifiestos primero para aprovechar la caché de Docker: mientras no cambien
# las dependencias, esta capa no se reinstala. Se copian TODOS los manifiestos
# del workspace porque `pnpm install --frozen-lockfile` valida los importers
# del lockfile, igual que en el Dockerfile raíz.
COPY package.json pnpm-lock.yaml pnpm-workspace.yaml ./
COPY apps/activation-api/package.json ./apps/activation-api/
COPY apps/billing-service/package.json ./apps/billing-service/
COPY apps/provisioning-service/package.json ./apps/provisioning-service/
COPY apps/notification-service/package.json ./apps/notification-service/
COPY apps/demo-ui/package.json ./apps/demo-ui/
COPY libs/contracts/package.json ./libs/contracts/
COPY libs/kafka-toolkit/package.json ./libs/kafka-toolkit/

RUN pnpm install --frozen-lockfile

COPY libs ./libs
COPY apps/demo-ui ./apps/demo-ui

# Vite lee import.meta.env.VITE_* en BUILD TIME: la URL de la API queda
# horneada en el bundle. Cambiarla exige rebuild, no un restart.
ARG VITE_API_URL=http://localhost:3000
ENV VITE_API_URL=${VITE_API_URL}

# contracts primero: la UI importa sus TIPOS (import type) y `tsc --noEmit`
# los resuelve desde dist/. Vite no lo bundlea, pero el typecheck sí lo lee.
RUN pnpm --filter @poc/contracts build \
 && pnpm --filter @poc/demo-ui build

# ---------------------------------------------------------------------------
# 2. RUNTIME: nginx con solo el bundle estático
# ---------------------------------------------------------------------------
FROM nginx:1.30.8-alpine AS runtime

COPY apps/demo-ui/nginx.conf /etc/nginx/conf.d/default.conf
COPY --from=build /app/apps/demo-ui/dist /usr/share/nginx/html

# Solo informativo: Compose publica el 5173 del host contra el 80 interno.
EXPOSE 80
