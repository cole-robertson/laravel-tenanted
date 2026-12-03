FROM rust:1.99-bookworm AS builder
WORKDIR /app
COPY Cargo.toml Cargo.lock* rust-toolchain.toml ./
COPY src ./src
RUN cargo build --release

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates curl && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY --from=builder /app/target/release/deployable-saas /usr/local/bin/deployable-saas
RUN mkdir -p /data/tenants

ENV APP_ENV=production
ENV APP_URL=http://localhost:8000
ENV CENTRAL_DATABASE_URL="sqlite:///data/central.sqlite3?mode=rwc"
ENV TENANT_DATABASE_URL_TEMPLATE="sqlite:///data/tenants/{tenant}/main.sqlite3?mode=rwc"
ENV TENANT_BASE_DOMAIN=myapp.test
ENV TENANT_MAX_OPEN=64

EXPOSE 8000
HEALTHCHECK --interval=15s --timeout=3s --retries=3 CMD curl -fsS http://127.0.0.1:8000/health || exit 1
CMD ["deployable-saas", "serve", "--host", "0.0.0.0", "--port", "8000"]
