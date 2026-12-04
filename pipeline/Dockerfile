# ==============================================================================
# Stage 1: Build Elixir OTP Release + Rustler NIF (multi-arch arm64/amd64)
# ==============================================================================
FROM elixir:1.17-slim AS builder

ENV MIX_ENV=prod
ENV RUSTUP_HOME=/usr/local/rustup
ENV CARGO_HOME=/usr/local/cargo
ENV PATH="/usr/local/cargo/bin:${PATH}"

RUN apt-get update -y && \
    apt-get install -y --no-install-recommends \
      build-essential \
      ca-certificates \
      curl \
      git \
      pkg-config \
      libssl-dev && \
    curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y --profile minimal --default-toolchain stable && \
    rm -rf /var/lib/apt/lists/*

WORKDIR /app

RUN mix local.hex --force && mix local.rebar --force

# Fetch Elixir dependencies first for layer caching
COPY mix.exs ./
COPY config/config.exs config/prod.exs ./config/
RUN mix deps.get --only prod && mix deps.compile

# Copy vendor JS assets from Phoenix & LiveView deps into priv/static/assets
COPY priv ./priv
RUN mix assets.copy

# Copy application source, runtime config, release scripts, and Rust NIF crate
COPY config/runtime.exs ./config/
COPY rel ./rel
COPY lib ./lib
COPY native ./native

# Compile Elixir + Rustler NIF in release mode and assemble OTP release
RUN mix compile && mix release

# ==============================================================================
# Stage 2: Minimal Runtime Image
# ==============================================================================
FROM debian:bookworm-slim AS runtime

RUN apt-get update -y && \
    apt-get install -y --no-install-recommends \
      ca-certificates \
      libncurses6 \
      libstdc++6 \
      locales \
      openssl \
      curl && \
    sed -i '/en_US.UTF-8/s/^# //g' /etc/locale.gen && \
    locale-gen && \
    rm -rf /var/lib/apt/lists/*

ENV LANG=en_US.UTF-8
ENV LANGUAGE=en_US:en
ENV LC_ALL=en_US.UTF-8
ENV MIX_ENV=prod
ENV PHX_SERVER=true

WORKDIR /app

COPY --from=builder /app/_build/prod/rel/pulse_stream ./

EXPOSE 4000 9000 4369 9100-9105

ENTRYPOINT ["/app/bin/pulse_stream"]
CMD ["start"]
