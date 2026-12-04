FROM python:3.12-bookworm

ARG JULIA_VERSION=1.12.3
ARG JULIA_ARCH=x86_64
ARG JULIA_S3_ARCH=x64
ARG MATPOWER_VERSION=8.0

ENV DEBIAN_FRONTEND=noninteractive
ENV PYTHONUNBUFFERED=1
ENV PIP_DISABLE_PIP_VERSION_CHECK=1
ENV JULIA_DEPOT_PATH=/opt/powermodelconverter/.julia_depot
ENV JULIA_BIN=/opt/julia/bin/julia
ENV PATH=/opt/julia/bin:${PATH}
ENV MATPOWER_HOME=/opt/matpower

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        bash \
        ca-certificates \
        curl \
        git \
        libgomp1 \
        octave \
        tini \
    && rm -rf /var/lib/apt/lists/*

RUN curl -fsSL "https://julialang-s3.julialang.org/bin/linux/${JULIA_S3_ARCH}/${JULIA_VERSION%.*}/julia-${JULIA_VERSION}-linux-${JULIA_ARCH}.tar.gz" \
    | tar -xz -C /opt \
    && mv /opt/julia-${JULIA_VERSION} /opt/julia

# MATPOWER on Octave: independent reference solver for MATPOWER import validation.
RUN curl -fsSL \
      "https://github.com/MATPOWER/matpower/archive/refs/tags/${MATPOWER_VERSION}.tar.gz" \
      -o /tmp/matpower.tar.gz \
    && mkdir -p /opt/matpower \
    && tar -xzf /tmp/matpower.tar.gz -C /opt/matpower --strip-components=1 \
    && rm /tmp/matpower.tar.gz

WORKDIR /opt/powermodelconverter

COPY pyproject.toml README.md /opt/powermodelconverter/
COPY src /opt/powermodelconverter/src
COPY scripts /opt/powermodelconverter/scripts
COPY tests /opt/powermodelconverter/tests
COPY docs /opt/powermodelconverter/docs
COPY LICENSE CITATION.cff /opt/powermodelconverter/
COPY docker/constraints-pinned.txt /opt/powermodelconverter/docker/constraints-pinned.txt

# Resolve Python packages as of a fixed date, with exact tool versions pinned
# on top (docker/constraints-pinned.txt), so that rebuilds are reproducible.
ARG PMC_EXCLUDE_NEWER=2026-09-17T23:59:59Z
RUN python -m pip install --upgrade pip uv \
    && uv pip install --system --exclude-newer "${PMC_EXCLUDE_NEWER}" \
        -c docker/constraints-pinned.txt setuptools wheel \
    && uv pip install --system --exclude-newer "${PMC_EXCLUDE_NEWER}" \
        -c docker/constraints-pinned.txt -e ".[dev,ding0,reproduction]" \
    && uv pip install --system --no-deps --exclude-newer "${PMC_EXCLUDE_NEWER}" "ding0==0.2.1" \
    && uv pip freeze --system > /opt/pmc-env.lock

RUN bash scripts/bootstrap_julia_env.sh \
    && for p in src/powermodelconverter/julia src/powermodelconverter/julia_pmd; do \
         JULIA_PROJECT="$p" julia -e 'using Pkg; Pkg.status(mode=Pkg.PKGMODE_MANIFEST)' ; \
       done >> /opt/pmc-env.lock 2>&1

# Run-time accelerators, in their own layer so the layers above stay cached:
# numba (pandapower's compiled Newton-Raphson) and pytest-xdist (parallel tests).
# numpy is pinned in the constraints so that adding them changes nothing else.
COPY docker/constraints-speed.txt /opt/powermodelconverter/docker/constraints-speed.txt
RUN uv pip install --system --exclude-newer "${PMC_EXCLUDE_NEWER}" \
        -c docker/constraints-pinned.txt -c docker/constraints-speed.txt numba pytest-xdist \
    && echo "# accelerators" >> /opt/pmc-env.lock \
    && uv pip freeze --system | grep -iE "^(numba|llvmlite|pytest-xdist|execnet|numpy)==" >> /opt/pmc-env.lock

COPY docker/entrypoint.sh /usr/local/bin/powermodelconverter-entrypoint
RUN chmod +x /usr/local/bin/powermodelconverter-entrypoint

WORKDIR /workspace
ENTRYPOINT ["/usr/bin/tini", "--", "/usr/local/bin/powermodelconverter-entrypoint", "pmc"]
CMD ["--help"]
