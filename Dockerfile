# Nabu core image: one binary with modes api | worker | agent | relay |
# sandbox | migrate | cleaner (FTR.NAB.CMN-0001 arch §3), with Pi for the
# agent operator and git for skill sources. The targets sandbox-base,
# sandbox-documents and sandbox-code are the images of the built-in sandbox
# profiles (FTR.NAB.CMN-0008, FTR.HMR.CMN-0007 R25).

# Every stage that uses apt retries its downloads (80retries): one failure of a
# mirror must not fail a release.

# The Debian of sandboxes (FTR.NAB.CMN-0008 R4): a dated image and a fixed day
# of the apt archive on snapshot.debian.org. The nabu-core build (the manifests
# of profiles) and the build of the published sandbox images get the same
# system packages, whenever each of them runs. The day of the archive may be
# later than the image: apt-get upgrade brings the security fixes of that day.
# `make debian-snapshot` moves the image to the latest dated one and the
# archive to today.
ARG DEBIAN_IMAGE=mirror.gcr.io/library/debian:trixie-20261123-slim
ARG DEBIAN_SNAPSHOT=20261216T000000Z

FROM mirror.gcr.io/library/golang:1.27.5-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG VERSION=dev
RUN CGO_ENABLED=0 go build -trimpath -ldflags "-s -w -X main.version=${VERSION}" -o /out/nabu ./cmd/nabu && mkdir -p /out/work

# ─── Sandbox profiles (FTR.NAB.CMN-0008) ─────────────────────────────
# Images of sandboxes: built-in profiles base and documents. They carry no
# Nabu binary: the init container of a sandbox puts the current one into
# /nabu. Python libraries come from sandbox/<profile>/uv.lock with hashes into
# the venv /opt/py without pip; tools and HTML assets from assets.lock with
# sha256, downloaded in a stage of their own so curl stays out of the images.
FROM ghcr.io/astral-sh/uv:0.9.5 AS uv

# d2 is built from source with the pinned Go image: the published v0.11.0
# binary is built with an older Go stdlib that Trivy flags.
FROM mirror.gcr.io/library/golang:1.27.5-alpine AS d2-build
ARG D2_VERSION=0.11.0
RUN apk add --no-cache git \
 && CGO_ENABLED=0 GOBIN=/out go install github.com/d2lang/d2@v${D2_VERSION}

FROM mirror.gcr.io/library/debian:trixie-slim AS sandbox-assets
RUN echo 'Acquire::Retries "5";' >/etc/apt/apt.conf.d/80retries \
 && apt-get update && apt-get install -y --no-install-recommends ca-certificates curl xz-utils \
 && rm -rf /var/lib/apt/lists/*
COPY sandbox/install-assets.sh sandbox/documents/assets.lock /tmp/
RUN mkdir -p /out/opt/nabu && sh /tmp/install-assets.sh /tmp/assets.lock /out

FROM ${DEBIAN_IMAGE} AS sandbox-base-unversioned
ARG DEBIAN_SNAPSHOT
COPY --from=mirror.gcr.io/library/node:24-trixie-slim /usr/local/bin/node /usr/local/bin/node
# apt reads the archive of the snapshot day only: upgrade brings the security
# fixes of that day, the same on every build
RUN sed -i -e "s|^URIs: http://deb.debian.org/debian-security$|URIs: http://snapshot.debian.org/archive/debian-security/${DEBIAN_SNAPSHOT}|" \
      -e "s|^URIs: http://deb.debian.org/debian$|URIs: http://snapshot.debian.org/archive/debian/${DEBIAN_SNAPSHOT}|" \
      /etc/apt/sources.list.d/debian.sources \
 && grep -q "snapshot.debian.org/archive/debian/${DEBIAN_SNAPSHOT}" /etc/apt/sources.list.d/debian.sources \
 && echo 'Acquire::Check-Valid-Until "false";' >/etc/apt/apt.conf.d/99snapshot \
 && echo 'Acquire::Retries "5";' >/etc/apt/apt.conf.d/80retries \
 && apt-get update && apt-get -y upgrade && apt-get install -y --no-install-recommends \
      bash ca-certificates tzdata git libstdc++6 \
      zip unzip xz-utils bzip2 jq ripgrep file tree patch less bc sqlite3 \
      python3 python3-venv \
      fontconfig fonts-dejavu-core fonts-liberation2 fonts-paratype \
 && rm -rf /var/lib/apt/lists/* /usr/lib/python3*/ensurepip \
 && fc-cache -f \
 && mkdir -p /work /opt/nabu && chown 1000:1000 /work
COPY sandbox/manifest.py /opt/nabu/manifest.py
COPY sandbox/base /tmp/sandbox
RUN --mount=from=uv,source=/uv,target=/usr/local/bin/uv \
    python3 -m venv --without-pip /opt/py \
 && cd /tmp/sandbox && uv export --frozen --no-emit-project --format requirements-txt >/tmp/requirements.txt \
 && uv pip install --python /opt/py/bin/python --require-hashes --no-deps --no-cache -r /tmp/requirements.txt \
 && rm -rf /tmp/sandbox /tmp/requirements.txt \
 && test ! -e /opt/py/bin/pip
ENV PATH=/opt/py/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin \
    LANG=C.UTF-8 HOME=/work \
    MPLCONFIGDIR=/tmp/mpl XDG_CACHE_HOME=/tmp/cache PYTHONPYCACHEPREFIX=/tmp/pycache PYTHONDONTWRITEBYTECODE=1
USER 1000:1000
WORKDIR /work

# The version of the profile is metadata of a leaf stage: an ENV or a LABEL that changes
# with VERSION changes the digest of its stage. documents and code build on
# sandbox-base-unversioned, so the version must not live there: ci.yml builds with
# VERSION=ci, a release with vX.Y.Z, and either value would rebuild both profiles.
FROM sandbox-base-unversioned AS sandbox-base
ARG VERSION=dev
ENV NABU_BASE_VERSION=${VERSION}
LABEL org.opencontainers.image.title="nabu-sandbox-base" \
      org.opencontainers.image.version="${VERSION}" \
      org.opencontainers.image.source="https://github.com/GreenOnGrey/nabu-core"

FROM sandbox-base-unversioned AS sandbox-documents
USER root
RUN apt-get update && apt-get install -y --no-install-recommends \
      poppler-utils qpdf libpango-1.0-0 libpangoft2-1.0-0 libharfbuzz-subset0 \
      fonts-montserrat procps xxd \
 && rm -rf /var/lib/apt/lists/* && fc-cache -f
COPY sandbox/documents /tmp/sandbox
RUN --mount=from=uv,source=/uv,target=/usr/local/bin/uv \
    cd /tmp/sandbox && uv export --frozen --no-emit-project --format requirements-txt >/tmp/requirements.txt \
 && uv pip install --python /opt/py/bin/python --require-hashes --no-deps --no-cache -r /tmp/requirements.txt \
 && rm -rf /tmp/sandbox /tmp/requirements.txt \
 && test ! -e /opt/py/bin/pip
COPY --from=sandbox-assets /out/ /
COPY --from=d2-build /out/d2 /usr/local/bin/d2
# Dataviz guides and the ECharts theme (FTR.NAB.SPC-0001, FTR.NAB.CMN-0008 R3).
COPY sandbox/documents/dataviz /opt/nabu/assets/dataviz
COPY sandbox/documents/dataviz.lock /opt/nabu/assets/dataviz.lock
# The font cache of matplotlib, copied to MPLCONFIGDIR when a sandbox starts.
RUN MPLCONFIGDIR=/opt/nabu/mpl-cache python3 -c "import matplotlib.font_manager as f; f._load_fontmanager(try_read_cache=False)" \
 && chmod -R a+rX /opt/nabu
ARG VERSION=dev
ENV NABU_BASE_VERSION=${VERSION}
LABEL org.opencontainers.image.title="nabu-sandbox-documents" \
      org.opencontainers.image.version="${VERSION}" \
      org.opencontainers.image.source="https://github.com/GreenOnGrey/nabu-core"
USER 1000:1000

# The code profile (FTR.HMR.CMN-0007 R25): Go, Python and JavaScript for
# service agents that change repositories. Dependencies of a project come
# through the proxy of package registries the agent is given (R18): npm, go
# and uv are here, apt is not. Caches go into /work (HOME), not into the
# small /tmp; the changes of a run skip them. curl and procps (ps, pkill) are
# for the service an agent runs and its processes (tech, decision 29); curl
# reaches out only through the proxies of the sandbox. PostgreSQL is for the
# integration tests of services (decision 31): no cluster at install time,
# pg-start makes one in /tmp/.cache/pg as user 1000 and prints its URL;
# initdb needs a name for that user. No SSL: the snakeoil key of ssl-cert
# goes, one key in every image is a leak. JIT is off; its LLVM stays installed:
# removing it would leave dpkg broken for images built on this one.
FROM sandbox-base-unversioned AS sandbox-code
USER root
RUN mkdir -p /etc/postgresql-common/createcluster.d \
 && echo 'create_main_cluster = false' >/etc/postgresql-common/createcluster.d/nabu.conf \
 && apt-get update && apt-get install -y --no-install-recommends curl procps postgresql-17 \
 && rm -rf /var/lib/apt/lists/* /var/lib/postgresql/* \
 && rm -f /etc/ssl/private/ssl-cert-snakeoil.key /etc/ssl/certs/ssl-cert-snakeoil.pem \
 && ls /etc/postgresql | (! grep -q .) \
 && groupadd -g 1000 sandbox && useradd -u 1000 -g 1000 -d /work -M -s /bin/bash sandbox
COPY --chmod=755 sandbox/code/pg-start /usr/local/bin/pg-start
COPY --from=mirror.gcr.io/library/golang:1.27.5-trixie /usr/local/go /usr/local/go
COPY --from=mirror.gcr.io/library/node:24-trixie-slim /usr/local/lib/node_modules/npm /usr/local/lib/node_modules/npm
COPY --from=uv /uv /usr/local/bin/uv
RUN ln -s ../lib/node_modules/npm/bin/npm-cli.js /usr/local/bin/npm \
 && ln -s ../lib/node_modules/npm/bin/npx-cli.js /usr/local/bin/npx \
 && npm install -g --no-audit --no-fund npm@12.2.3 \
 && npm install -g --no-audit --no-fund pnpm@12.25.1 typescript@5.9.3 eslint@9.39.5 prettier@3.9.10 \
 && npm cache clean --force && rm -rf /root/.npm \
 && GOBIN=/usr/local/bin GOPATH=/tmp/gopath GOCACHE=/tmp/gocache /usr/local/go/bin/go install golang.org/x/tools/gopls@v0.24.0 \
 && GOBIN=/usr/local/bin GOPATH=/tmp/gopath GOCACHE=/tmp/gocache /usr/local/go/bin/go install mvdan.cc/gofumpt@v0.12.0 \
 && GOBIN=/usr/local/bin GOPATH=/tmp/gopath GOCACHE=/tmp/gocache /usr/local/go/bin/go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.15.0 \
 && rm -rf /tmp/gopath /tmp/gocache
COPY sandbox/code /tmp/sandbox
RUN --mount=from=uv,source=/uv,target=/usr/local/bin/uv-build \
    cd /tmp/sandbox && uv-build export --frozen --no-emit-project --format requirements-txt >/tmp/requirements.txt \
 && uv-build pip install --python /opt/py/bin/python --require-hashes --no-deps --no-cache -r /tmp/requirements.txt \
 && rm -rf /tmp/sandbox /tmp/requirements.txt \
 && test ! -e /opt/py/bin/pip
ENV PATH=/opt/py/bin:/usr/local/go/bin:/tmp/go/bin:/usr/lib/postgresql/17/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin \
    GOPATH=/tmp/go GOMODCACHE=/tmp/go/pkg/mod GOCACHE=/tmp/.cache/go-build GOTOOLCHAIN=local \
    UV_CACHE_DIR=/tmp/.cache/uv npm_config_cache=/tmp/.npm \
    PGDATA=/tmp/.cache/pg PGHOST=127.0.0.1 PGPORT=5432 PGUSER=postgres \
    XDG_CACHE_HOME=/tmp/.cache XDG_CONFIG_HOME=/tmp/.cache/config XDG_DATA_HOME=/tmp/.cache/share XDG_STATE_HOME=/tmp/.cache/state
ARG VERSION=dev
ENV NABU_BASE_VERSION=${VERSION}
LABEL org.opencontainers.image.title="nabu-sandbox-code" \
      org.opencontainers.image.version="${VERSION}" \
      org.opencontainers.image.source="https://github.com/GreenOnGrey/nabu-core"
USER 1000:1000

# Manifests of the built-in profiles for the api (space_info, the status of
# requested packages) without starting a sandbox.
FROM sandbox-base AS manifest-base
RUN python3 /opt/nabu/manifest.py base >/tmp/base.json
FROM sandbox-documents AS manifest-documents
RUN python3 /opt/nabu/manifest.py documents >/tmp/documents.json
FROM sandbox-code AS manifest-code
RUN python3 /opt/nabu/manifest.py code >/tmp/code.json

# Release image (the default target): Nabu and the Pi agent. The Pi version
# comes from deploy/versions.env (PI_VERSION) and changes only by PR. The
# nabu-workspace extension routes Pi's file and shell tools to workspaces
# through the relay. Pi's scheduling and background-task extensions are not
# installed (FTR.NAB.CMN-0001 arch §9a, TSK-13). npm, corepack and yarn are
# removed after the install: nothing uses them at runtime.
FROM mirror.gcr.io/library/node:24-trixie-slim AS release
ARG VERSION=dev
ARG PI_VERSION
ARG PI_PACKAGE=@earendil-works/pi-coding-agent
RUN test -n "$PI_VERSION" \
 && echo 'Acquire::Retries "5";' >/etc/apt/apt.conf.d/80retries \
 && apt-get update && apt-get -y upgrade && apt-get install -y --no-install-recommends ca-certificates git \
 && npm install -g --no-audit --no-fund "${PI_PACKAGE}@${PI_VERSION}" \
 && npm cache clean --force && rm -rf /var/lib/apt/lists/* /root/.npm \
 && rm -rf /usr/local/lib/node_modules/npm /usr/local/lib/node_modules/corepack /opt/yarn-* \
           /usr/local/bin/npm /usr/local/bin/npx /usr/local/bin/corepack /usr/local/bin/yarn /usr/local/bin/yarnpkg \
 && test -x /usr/local/bin/pi && test ! -e /usr/local/bin/npm \
 && ! ls /usr/local/lib/node_modules | grep -E 'pi-(scheduler|schedule-prompt|background-tasks)' \
 && mkdir -p /work && chown 1000:1000 /work
COPY pi-extensions/ /opt/nabu/pi-extensions/
COPY --from=build /out/nabu /usr/local/bin/nabu
COPY --from=manifest-base /tmp/base.json /opt/nabu/profiles/base.json
COPY --from=manifest-documents /tmp/documents.json /opt/nabu/profiles/documents.json
COPY --from=manifest-code /tmp/code.json /opt/nabu/profiles/code.json
LABEL org.opencontainers.image.title="nabu-core" \
      org.opencontainers.image.version="${VERSION}" \
      org.opencontainers.image.source="https://github.com/GreenOnGrey/nabu-core" \
      io.nabu.pi.package="${PI_PACKAGE}" \
      io.nabu.pi.version="${PI_VERSION}"
ENV HOME=/home/node PI_BINARY=/usr/local/bin/pi PI_EXTENSION_DIR=/opt/nabu/pi-extensions/nabu-workspace \
    AGENT_WORKDIR=/work PI_VERSION=${PI_VERSION}
# Numeric user (node): Kubernetes checks runAsNonRoot only for numeric users.
USER 1000:1000
WORKDIR /home/node
EXPOSE 8080 8081 8085 8090 9100
ENTRYPOINT ["/usr/local/bin/nabu"]
CMD ["api"]
