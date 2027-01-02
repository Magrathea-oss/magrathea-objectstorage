# Source-report regeneration without packaging or starting the backend.
# Export only derivative documents; requirements/contracts remain the inputs.
FROM public.ecr.aws/docker/library/maven:3.9-eclipse-temurin-21@sha256:99e61abcff91a9b1333463bd8451fb18495d6eba9250ac66a338b518f8278320 AS documentation-source-generation
ARG UBUNTU_SNAPSHOT=20261210T120000Z
COPY scripts/apt-snapshot-install.sh /tmp/apt-snapshot-install.sh
RUN /bin/sh /tmp/apt-snapshot-install.sh "$UBUNTU_SNAPSHOT" python3 \
    && rm -f /tmp/apt-snapshot-install.sh
WORKDIR /source
COPY . .
RUN python3 scripts/generate-reactive-method-inventory.py --output-dir /generated && \
    python3 scripts/generate-gherkin-requirements-appendix.py && \
    python3 scripts/generate-s3-api-coverage.py && \
    mkdir -p /generated/docs/roadmaps /generated/docs/arc42/generated && \
    mv /generated/reactive-execution-method-inventory.md /generated/docs/roadmaps/ && \
    cp docs/arc42/generated/gherkin-requirements.adoc /generated/docs/arc42/generated/ && \
    cp docs/api-coverage.md /generated/docs/

FROM scratch AS documentation-source-export
COPY --from=documentation-source-generation /generated/ /

# Stage 1: Build with Maven + Node.js
FROM public.ecr.aws/docker/library/maven:3.9-eclipse-temurin-21@sha256:99e61abcff91a9b1333463bd8451fb18495d6eba9250ac66a338b518f8278320 AS build-base

ARG SOURCE_DATE_EPOCH
ARG UBUNTU_SNAPSHOT=20261210T120000Z
ARG NODE_VERSION=26.1.0
# Override the digest together with any alternate Node version or archive.
ARG NODE_SHA256=9fc6f21b6c4a62439727123e510e9c39febb2f563738f4927cd3e0b288c9b3c9
ARG NODE_DIST=node-v${NODE_VERSION}-linux-x64
ARG NODE_URL=https://nodejs.org/dist/v${NODE_VERSION}/${NODE_DIST}.tar.xz

ENV NODE_HOME=/opt/node
ENV PATH="${NODE_HOME}/bin:${PATH}"
ENV SOURCE_DATE_EPOCH="${SOURCE_DATE_EPOCH}"

COPY scripts/apt-snapshot-install.sh /tmp/apt-snapshot-install.sh
RUN /bin/sh /tmp/apt-snapshot-install.sh "$UBUNTU_SNAPSHOT" curl xz-utils ca-certificates libatomic1 python3 unzip \
    && rm -f /tmp/apt-snapshot-install.sh \
    && curl -fsSL "${NODE_URL}" -o /tmp/node.tar.xz \
    && printf '%s  %s\n' "${NODE_SHA256}" /tmp/node.tar.xz | sha256sum -c - \
    && mkdir -p "${NODE_HOME}" \
    && tar -xJf /tmp/node.tar.xz -C "${NODE_HOME}" --strip-components=1 \
    && ln -sf "${NODE_HOME}/bin/node" /usr/local/bin/node \
    && ln -sf "${NODE_HOME}/bin/npm" /usr/local/bin/npm \
    && ln -sf "${NODE_HOME}/bin/npx" /usr/local/bin/npx \
    && node --version \
    && npm --version \
    && rm -rf /var/lib/apt/lists/* /tmp/node.tar.xz

WORKDIR /build

ARG MAGRATHEA_SECURITY_REF=v0.1.0
RUN curl -fsSL "https://github.com/Magrathea-oss/magrathea-security/archive/refs/tags/${MAGRATHEA_SECURITY_REF}.tar.gz" -o /tmp/magrathea-security.tar.gz \
    && mkdir -p /tmp/magrathea-security \
    && tar -xzf /tmp/magrathea-security.tar.gz -C /tmp/magrathea-security --strip-components=1 \
    && (cd /tmp/magrathea-security && ./mvnw -B --no-transfer-progress -f .mvn/magrathea-platform.xml -N install && ./mvnw -B --no-transfer-progress -DskipTests install) \
    && rm -rf /tmp/magrathea-security /tmp/magrathea-security.tar.gz

# Copy POMs first for dependency caching
COPY pom.xml .
COPY .mvn/magrathea-platform.xml .mvn/magrathea-platform.xml
COPY .mvn/wrapper/maven-wrapper.properties .mvn/wrapper/maven-wrapper.properties
COPY mvnw ./mvnw

# All module POMs
COPY object-store-domain/pom.xml ./object-store-domain/
COPY storage-engine-domain/pom.xml ./storage-engine-domain/
COPY cluster-protocol/pom.xml ./cluster-protocol/
COPY storage-engine-fault-injection-application/pom.xml ./storage-engine-fault-injection-application/
COPY storage-engine-cluster-application/pom.xml ./storage-engine-cluster-application/
COPY cluster-control-ratis-infrastructure/pom.xml ./cluster-control-ratis-infrastructure/
COPY cluster-data-grpc-infrastructure/pom.xml ./cluster-data-grpc-infrastructure/
COPY storage-engine-reactive-repository-application/pom.xml ./storage-engine-reactive-repository-application/
COPY storage-engine-reactive-application/pom.xml ./storage-engine-reactive-application/
COPY storage-engine-reactive-infrastructure/pom.xml ./storage-engine-reactive-infrastructure/
COPY object-store-reactive-repository-application/pom.xml ./object-store-reactive-repository-application/
COPY object-store-reactive-application/pom.xml ./object-store-reactive-application/
COPY object-store-reactive-infrastructure/pom.xml ./object-store-reactive-infrastructure/
COPY object-store-reactive-repository-storage-engine-infrastructure/pom.xml ./object-store-reactive-repository-storage-engine-infrastructure/
COPY s3-reactive-api-adapter/pom.xml ./s3-reactive-api-adapter/
COPY webdav-reactive-api-adapter/pom.xml ./webdav-reactive-api-adapter/
COPY samba-vfs-gateway-protocol/pom.xml ./samba-vfs-gateway-protocol/
COPY samba-vfs-gateway-grpc-adapter/pom.xml ./samba-vfs-gateway-grpc-adapter/
COPY timemachine-reactive-api-adapter/pom.xml ./timemachine-reactive-api-adapter/
COPY s3tables-reactive-api-adapter/pom.xml ./s3tables-reactive-api-adapter/
COPY sync-control-reactive-api-adapter/pom.xml ./sync-control-reactive-api-adapter/
COPY magrathea-cli/pom.xml ./magrathea-cli/
COPY table-store-domain/pom.xml ./table-store-domain/
COPY table-store-application/pom.xml ./table-store-application/
COPY table-store-infrastructure/pom.xml ./table-store-infrastructure/
COPY identity-access-domain/pom.xml ./identity-access-domain/
COPY identity-access-application/pom.xml ./identity-access-application/
COPY identity-access-infrastructure/pom.xml ./identity-access-infrastructure/
COPY admin-api-adapter/pom.xml ./admin-api-adapter/
COPY bootstrap-application/pom.xml ./bootstrap-application/
COPY coverage-report/pom.xml ./coverage-report/

# Frontend workspace and documentation script manifests for dependency caching
COPY magrathea-ui/package.json magrathea-ui/package-lock.json ./magrathea-ui/
COPY magrathea-ui/apps/object-storage-admin/package.json ./magrathea-ui/apps/object-storage-admin/
COPY magrathea-ui/apps/magrathea-example/package.json ./magrathea-ui/apps/magrathea-example/
COPY magrathea-ui/packages/product-shell/package.json ./magrathea-ui/packages/product-shell/
COPY magrathea-ui/packages/magrathea-example/package.json ./magrathea-ui/packages/magrathea-example/
COPY magrathea-ui/packages/object-storage-extension/package.json ./magrathea-ui/packages/object-storage-extension/
COPY magrathea-ui/templates/product-app/package.json ./magrathea-ui/templates/product-app/
COPY bootstrap-application/src/main/scripts/package.json bootstrap-application/src/main/scripts/package-lock.json ./bootstrap-application/src/main/scripts/

# Install npm dependencies for the frontend and bootstrap documentation scripts
RUN npm ci --prefix magrathea-ui && \
    npm ci --prefix bootstrap-application/src/main/scripts

# Download Maven dependencies (skip unavailable plugins)
RUN ./mvnw -version && \
    (./mvnw -B --no-transfer-progress dependency:go-offline -DskipTests -Dmaven.plugin.skip=true 2>/dev/null || echo 'Warning: some plugins unavailable during cache warm-up, continuing')

# Copy all source code
COPY docs ./docs/
COPY magrathea-ui ./magrathea-ui/
COPY admin-api-adapter/src ./admin-api-adapter/src/
COPY object-store-domain/src ./object-store-domain/src/
COPY storage-engine-domain/src ./storage-engine-domain/src/
COPY cluster-protocol/src ./cluster-protocol/src/
COPY storage-engine-fault-injection-application/src ./storage-engine-fault-injection-application/src/
COPY storage-engine-cluster-application/src ./storage-engine-cluster-application/src/
COPY cluster-control-ratis-infrastructure/src ./cluster-control-ratis-infrastructure/src/
COPY cluster-data-grpc-infrastructure/src ./cluster-data-grpc-infrastructure/src/
COPY storage-engine-reactive-repository-application/src ./storage-engine-reactive-repository-application/src/
COPY storage-engine-reactive-application/src ./storage-engine-reactive-application/src/
COPY storage-engine-reactive-infrastructure/src ./storage-engine-reactive-infrastructure/src/
COPY object-store-reactive-repository-application/src ./object-store-reactive-repository-application/src/
COPY object-store-reactive-application/src ./object-store-reactive-application/src/
COPY object-store-reactive-infrastructure/src ./object-store-reactive-infrastructure/src/
COPY object-store-reactive-repository-storage-engine-infrastructure/src ./object-store-reactive-repository-storage-engine-infrastructure/src/
COPY s3-reactive-api-adapter/src ./s3-reactive-api-adapter/src/
COPY webdav-reactive-api-adapter/src ./webdav-reactive-api-adapter/src/
COPY samba-vfs-gateway-protocol/src ./samba-vfs-gateway-protocol/src/
COPY samba-vfs-gateway-grpc-adapter/src ./samba-vfs-gateway-grpc-adapter/src/
COPY timemachine-reactive-api-adapter/src ./timemachine-reactive-api-adapter/src/
COPY s3tables-reactive-api-adapter/src ./s3tables-reactive-api-adapter/src/
COPY sync-control-reactive-api-adapter/src ./sync-control-reactive-api-adapter/src/
COPY magrathea-cli/src ./magrathea-cli/src/
COPY table-store-domain/src ./table-store-domain/src/
COPY table-store-application/src ./table-store-application/src/
COPY table-store-infrastructure/src ./table-store-infrastructure/src/
COPY identity-access-domain/src ./identity-access-domain/src/
COPY identity-access-application/src ./identity-access-application/src/
COPY identity-access-infrastructure/src ./identity-access-infrastructure/src/
COPY bootstrap-application/src ./bootstrap-application/src/

# Gherkin requirements appendix quality gate and deterministic regeneration.
# 1) --check fails the image build if the committed ARC42 appendix is stale
#    relative to the shared requirement feature files (Docker quality gate).
# 2) The generator is then re-run so the documentation assets below are always
#    built from a deterministically regenerated appendix, not host-generated state.
COPY scripts ./scripts/
RUN python3 scripts/generate-gherkin-requirements-appendix.py --check && \
    python3 scripts/generate-gherkin-requirements-appendix.py

# REQ-ADMIN-022: the named target is the canonical deterministic packaging gate.
FROM build-base AS frontend-packaging-validation
RUN scripts/validate-frontend-packaging.sh

FROM frontend-packaging-validation AS builder

# Normalize this helper before it is copied into a runtime image layer.
COPY scripts/apt-snapshot-install.sh /build/runtime-apt-snapshot-install.sh

# Regenerate web documentation assets from source docs inside the builder.
# This intentionally does not copy generated bootstrap static resources from the host context.
RUN set -eux; \
    for required in \
      docs/usermanual/en/index.adoc \
      docs/usermanual/it/index.adoc \
      docs/usermanual/es/index.adoc \
      docs/usermanual/de/index.adoc \
      docs/usermanual/cn/index.adoc \
      docs/arc42/arc42-template.adoc \
      docs/arc42/images \
      docs/c4/images \
      docs/test-report.md \
      docs/adr \
      magrathea-ui/apps/object-storage-admin/public/favicon.svg \
      magrathea-ui/apps/object-storage-admin/public/icons.svg; \
    do \
      test -e "$required"; \
    done; \
    for script in \
      bootstrap-application/src/main/scripts/asciidoc-to-json.mjs \
      bootstrap-application/src/main/scripts/asciidoc-to-arc42-json.mjs \
      bootstrap-application/src/main/scripts/markdown-to-json.mjs \
      bootstrap-application/src/main/scripts/adr-to-json.mjs; \
    do \
      test -f "$script"; \
    done; \
    find docs/c4/images -maxdepth 1 -type f -name '*.png' -print -quit | grep -q .; \
    find docs/arc42/images -maxdepth 1 -type f -print -quit | grep -q .; \
    mkdir -p bootstrap-application/src/main/resources/static/docs/c4/images \
             bootstrap-application/src/main/resources/static/docs/arc42/images \
             bootstrap-application/src/main/resources/static/docs/usermanual/images; \
    cp docs/c4/images/*.png bootstrap-application/src/main/resources/static/docs/c4/images/; \
    cp -R docs/arc42/images/. bootstrap-application/src/main/resources/static/docs/arc42/images/; \
    if [ -d docs/usermanual/images ]; then \
      cp -R docs/usermanual/images/. bootstrap-application/src/main/resources/static/docs/usermanual/images/; \
    fi; \
    node bootstrap-application/src/main/scripts/asciidoc-to-json.mjs; \
    node bootstrap-application/src/main/scripts/asciidoc-to-arc42-json.mjs; \
    node bootstrap-application/src/main/scripts/markdown-to-json.mjs; \
    node bootstrap-application/src/main/scripts/adr-to-json.mjs; \
    npm run validate:template --prefix magrathea-ui; \
    npm run build --prefix magrathea-ui; \
    cp -R magrathea-ui/dist/object-storage/. bootstrap-application/src/main/resources/static/; \
    test -f bootstrap-application/src/main/resources/static/index.html; \
    test -f bootstrap-application/src/main/resources/static/favicon.svg; \
    test -f bootstrap-application/src/main/resources/static/icons.svg; \
    test -f bootstrap-application/src/main/resources/static/docs/index.en.json; \
    test -f bootstrap-application/src/main/resources/static/docs/arc42.json; \
    test -f bootstrap-application/src/main/resources/static/docs/test-report.json; \
    test -f bootstrap-application/src/main/resources/static/docs/adr/0001.json; \
    find bootstrap-application/src/main/resources/static/docs/c4/images -maxdepth 1 -type f -name '*.png' -print -quit | grep -q .; \
    find bootstrap-application/src/main/resources/static/docs/arc42/images -maxdepth 1 -type f -print -quit | grep -q .

# Build final JAR packaging with Maven. Do not use Maven fail-never here:
# a Docker image is valid only when the bootstrap package actually succeeds.
ENV NODE_PATH=/build/magrathea-ui/node_modules
RUN test -n "${SOURCE_DATE_EPOCH}" && case "${SOURCE_DATE_EPOCH}" in *[!0-9]*) exit 2;; esac && \
    ./mvnw -B --no-transfer-progress clean package -DskipTests -Dproject.build.outputTimestamp="${SOURCE_DATE_EPOCH}" && \
    cp bootstrap-application/target/*.jar /app.jar && \
    find /app.jar /build/docs \
      /build/storage-engine-reactive-infrastructure/src/main/resources/storage-policies \
      /build/storage-engine-reactive-infrastructure/src/main/resources/storage-devices \
      /build/storage-engine-reactive-infrastructure/src/main/resources/disk-sets \
      /build/runtime-apt-snapshot-install.sh \
      -exec touch -h -d "@${SOURCE_DATE_EPOCH}" {} +

# Stage 2: Runtime
FROM public.ecr.aws/docker/library/eclipse-temurin:21-jre@sha256:29a28010cbba870b62ada5c495c258393aef8476c9ba886059de4901024bbd6b

ARG OCI_VERSION
ARG OCI_REVISION
ARG OCI_SOURCE
ARG UBUNTU_SNAPSHOT=20261210T120000Z
ARG SOURCE_DATE_EPOCH
ARG RUNTIME_UID=10001
ARG RUNTIME_GID=10001
RUN test -n "${OCI_VERSION}" && test -n "${OCI_REVISION}" && test -n "${OCI_SOURCE}" && \
    test -n "${SOURCE_DATE_EPOCH}" && case "${SOURCE_DATE_EPOCH}" in *[!0-9]*) exit 2;; esac
LABEL org.opencontainers.image.version="${OCI_VERSION}" \
      org.opencontainers.image.revision="${OCI_REVISION}" \
      org.opencontainers.image.source="${OCI_SOURCE}"

COPY --from=builder /build/runtime-apt-snapshot-install.sh /tmp/apt-snapshot-install.sh
RUN /bin/sh /tmp/apt-snapshot-install.sh "$UBUNTU_SNAPSHOT" wget \
    && rm -f /tmp/apt-snapshot-install.sh \
    && addgroup --system --gid "${RUNTIME_GID}" magrathea \
    && adduser --system --uid "${RUNTIME_UID}" --gid "${RUNTIME_GID}" --home /app --no-create-home magrathea \
    && chage -d "$((SOURCE_DATE_EPOCH / 86400))" magrathea \
    && mkdir -p /app/data/storage-engine /app/config \
    && chown -R magrathea:magrathea /app

WORKDIR /app
COPY --from=builder --chown=magrathea:magrathea /app.jar /app.jar
COPY --from=builder --chown=magrathea:magrathea /build/docs /app/docs
COPY --from=builder --chown=magrathea:magrathea /build/storage-engine-reactive-infrastructure/src/main/resources/storage-policies /app/config/storage-policies
COPY --from=builder --chown=magrathea:magrathea /build/storage-engine-reactive-infrastructure/src/main/resources/storage-devices /app/config/storage-devices
COPY --from=builder --chown=magrathea:magrathea /build/storage-engine-reactive-infrastructure/src/main/resources/disk-sets /app/config/disk-sets

USER 10001:10001

ENV SPRING_PROFILES_ACTIVE=storage-engine \
    MAGRATHEA_OBJECT_STORE_BACKEND=storage-engine \
    STORAGE_ENGINE_FILESYSTEM_ROOT=/app/data/storage-engine \
    STORAGE_ENGINE_POLICIES_DIR=/app/config/storage-policies \
    STORAGE_ENGINE_DEVICES_DIR=/app/config/storage-devices \
    STORAGE_ENGINE_DISKSETS_DIR=/app/config/disk-sets

EXPOSE 8080
EXPOSE 8081
EXPOSE 18000
EXPOSE 18443

STOPSIGNAL SIGTERM

HEALTHCHECK --interval=30s --timeout=5s --start-period=30s --retries=5 \
    CMD wget -q -O /dev/null http://127.0.0.1:8081/admin/health || exit 1

ENTRYPOINT ["java", "-jar", "/app.jar"]
