FROM ghcr.io/actions/actions-runner:2.338.2@sha256:6d0b2d80d80f143f77dcb676e50920100bbb547e39e883454d57f45ab8c31300

USER root
# Use Ubuntu's Azure mirror on the hosted image builder.
RUN sources=/etc/apt/sources.list.d/ubuntu.sources \
    && sed -E -i.orig 's#https?://(archive|security)\.ubuntu\.com/ubuntu#https://azure.archive.ubuntu.com/ubuntu#g' "$sources" \
    && apt-get -o Acquire::Retries=3 -o APT::Update::Error-Mode=any update \
    && DEBIAN_FRONTEND=noninteractive apt-get -o Acquire::Retries=3 install -y --no-install-recommends \
        build-essential cmake pkg-config python3 \
    && mv "$sources.orig" "$sources" \
    && rm -rf /var/lib/apt/lists/*

USER runner
