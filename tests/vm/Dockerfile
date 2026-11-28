FROM debian:bookworm-slim
ARG TARGETARCH
RUN apt-get update && case "$TARGETARCH" in arm64) qemu=qemu-system-arm ;; amd64) qemu=qemu-system-x86 ;; *) exit 1;; esac && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends "$qemu" "linux-image-$TARGETARCH" busybox-static kmod cpio gzip e2fsprogs && rm -rf /var/lib/apt/lists/*
COPY init start cut build-initrd /fixture/
RUN chmod +x /fixture/* && /fixture/build-initrd
CMD ["sleep","infinity"]

