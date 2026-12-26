# minio/minio was removed from Docker Hub. This installs the same pinned release from
# MinIO's official GitHub release page and verifies its SHA-256.
FROM alpine:3.20
ARG RELEASE=RELEASE.2024-09-13T20-26-02Z
RUN set -eu; \
    case "$(uname -m)" in \
      x86_64)  arch=amd64; sum=fa42dfb43019e71731c10d70cc24057f6af63f22d76c4722614056514739fc97 ;; \
      aarch64) arch=arm64; sum=f05a91d7fd42b14c956f8e877dd5b409cbeeafe4b3f5a9e4b6b81fbb6cfb2ce3 ;; \
      *) echo "unsupported arch"; exit 1 ;; \
    esac; \
    wget -q -O /usr/local/bin/minio "https://github.com/minio/minio/releases/download/$RELEASE/minio.linux-$arch.$RELEASE"; \
    echo "$sum  /usr/local/bin/minio" | sha256sum -c -; \
    chmod +x /usr/local/bin/minio
ENTRYPOINT ["minio"]
