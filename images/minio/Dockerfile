# MinIO server built from source at a pinned release.
#
# Why this exists: MinIO stopped publishing container images (quay.io/minio/minio
# answers 401 and docker.io/minio/minio 404), so the image the MinIO Helm chart
# points at can no longer be pulled. `make build-images` uses this file only
# when no official image of the same release is already on the machine.
# NOT YET TESTED: the machine this was written on had the official image.
ARG MINIO_RELEASE=RELEASE.2025-09-07T16-13-09Z
FROM golang:1.24-alpine AS build
ARG MINIO_RELEASE
RUN CGO_ENABLED=0 go install github.com/minio/minio@${MINIO_RELEASE}

FROM alpine:3.22
COPY --from=build /go/bin/minio /usr/bin/minio
# The chart starts the server as `/usr/bin/docker-entrypoint.sh minio server ...`.
RUN printf '#!/bin/sh\nexec "$@"\n' > /usr/bin/docker-entrypoint.sh && chmod +x /usr/bin/docker-entrypoint.sh
EXPOSE 9000 9001
ENTRYPOINT ["/usr/bin/docker-entrypoint.sh"]
CMD ["minio"]
