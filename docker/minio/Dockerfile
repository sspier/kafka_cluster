# The community release is source-only. Build its security-fixed pinned tag;
# never rely on removed upstream Docker Hub images.
FROM python:3.13.7-slim-bookworm@sha256:adafcc17694d715c905b4c7bebd96907a1fd5cf183395f0ebc4d3428bd22d92d AS source
RUN python -c "import urllib.request,hashlib; d=urllib.request.urlopen('https://codeload.github.com/minio/minio/tar.gz/refs/tags/RELEASE.2025-10-15T17-29-55Z',timeout=120).read(); assert hashlib.sha256(d).hexdigest()=='be6d0bd3696c3a13a35f02d3a0280b64319c67918b4501c5c3d87f96d000085c'; open('/minio.tgz','wb').write(d)"
FROM golang:1.24.8-alpine3.22@sha256:3d78beb141d98f42337f1252ecf2a5f20374109929a4c3f6817f9e4179cc0ae5 AS compile
COPY --from=source /minio.tgz /minio.tgz
WORKDIR /src
RUN tar -xzf /minio.tgz --strip-components=1 \
 && CGO_ENABLED=0 go build -trimpath -ldflags '-s -w -X github.com/minio/minio/cmd.Version=RELEASE.2025-10-15T17-29-55Z' -o /minio .
FROM alpine:3.22.2@sha256:4b7ce07002c69e8f3d704a9c5d6fd3053be500b7f1c69fc0d80990c2ad8dd412
COPY --from=compile /minio /usr/local/bin/minio
COPY --from=compile /src/LICENSE /licenses/minio-LICENSE
RUN addgroup -g 1000 minio && adduser -D -u 1000 -G minio minio && mkdir /data && chown minio:minio /data
USER minio
EXPOSE 9000
ENTRYPOINT ["minio"]
CMD ["server", "/data"]
