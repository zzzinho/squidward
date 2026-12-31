# 서버 이미지. 워커는 Docker 와 Claude 토큰이 있는 LLM 머신에서 바이너리로 실행.

# Go 가 교차 컴파일하므로 빌드 단계는 빌더의 플랫폼에서 실행.
FROM --platform=$BUILDPLATFORM public.ecr.aws/docker/library/golang:1.27-trixie AS build
ARG TARGETOS TARGETARCH
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd cmd
COPY internal internal
RUN --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH \
    go build -buildvcs=false -trimpath -ldflags='-s -w' -o /out/squidward ./cmd/squidward
RUN mkdir -p /out/data /out/tmp

FROM scratch
# Claude API 접속에 쓰는 인증 기관 목록.
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=build /out/squidward /squidward
COPY --from=build --chown=65532:65532 /out/data /data
# SQLite 가 큰 정렬에 쓰는 임시 파일.
COPY --from=build --chown=65532:65532 /out/tmp /tmp
USER 65532:65532
VOLUME /data
EXPOSE 8080 8081
ENTRYPOINT ["/squidward"]
# 컨테이너 밖에서 접속하려면 모든 주소로 수신해야 함. 공개 범위는 포트 게시로 결정.
CMD ["server", "--addr=:8080", "--admin-addr=:8081", "--db=/data/squidward.db"]
