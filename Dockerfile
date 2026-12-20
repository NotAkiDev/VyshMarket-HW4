FROM golang:1.27.5-alpine AS base
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal

FROM base AS tests
COPY tests ./tests
CMD ["go", "test", "-count=1", "-v", "./..."]

FROM base AS build
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /bin/app/ ./cmd/...

FROM alpine:3.23
ARG SERVICE
COPY --from=build /bin/app/${SERVICE} /usr/local/bin/service
USER 65532:65532
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/service"]
