# syntax=docker/dockerfile:1

FROM golang:1.22-bookworm AS build
RUN apt-get update \
    && apt-get install -y --no-install-recommends protobuf-compiler \
    && rm -rf /var/lib/apt/lists/* \
    && go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.34.2 \
    && go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.5.1

WORKDIR /src
COPY go.mod go.sum* ./
RUN go mod download || true
COPY proto ./proto
RUN mkdir -p internal/gen \
    && protoc --proto_path=proto --go_out=internal/gen --go_opt=paths=source_relative \
             --go-grpc_out=internal/gen --go-grpc_opt=paths=source_relative pago.proto
COPY . .
RUN go mod tidy && CGO_ENABLED=0 go build -o /out/server ./cmd/server

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/server /server
EXPOSE 50051 8082
ENTRYPOINT ["/server"]
