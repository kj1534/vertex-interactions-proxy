FROM golang:1.26 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY *.go ./
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/vertex-interactions-proxy .

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/vertex-interactions-proxy /vertex-interactions-proxy
EXPOSE 8320
ENTRYPOINT ["/vertex-interactions-proxy"]
CMD ["-config", "/etc/vertex-interactions-proxy/config.yaml"]
