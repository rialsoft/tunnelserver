FROM golang:1.23-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath \
    -ldflags "-s -w -X main.version=docker" \
    -o /out/tunnelserver ./cmd/tunnelserver

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/tunnelserver /tunnelserver
USER nonroot:nonroot
EXPOSE 8080 9090
ENTRYPOINT ["/tunnelserver"]
