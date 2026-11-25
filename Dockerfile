# Build: standard library only, so there is nothing to download.
FROM golang:1.24-alpine AS build
WORKDIR /src
COPY go.mod ./
COPY cmd ./cmd
COPY internal ./internal
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/server ./cmd/server \
 && CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/burst ./cmd/burst

# Run: static binaries, CA certificates (for rediss://), non-root user.
FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/server /out/burst /
ENV PORT=8080
EXPOSE 8080
ENTRYPOINT ["/server"]
