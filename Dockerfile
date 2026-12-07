# ---- build ----
FROM golang:1.22-alpine AS build
WORKDIR /src
COPY go.mod ./
COPY cmd ./cmd
COPY internal ./internal
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/event-to-webhook ./cmd/event-to-webhook

# ---- runtime ----
FROM alpine:3.20
RUN apk add --no-cache ca-certificates && adduser -D -u 10001 app
COPY --from=build /out/event-to-webhook /usr/local/bin/event-to-webhook
USER app
EXPOSE 8821
ENV PORT=:8821
ENTRYPOINT ["event-to-webhook"]