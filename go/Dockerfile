# Образ Go-версии (спека: Б4 — distroless/nonroot). Сборка: docker build -t teyca-sync-go go/
FROM golang:1.27.5-bookworm AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/teyca-sync ./cmd/teyca-sync

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/teyca-sync /teyca-sync
EXPOSE 8000
ENTRYPOINT ["/teyca-sync"]
CMD ["serve"]
