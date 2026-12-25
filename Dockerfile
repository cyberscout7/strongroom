FROM golang:1.27-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/ ./cmd/... && mkdir /out/data

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/node /out/coordinator /out/strongroom /usr/local/bin/
COPY --from=build --chown=nonroot:nonroot /out/data /data
