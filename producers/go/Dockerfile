FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -o /out/producer ./cmd/producer

FROM gcr.io/distroless/static-debian12
COPY --from=build /out/producer /producer
EXPOSE 2112
ENTRYPOINT ["/producer"]
