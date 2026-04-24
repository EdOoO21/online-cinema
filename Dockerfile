FROM golang:1.24-bookworm AS build

WORKDIR /src

COPY go.mod go.sum* ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -o /out/cinema ./cmd/cinema

FROM gcr.io/distroless/static-debian12 AS runtime

COPY --from=build /out/cinema /cinema
COPY schemas /schemas

ENTRYPOINT ["/cinema"]

FROM build AS test

CMD ["go", "test", "./...", "-count=1", "-v"]
