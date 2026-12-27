FROM golang:1.27 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -o /out/tomato ./cmd/tomato

FROM gcr.io/distroless/static-debian12
COPY --from=build /out/tomato /tomato
USER nonroot:nonroot
ENTRYPOINT ["/tomato"]
