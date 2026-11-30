FROM golang:1.23-bookworm AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go test ./... && CGO_ENABLED=0 go build -trimpath -o /out/metricferry ./cmd/metricferry

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/metricferry /metricferry
VOLUME ["/var/lib/metricferry"]
EXPOSE 9187
ENTRYPOINT ["/metricferry","serve","--data-dir","/var/lib/metricferry","--listen","0.0.0.0:9187"]

