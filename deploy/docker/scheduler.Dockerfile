FROM golang:1.25 AS builder

WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -o /orbit-scheduler ./cmd/scheduler

FROM gcr.io/distroless/base-debian12
COPY --from=builder /orbit-scheduler /orbit-scheduler
EXPOSE 8080 9090
ENTRYPOINT ["/orbit-scheduler"]
