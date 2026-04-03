FROM golang:1.26-alpine3.23 AS builder

WORKDIR /app/code
RUN apk add --no-cache tzdata ca-certificates

COPY ./go.mod /app/code/go.mod
COPY ./go.sum /app/code/go.sum
RUN go env -w GOPROXY=https://goproxy.cn,direct && go mod download

COPY . /app/code
RUN CGO_ENABLED=0 go build -ldflags "-s -w" -o /app/surl ./ && \
	CGO_ENABLED=0 go build -ldflags "-s -w" -o /app/surl-count-consumer ./cmd/surl-count-consumer && \
	CGO_ENABLED=0 go build -ldflags "-s -w" -o /app/surl-preheat ./cmd/surl-preheat

FROM busybox:1.37.0

WORKDIR /app
COPY --from=builder /usr/share/zoneinfo /usr/share/zoneinfo
COPY --from=builder /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=builder /app/code/config /app/config
COPY --from=builder /app/surl /app/surl
COPY --from=builder /app/surl-count-consumer /app/surl-count-consumer
COPY --from=builder /app/surl-preheat /app/surl-preheat

ENV TZ=Asia/Shanghai
ENV APP_CONFIG_PATH=/app/config/app-surl.toml
ENV BIND_ADDR=:8080
ENV MYSQL_USER=root
ENV MYSQL_PASSWORD=helloworld
ENV MYSQL_HOST=mysql
ENV MYSQL_PORT=3306
ENV MYSQL_DATABASE=surl
ENV REDIS_ADDR=redis:6379
ENV REDIS_PWD=

EXPOSE 8080
CMD ["./surl"]
