package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"hermes/internal/broker"
)

func main() {
	var cfg broker.Config
	flag.StringVar(&cfg.TCPAddr, "tcp", "127.0.0.1:7447", "TCP listen address")
	flag.StringVar(&cfg.UDPAddr, "udp", "127.0.0.1:7447", "UDP listen address")
	flag.StringVar(&cfg.HTTPAddr, "http", "127.0.0.1:8080", "HTTP dashboard address")
	flag.StringVar(&cfg.RedisAddr, "redis", "127.0.0.1:6379", "Redis address")
	flag.StringVar(&cfg.LogDir, "log-dir", "logs/topics", "per-topic log directory")
	flag.IntVar(&cfg.RetryCount, "retries", 3, "reliable delivery retry count")
	flag.IntVar(&cfg.SubscriberQueueSize, "subscriber-queue-size", 1024, "bounded reliable delivery queue size per subscriber")
	ackTimeout := flag.Duration("ack-timeout", 2*time.Second, "reliable delivery ack timeout")
	flag.Parse()
	cfg.AckTimeout = *ackTimeout

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := broker.New(cfg).Run(ctx); err != nil && ctx.Err() == nil {
		log.Fatal(err)
	}
}
