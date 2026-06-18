.PHONY: run-broker test redis-start pub sub topics replay bench dlq

run-broker:
	go run ./cmd/hermes-broker

test:
	go test ./...

redis-start:
	redis-server --daemonize yes

pub:
	go run ./cmd/hermes pub --topic sensor.temp --qos reliable --data '{"c":24}'

sub:
	go run ./cmd/hermes sub --topic sensor.temp --qos reliable

topics:
	go run ./cmd/hermes topics

replay:
	go run ./cmd/hermes replay --topic sensor.temp --from 0

bench:
	go run ./cmd/hermes bench --topic bench --qos reliable --messages 1000 --size 256

dlq:
	go run ./cmd/hermes dlq --topic sensor.temp
