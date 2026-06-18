package main

import (
	"context"
	"log"

	"hermes/pkg/hermes"
)

func main() {
	node := hermes.NewNode("example-publisher", "127.0.0.1:7447")
	pub, err := node.Publisher("sensor.temp", hermes.Reliable)
	if err != nil {
		log.Fatal(err)
	}
	if err := pub.Publish(context.Background(), []byte(`{"c":24}`)); err != nil {
		log.Fatal(err)
	}
}
