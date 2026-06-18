package main

import (
	"context"
	"fmt"
	"log"

	"hermes/pkg/hermes"
)

func main() {
	node := hermes.NewNode("example-subscriber", "127.0.0.1:7447")
	if err := node.Subscribe(context.Background(), "sensor.temp", hermes.Reliable, func(msg hermes.Message) {
		fmt.Printf("%s: %s\n", msg.Topic, string(msg.Payload))
	}); err != nil {
		log.Fatal(err)
	}
}
