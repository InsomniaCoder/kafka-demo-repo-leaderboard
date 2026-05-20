package main

import (
	"fmt"
	"github.com/githubpulse/kafka/internal/config"
)

func main() {
	cfg, err := config.Load("config.yaml")
	if err != nil {
		panic(err)
	}
	fmt.Printf("brokers: %s\n", cfg.Kafka.Brokers)
}
