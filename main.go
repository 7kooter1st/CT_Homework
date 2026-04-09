package main

import (
	"log"

	"github.com/gin-gonic/gin"

	"transport/internal/assembly"
	"transport/internal/channel"
	"transport/internal/config"
	"transport/internal/handlers"
	kafkaprod "transport/internal/kafka"
)

func main() {
	cfg := config.Load()

	am := assembly.NewManager(cfg.AppBaseURL, cfg.ReceivePath)
	ch := channel.New(cfg.ChannelBaseURL, cfg.TransferPath)
	kp := kafkaprod.NewProducer(cfg.KafkaBrokers, cfg.KafkaTopicJobs)
	defer kp.Close()

	h := &handlers.Handlers{
		Assembly: am,
		Channel:  ch,
		Kafka:    kp,
	}

	r := gin.Default()
	r.POST("/input", h.Input)
	r.POST("/send/metadata", h.SendMetadata)
	r.POST("/send/fragment", h.SendFragment)

	log.Printf("transport listening on %s (channel=%s, app=%s, kafka_brokers=%v, topic=%s)",
		cfg.Addr, cfg.ChannelBaseURL, cfg.AppBaseURL, cfg.KafkaBrokers, cfg.KafkaTopicJobs)
	if err := r.Run(cfg.Addr); err != nil {
		log.Fatal(err)
	}
}
