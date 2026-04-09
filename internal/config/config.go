package config

import (
	"os"
	"strconv"
	"strings"
)

// Config задаёт адреса соседних уровней и Kafka.
type Config struct {
	Addr           string
	ChannelBaseURL string
	AppBaseURL     string
	ReceivePath    string
	TransferPath   string
	KafkaBrokers   []string
	KafkaTopicJobs string
}

func Load() Config {
	brokers := os.Getenv("KAFKA_BROKERS")
	topic := os.Getenv("KAFKA_TOPIC_JOBS")
	if topic == "" {
		topic = "translation.jobs"
	}
	brokerList := parseBrokers(brokers)
	if len(brokerList) == 0 && !kafkaDisabled() {
		// Методичка: брокер на хосте — localhost:29092 (см. docker-compose).
		brokerList = []string{"localhost:29092"}
	}
	return Config{
		// По умолчанию :8090, чтобы не пересекаться со Swagger Editor на :8085 и типичным :8080.
		Addr:           getenv("TRANSPORT_ADDR", ":8090"),
		ChannelBaseURL: strings.TrimRight(getenv("CHANNEL_BASE_URL", "http://127.0.0.1:8081"), "/"),
		AppBaseURL:     strings.TrimRight(getenv("APP_BASE_URL", "http://127.0.0.1:3000"), "/"),
		ReceivePath:    getenv("APP_RECEIVE_PATH", "/receive"),
		TransferPath:   getenv("CHANNEL_TRANSFER_PATH", "/transfer"),
		KafkaBrokers:   brokerList,
		KafkaTopicJobs: topic,
	}
}

func kafkaDisabled() bool {
	v := strings.ToLower(strings.TrimSpace(os.Getenv("KAFKA_DISABLED")))
	if v == "" {
		return false
	}
	b, err := strconv.ParseBool(v)
	return err == nil && b
}

func parseBrokers(brokers string) []string {
	if brokers == "" {
		return nil
	}
	var out []string
	for _, b := range strings.Split(brokers, ",") {
		b = strings.TrimSpace(b)
		if b != "" {
			out = append(out, b)
		}
	}
	return out
}

func getenv(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
