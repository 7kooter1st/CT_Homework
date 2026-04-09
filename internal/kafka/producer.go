package kafka

import (
	"encoding/json"
	"log"

	"github.com/IBM/sarama"
)

// JobMessage публикуется в Kafka при вызове Input (задание на канальный уровень).
// Формат JSON — для совместимости с consumer-ом на других уровнях.
type JobMessage struct {
	SenderID   string `json:"sender_id"`
	SourceLang string `json:"source_lang,omitempty"`
	TargetLang string `json:"target_lang"`
	Text       string `json:"text"`
}

// Producer на базе github.com/IBM/sarama (как в методичке golang_kafka).
type Producer struct {
	sync   sarama.SyncProducer
	topic  string
	noop   bool
}

// NewProducer создаёт синхронный producer. При ошибке подключения логирует и
// возвращает no-op producer (HTTP-часть сервиса продолжает работать).
func NewProducer(brokers []string, topic string) *Producer {
	if len(brokers) == 0 || topic == "" {
		return &Producer{noop: true, topic: topic}
	}
	cfg := sarama.NewConfig()
	cfg.Producer.Return.Successes = true
	cfg.Producer.RequiredAcks = sarama.WaitForLocal
	p, err := sarama.NewSyncProducer(brokers, cfg)
	if err != nil {
		log.Printf("kafka: не удалось создать producer (%v), публикация отключена", err)
		return &Producer{noop: true, topic: topic}
	}
	return &Producer{sync: p, topic: topic}
}

// PublishJob сериализует задание в JSON и отправляет в топик.
func (p *Producer) PublishJob(job JobMessage) error {
	if p.noop || p.sync == nil {
		return nil
	}
	b, err := json.Marshal(job)
	if err != nil {
		return err
	}
	msg := &sarama.ProducerMessage{
		Topic: p.topic,
		Value: sarama.ByteEncoder(b),
	}
	_, _, err = p.sync.SendMessage(msg)
	if err != nil {
		log.Printf("kafka publish: %v", err)
	}
	return err
}

func (p *Producer) Close() error {
	if p.sync == nil {
		return nil
	}
	return p.sync.Close()
}
