package handlers

import (
	"context"
	"net/http"

	"github.com/gin-gonic/gin"

	"transport/internal/assembly"
	"transport/internal/channel"
	kafkaprod "transport/internal/kafka"
)

type Handlers struct {
	Assembly *assembly.Manager
	Channel  *channel.Client
	Kafka    *kafkaprod.Producer
}

type inputBody struct {
	SenderID   string `json:"sender_id" binding:"required"`
	SourceLang string `json:"source_lang"`
	TargetLang string `json:"target_lang" binding:"required"`
	Text       string `json:"text" binding:"required"`
}

func validationDetail(c *gin.Context, err error) {
	c.JSON(http.StatusUnprocessableEntity, gin.H{
		"detail": []gin.H{
			{
				"loc":  []interface{}{"body"},
				"msg":  err.Error(),
				"type": "validation_error",
			},
		},
	})
}

// Input инициализирует перевод: сбрасывает очередь сегментов, публикует в Kafka (Sarama),
// асинхронно вызывает Transfer канального уровня.
func (h *Handlers) Input(c *gin.Context) {
	var b inputBody
	if err := c.ShouldBindJSON(&b); err != nil {
		validationDetail(c, err)
		return
	}
	h.Assembly.ResetStream(b.SenderID)

	job := kafkaprod.JobMessage{
		SenderID:   b.SenderID,
		SourceLang: b.SourceLang,
		TargetLang: b.TargetLang,
		Text:       b.Text,
	}
	_ = h.Kafka.PublishJob(job)

	go func() {
		ctx := context.Background()
		err := h.Channel.Transfer(ctx, channel.TransferRequest{
			SenderID:   b.SenderID,
			SourceLang: b.SourceLang,
			TargetLang: b.TargetLang,
			Text:       b.Text,
		})
		if err != nil {
			_ = h.Assembly.PostReceiveDirect(assembly.ReceivePayload{
				SenderID:           b.SenderID,
				DetectedSourceLang: b.SourceLang,
				Translation:        "",
				Error:              true,
			})
		}
	}()

	c.JSON(http.StatusAccepted, gin.H{"status": "accepted", "sender_id": b.SenderID})
}

type metadataBody struct {
	SenderID          string `json:"sender_id" binding:"required"`
	AssumedSourceLang string `json:"assumed_source_lang"`
}

// SendMetadata — первое сообщение сегментации (п. 5.2.2.1.1).
func (h *Handlers) SendMetadata(c *gin.Context) {
	var b metadataBody
	if err := c.ShouldBindJSON(&b); err != nil {
		validationDetail(c, err)
		return
	}
	h.Assembly.SetMetadata(b.SenderID, b.AssumedSourceLang)
	c.Status(http.StatusNoContent)
}

type fragmentBody struct {
	SenderID string `json:"sender_id" binding:"required"`
	Fragment string `json:"fragment" binding:"required"`
	Seq      int    `json:"seq" binding:"required"`
	End      bool   `json:"end"`
}

// SendFragment — последующие сообщения с фрагментами (п. 5.2.2.1.2).
func (h *Handlers) SendFragment(c *gin.Context) {
	var b fragmentBody
	if err := c.ShouldBindJSON(&b); err != nil {
		validationDetail(c, err)
		return
	}
	h.Assembly.AddFragment(b.SenderID, b.Seq, b.Fragment, b.End)
	c.Status(http.StatusNoContent)
}
