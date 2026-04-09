package assembly

import (
	"bytes"
	"context"
	"encoding/json"
	"log"
	"net/http"
	"sort"
	"sync"
	"time"
)

// ReceivePayload — тело HTTP-запроса к прикладному уровню (Receive).
type ReceivePayload struct {
	SenderID           string `json:"sender_id"`
	DetectedSourceLang string `json:"detected_source_lang"`
	Translation        string `json:"translation"`
	Error              bool   `json:"error"`
}

// Manager хранит очереди сегментов по sender_id, раз в секунду собирает текст
// и вызывает Receive; через 3 с после финального фрагмента при дырах — ошибка.
type Manager struct {
	mu          sync.Mutex
	streams     map[string]*streamState
	appBaseURL  string
	receivePath string
	httpClient  *http.Client
}

type streamState struct {
	assumedLang string
	fragments   map[int]string
	finalSeq    *int
	hasFinal    bool
	finalSeenAt time.Time
}

// NewManager создаёт менеджер и запускает фоновую сборку раз в секунду.
func NewManager(appBaseURL, receivePath string) *Manager {
	m := &Manager{
		streams:     make(map[string]*streamState),
		appBaseURL:  appBaseURL,
		receivePath: receivePath,
		httpClient:  &http.Client{Timeout: 30 * time.Second},
	}
	go m.loop()
	return m
}

// ResetStream очищает состояние отправителя (новый процесс перевода с Input).
func (m *Manager) ResetStream(senderID string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.streams, senderID)
}

// SetMetadata задаёт/обновляет предполагаемый язык оригинала для потока.
func (m *Manager) SetMetadata(senderID, assumedSourceLang string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	st := m.getOrCreateLocked(senderID)
	st.assumedLang = assumedSourceLang
}

// AddFragment добавляет фрагмент перевода; end=true — последний фрагмент (его seq задаёт верхнюю границу номеров).
func (m *Manager) AddFragment(senderID string, seq int, fragment string, end bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	st := m.getOrCreateLocked(senderID)
	st.fragments[seq] = fragment
	if end {
		s := seq
		st.finalSeq = &s
		st.hasFinal = true
		st.finalSeenAt = time.Now()
	}
}

func (m *Manager) getOrCreateLocked(senderID string) *streamState {
	st, ok := m.streams[senderID]
	if !ok {
		st = &streamState{fragments: make(map[int]string)}
		m.streams[senderID] = st
	}
	return st
}

func (m *Manager) loop() {
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for range t.C {
		m.tick()
	}
}

func (m *Manager) tick() {
	m.mu.Lock()
	ids := make([]string, 0, len(m.streams))
	for id := range m.streams {
		ids = append(ids, id)
	}
	m.mu.Unlock()

	for _, id := range ids {
		m.processSender(id)
	}
}

func (m *Manager) processSender(senderID string) {
	m.mu.Lock()
	st, ok := m.streams[senderID]
	if !ok {
		m.mu.Unlock()
		return
	}
	lang := st.assumedLang
	text, complete, timedOutErr := assembleLocked(st)
	m.mu.Unlock()

	if text != "" || timedOutErr {
		payload := ReceivePayload{
			SenderID:           senderID,
			DetectedSourceLang: lang,
			Translation:        text,
			Error:              timedOutErr,
		}
		if err := m.postReceive(payload); err != nil {
			log.Printf("receive POST: %v", err)
		}
	}

	if complete || timedOutErr {
		m.mu.Lock()
		delete(m.streams, senderID)
		m.mu.Unlock()
	}
}

// assembleLocked возвращает (текст по непрерывной цепочке от min seq, полная сборка, таймаут-ошибка).
// Вызывать только под m.mu, удерживающим lock для данного sender.
func assembleLocked(st *streamState) (text string, complete bool, timeoutErr bool) {
	if len(st.fragments) == 0 {
		if st.hasFinal && time.Since(st.finalSeenAt) >= 3*time.Second {
			if st.finalSeq == nil {
				return "", true, false
			}
			if !contiguous(st.fragments, *st.finalSeq) {
				return "", false, true
			}
		}
		return "", false, false
	}

	keys := make([]int, 0, len(st.fragments))
	for k := range st.fragments {
		keys = append(keys, k)
	}
	sort.Ints(keys)
	minSeq := keys[0]

	var buf bytes.Buffer
	for i := minSeq; ; i++ {
		part, ok := st.fragments[i]
		if !ok {
			break
		}
		buf.WriteString(part)
	}

	text = buf.String()

	if !st.hasFinal || st.finalSeq == nil {
		return text, false, false
	}
	last := *st.finalSeq
	if !contiguous(st.fragments, last) {
		if time.Since(st.finalSeenAt) >= 3*time.Second {
			return text, false, true
		}
		return text, false, false
	}

	return text, true, false
}

func contiguous(fr map[int]string, last int) bool {
	if len(fr) == 0 {
		return false
	}
	keys := make([]int, 0, len(fr))
	for k := range fr {
		keys = append(keys, k)
	}
	sort.Ints(keys)
	minSeq := keys[0]
	for i := minSeq; i <= last; i++ {
		if _, ok := fr[i]; !ok {
			return false
		}
	}
	return true
}

// PostReceiveDirect отправляет одиночный ответ на прикладной уровень (например, ошибка вызова канала).
func (m *Manager) PostReceiveDirect(p ReceivePayload) error {
	return m.postReceive(p)
}

func (m *Manager) postReceive(p ReceivePayload) error {
	body, err := json.Marshal(p)
	if err != nil {
		return err
	}
	url := m.appBaseURL + m.receivePath
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := m.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		log.Printf("receive returned %s", resp.Status)
	}
	return nil
}
