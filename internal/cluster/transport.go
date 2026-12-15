package cluster

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"log"
	"net/http"
	"os"
	"strings"
	"time"

	pb "go.etcd.io/raft/v3/raftpb"
)

// One bounded, ordered output stream per peer. Delivery failure is reported
// back to the Raft event loop. Only the test harness uses the isolation marker.
type transport struct {
	in     chan pb.Message
	out    map[uint64]chan []byte
	failed chan uint64
	marker string
	key    []byte
}

func (t *transport) isolated() bool {
	if t.marker == "" {
		return false
	}
	_, err := os.Stat(t.marker)
	return !os.IsNotExist(err)
}
func (t *transport) sign(b []byte) string {
	mac := hmac.New(sha256.New, t.key)
	mac.Write(b)
	return hex.EncodeToString(mac.Sum(nil))
}
func startTransport(id uint64, peers []string, key []byte, marker string, mux *http.ServeMux) *transport {
	domain := hmac.New(sha256.New, key)
	io.WriteString(domain, "raft/"+strings.Join(peers, ","))
	t := &transport{make(chan pb.Message, 512), map[uint64]chan []byte{}, make(chan uint64, 128), marker, domain.Sum(nil)}
	for i, address := range peers {
		peer := uint64(i + 1)
		if peer == id {
			continue
		}
		queue := make(chan []byte, 128)
		t.out[peer] = queue
		go t.sender(peer, address, queue)
	}
	mux.HandleFunc("/raft", func(w http.ResponseWriter, r *http.Request) {
		if t.isolated() {
			w.WriteHeader(503)
			return
		}
		b, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1<<20))
		if err != nil || r.Method != "POST" || !hmac.Equal([]byte(t.sign(b)), []byte(r.Header.Get("X-LQ-MAC"))) {
			w.WriteHeader(403)
			return
		}
		var m pb.Message
		if m.Unmarshal(b) != nil || m.To != id || t.out[m.From] == nil {
			w.WriteHeader(400)
			return
		}
		select {
		case t.in <- m:
			w.WriteHeader(204)
		default:
			w.WriteHeader(503)
		}
	})
	return t
}
func (t *transport) failure(peer uint64) {
	select {
	case t.failed <- peer:
	default:
	}
}
func (t *transport) send(m pb.Message) {
	b, err := m.Marshal()
	if err != nil {
		log.Fatal(err)
	}
	select {
	case t.out[m.To] <- b:
	default:
		t.failure(m.To)
	}
}
func (t *transport) sender(peer uint64, address string, q <-chan []byte) {
	client := &http.Client{Timeout: 200 * time.Millisecond, Transport: &http.Transport{}}
	for b := range q {
		if t.isolated() {
			t.failure(peer)
			continue
		}
		r, err := http.NewRequest("POST", "http://"+address+"/raft", bytes.NewReader(b))
		if err != nil {
			log.Fatal(err)
		}
		r.Header.Set("X-LQ-MAC", t.sign(b))
		resp, err := client.Do(r)
		if err != nil {
			t.failure(peer)
			continue
		}
		resp.Body.Close()
		if resp.StatusCode != 204 {
			t.failure(peer)
		}
	}
}
