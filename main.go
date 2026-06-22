package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

type broker struct {
	mu     sync.Mutex
	queues map[string]*queue
}

type queue struct {
	msgs []string
	wait []chan string
}

func (b *broker) q(name string) *queue {
	if b.queues == nil {
		b.queues = make(map[string]*queue)
	}
	q, ok := b.queues[name]
	if !ok {
		q = &queue{}
		b.queues[name] = q
	}
	return q
}

func (b *broker) put(name, msg string) {
	b.mu.Lock()
	q := b.q(name)
	if len(q.wait) > 0 {
		ch := q.wait[0]
		q.wait = q.wait[1:]
		b.mu.Unlock()
		ch <- msg
		return
	}
	q.msgs = append(q.msgs, msg)
	b.mu.Unlock()
}

func removeWaiter(q *queue, ch chan string) bool {
	for i, w := range q.wait {
		if w == ch {
			q.wait = append(q.wait[:i], q.wait[i+1:]...)
			return true
		}
	}
	return false
}

func (b *broker) get(ctx context.Context, name string) (string, bool) {
	b.mu.Lock()
	q := b.q(name)
	if len(q.msgs) > 0 {
		msg := q.msgs[0]
		q.msgs = q.msgs[1:]
		b.mu.Unlock()
		return msg, true
	}
	if _, ok := ctx.Deadline(); !ok {
		b.mu.Unlock()
		return "", false
	}
	ch := make(chan string, 1)
	q.wait = append(q.wait, ch)
	b.mu.Unlock()

	select {
	case msg := <-ch:
		return msg, true
	case <-ctx.Done():
		b.mu.Lock()
		removed := removeWaiter(q, ch)
		b.mu.Unlock()
		if removed {
			return "", false
		}
		return <-ch, true
	}
}

func parseTimeout(r *http.Request) (time.Duration, bool) {
	t := r.URL.Query().Get("timeout")
	if t == "" {
		return 0, true
	}
	n, err := strconv.Atoi(t)
	if err != nil || n < 0 {
		return 0, false
	}
	return time.Duration(n) * time.Second, true
}

func (b *broker) handlePut(w http.ResponseWriter, r *http.Request) {
	v := r.URL.Query().Get("v")
	if v == "" {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	b.put(r.PathValue("queue"), v)
	w.WriteHeader(http.StatusOK)
}

func (b *broker) handleGet(w http.ResponseWriter, r *http.Request) {
	timeout, ok := parseTimeout(r)
	if !ok {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	ctx := r.Context()
	if timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	msg, ok := b.get(ctx, r.PathValue("queue"))
	if !ok {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(msg))
}

func (b *broker) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("PUT /{queue}", b.handlePut)
	mux.HandleFunc("GET /{queue}", b.handleGet)
	return mux
}

func main() {
	if len(os.Args) < 2 {
		os.Exit(1)
	}
	addr := os.Args[1]
	if !strings.Contains(addr, ":") {
		addr = ":" + addr
	}
	b := &broker{}
	log.Fatal(http.ListenAndServe(addr, b.routes()))
}
