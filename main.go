package main

import (
	"fmt"
	"log"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

type receiver struct {
	ch      chan string
	waiting bool
}

type queue struct {
	messages  []string
	receivers []*receiver
}

type broker struct {
	mu     sync.Mutex
	queues map[string]*queue
}

func newBroker() *broker {
	return &broker{queues: make(map[string]*queue)}
}

func (b *broker) put(name, message string) {
	b.mu.Lock()
	defer b.mu.Unlock()

	q := b.queues[name]
	if q == nil {
		q = &queue{}
		b.queues[name] = q
	}

	if len(q.receivers) > 0 {
		w := q.receivers[0]
		q.receivers[0] = nil
		q.receivers = q.receivers[1:]
		w.waiting = false
		w.ch <- message
		b.deleteIfEmpty(name, q)
		return
	}

	q.messages = append(q.messages, message)
}

func (b *broker) get(name string, timeout time.Duration) (string, bool) {
	b.mu.Lock()
	q := b.queues[name]

	if q != nil {
		if len(q.messages) > 0 {
			message := q.messages[0]
			q.messages[0] = ""
			q.messages = q.messages[1:]
			b.deleteIfEmpty(name, q)
			b.mu.Unlock()
			return message, true
		}
	}

	if timeout <= 0 {
		b.mu.Unlock()
		return "", false
	}

	if q == nil {
		q = &queue{}
		b.queues[name] = q
	}

	w := &receiver{ch: make(chan string, 1), waiting: true}
	q.receivers = append(q.receivers, w)
	b.mu.Unlock()

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case message := <-w.ch:
		return message, true
	case <-timer.C:
		b.mu.Lock()
		if w.waiting {
			for i, r := range q.receivers {
				if r == w {
					copy(q.receivers[i:], q.receivers[i+1:])
					q.receivers[len(q.receivers)-1] = nil
					q.receivers = q.receivers[:len(q.receivers)-1]
					break
				}
			}
			w.waiting = false
			b.deleteIfEmpty(name, q)
			b.mu.Unlock()
			return "", false
		}
		b.mu.Unlock()

		return <-w.ch, true
	}
}

func (b *broker) deleteIfEmpty(name string, q *queue) {
	if len(q.messages) == 0 && len(q.receivers) == 0 && b.queues[name] == q {
		delete(b.queues, name)
	}
}

func (b *broker) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	name := strings.TrimPrefix(r.URL.Path, "/")

	switch r.Method {
	case http.MethodPut:
		values, ok := r.URL.Query()["v"]
		if !ok {
			w.WriteHeader(http.StatusBadRequest)
			return
		}

		message := ""
		if len(values) > 0 {
			message = values[0]
		}
		b.put(name, message)
		w.WriteHeader(http.StatusOK)

	case http.MethodGet:
		timeout, ok := parseTimeout(r)
		if !ok {
			w.WriteHeader(http.StatusBadRequest)
			return
		}

		message, found := b.get(name, timeout)
		if !found {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(message))

	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func parseTimeout(r *http.Request) (time.Duration, bool) {
	values, exists := r.URL.Query()["timeout"]
	if !exists {
		return 0, true
	}
	if len(values) != 1 {
		return 0, false
	}

	seconds, err := strconv.ParseInt(values[0], 10, 64)
	const maxSeconds = int64(1<<63-1) / int64(time.Second)
	if err != nil || seconds < 0 || seconds > maxSeconds {
		return 0, false
	}
	return time.Duration(seconds) * time.Second, true
}

func portFromArgs(args []string) (int, error) {
	if len(args) != 2 {
		return 0, fmt.Errorf("port argument is required")
	}

	port, err := strconv.Atoi(args[1])
	if err != nil || port < 1 || port > 65535 {
		return 0, fmt.Errorf("invalid port")
	}
	return port, nil
}

func main() {
	port, err := portFromArgs(os.Args)
	if err != nil {
		log.Fatal(err)
	}

	if err := http.ListenAndServe(fmt.Sprintf(":%d", port), newBroker()); err != nil {
		log.Fatal(err)
	}
}
