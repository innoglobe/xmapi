//go:build integration

package testenv

import (
	"context"
	"fmt"
	"io"
	"net"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	kafkaPort    = "9092/tcp"
	kafkaTimeout = time.Minute
)

// Kafka is a broker for the tests of one package. It does not create topics by
// itself, like in production.
type Kafka struct {
	Addr      string // stays the same when the broker is restarted
	listener  net.Listener
	container testcontainers.Container
}

// StartKafka starts a broker. The caller must stop it.
func StartKafka(ctx context.Context) (*Kafka, error) {
	// Kafka tells its clients the address to use, so it must know the address
	// before Docker has chosen a port. The tests connect to a port of their own
	// instead, and forward passes the connections on.
	var lc net.ListenConfig
	listener, err := lc.Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		return nil, fmt.Errorf("starting Kafka: %w", err)
	}
	k := &Kafka{Addr: listener.Addr().String(), listener: listener}
	k.container, err = testcontainers.Run(ctx, "apache/kafka:4.4.0",
		testcontainers.WithExposedPorts(kafkaPort),
		testcontainers.WithEnv(map[string]string{
			"KAFKA_NODE_ID":                          "1",
			"KAFKA_PROCESS_ROLES":                    "broker,controller",
			"KAFKA_CONTROLLER_QUORUM_VOTERS":         "1@localhost:9093",
			"KAFKA_CONTROLLER_LISTENER_NAMES":        "CONTROLLER",
			"KAFKA_LISTENERS":                        "PLAINTEXT://:9092,CONTROLLER://:9093",
			"KAFKA_ADVERTISED_LISTENERS":             "PLAINTEXT://" + k.Addr,
			"KAFKA_LISTENER_SECURITY_PROTOCOL_MAP":   "PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT",
			"KAFKA_AUTO_CREATE_TOPICS_ENABLE":        "false",
			"KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR": "1",
			"KAFKA_HEAP_OPTS":                        "-Xms256m -Xmx512m",
		}),
	)
	if err == nil {
		go k.forward(ctx)
		err = k.wait(ctx)
	}
	if err != nil {
		k.Stop()
		return nil, fmt.Errorf("starting Kafka: %w", err)
	}
	return k, nil
}

// forward passes every connection on to the broker, until the listener closes.
func (k *Kafka) forward(ctx context.Context) {
	for {
		conn, err := k.listener.Accept()
		if err != nil {
			return
		}
		go func() {
			defer conn.Close()
			// Docker chooses a new port at every start of the container.
			addr, err := k.container.PortEndpoint(ctx, kafkaPort, "")
			if err != nil {
				return // the broker is stopped
			}
			var dialer net.Dialer
			broker, err := dialer.DialContext(ctx, "tcp", addr)
			if err != nil {
				return
			}
			defer broker.Close()
			go func() {
				_, _ = io.Copy(broker, conn)
				_ = broker.Close() // ends the copy below
			}()
			_, _ = io.Copy(conn, broker)
		}()
	}
}

// wait blocks until the broker answers.
func (k *Kafka) wait(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, kafkaTimeout)
	defer cancel()
	client, err := kgo.NewClient(kgo.SeedBrokers(k.Addr))
	if err != nil {
		return err
	}
	defer client.Close()
	for {
		if err = client.Ping(ctx); err == nil || ctx.Err() != nil {
			return err
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// Stop removes the broker and everything in it.
func (k *Kafka) Stop() {
	_ = k.listener.Close()
	_ = testcontainers.TerminateContainer(k.container)
}

// CreateTopic creates a topic with three partitions.
func (k *Kafka) CreateTopic(ctx context.Context, name string) error {
	client, err := kgo.NewClient(kgo.SeedBrokers(k.Addr))
	if err != nil {
		return err
	}
	defer client.Close()
	_, err = kadm.NewClient(client).CreateTopic(ctx, 3, 1, nil, name)
	return err
}

// Read returns the first n records of a topic that have one of the keys.
func (k *Kafka) Read(t *testing.T, topic string, n int, keys ...string) []*kgo.Record {
	t.Helper()
	client, err := kgo.NewClient(kgo.SeedBrokers(k.Addr), kgo.ConsumeTopics(topic))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	wanted := make(map[string]bool, len(keys))
	for _, key := range keys {
		wanted[key] = true
	}
	ctx, cancel := context.WithTimeout(t.Context(), kafkaTimeout)
	defer cancel()
	var records []*kgo.Record
	for len(records) < n {
		fetches := client.PollFetches(ctx)
		if ctx.Err() != nil {
			t.Fatalf("got %d records with the keys %v, want %d", len(records), keys, n)
		}
		fetches.EachRecord(func(r *kgo.Record) {
			if wanted[string(r.Key)] {
				records = append(records, r)
			}
		})
	}
	return records
}
