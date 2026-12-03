package main

import (
	"bufio"
	"context"
	"encoding/json"
	"net"
	"strconv"
	"testing"
	"time"

	"github.com/chris/gomqtt/pkg/mqtt"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const waitFor = 3 * time.Second

// startTestServer starts a server on an ephemeral loopback port.
func startTestServer(t *testing.T) (*Server, string) {
	t.Helper()
	server := NewServer(0, ERROR)
	require.NoError(t, server.Start())
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = server.Stop(ctx)
	})
	port := server.listener.Addr().(*net.TCPAddr).Port
	return server, net.JoinHostPort("127.0.0.1", strconv.Itoa(port))
}

// testClient is a line-delimited JSON client.
type testClient struct {
	t    *testing.T
	conn net.Conn
	msgs chan mqtt.MQTTMessage
	id   string
}

func dial(t *testing.T, addr string) *testClient {
	t.Helper()
	conn, err := net.Dial("tcp", addr)
	require.NoError(t, err)
	c := &testClient{t: t, conn: conn, msgs: make(chan mqtt.MQTTMessage, 100)}
	t.Cleanup(func() { conn.Close() })
	go func() {
		sc := bufio.NewScanner(conn)
		for sc.Scan() {
			var m mqtt.MQTTMessage
			if json.Unmarshal(sc.Bytes(), &m) == nil {
				c.msgs <- m
			}
		}
	}()
	return c
}

func (c *testClient) send(m mqtt.MQTTMessage) {
	c.t.Helper()
	data, err := json.Marshal(m)
	require.NoError(c.t, err)
	_, err = c.conn.Write(append(data, '\n'))
	require.NoError(c.t, err)
}

func (c *testClient) sendRaw(s string) {
	c.t.Helper()
	_, err := c.conn.Write([]byte(s + "\n"))
	require.NoError(c.t, err)
}

func (c *testClient) expect(typ string) mqtt.MQTTMessage {
	c.t.Helper()
	select {
	case m := <-c.msgs:
		require.Equal(c.t, typ, m.Type)
		return m
	case <-time.After(waitFor):
		c.t.Fatalf("timed out waiting for %s", typ)
	}
	return mqtt.MQTTMessage{}
}

func (c *testClient) expectNone(d time.Duration) {
	c.t.Helper()
	select {
	case m := <-c.msgs:
		c.t.Fatalf("unexpected message: %+v", m)
	case <-time.After(d):
	}
}

func (c *testClient) connect() {
	c.t.Helper()
	c.send(mqtt.MQTTMessage{Type: "CONNECT"})
	c.id = c.expect("CONNACK").ClientID
	require.NotEmpty(c.t, c.id)
}

func (c *testClient) subscribe(topic string) {
	c.t.Helper()
	c.send(mqtt.MQTTMessage{Type: "SUBSCRIBE", Topic: topic})
	assert.Equal(c.t, topic, c.expect("SUBACK").Topic)
}

func TestServerStartStop(t *testing.T) {
	server := NewServer(0, ERROR)
	require.NoError(t, server.Start())
	assert.Greater(t, server.listener.Addr().(*net.TCPAddr).Port, 0)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	assert.NoError(t, server.Stop(ctx))
}

func TestClientConnection(t *testing.T) {
	server, addr := startTestServer(t)
	c := dial(t, addr)
	c.connect()
	assert.Equal(t, 1, server.GetClientCount())

	c.send(mqtt.MQTTMessage{Type: "DISCONNECT"})
	assert.Eventually(t, func() bool { return server.GetClientCount() == 0 }, waitFor, 10*time.Millisecond)
}

func TestPublishSubscribe(t *testing.T) {
	_, addr := startTestServer(t)
	sub, pub := dial(t, addr), dial(t, addr)
	sub.connect()
	pub.connect()
	sub.subscribe("news/today")

	pub.send(mqtt.MQTTMessage{Type: "PUBLISH", Topic: "news/today", Payload: "hello"})
	got := sub.expect("PUBLISH")
	assert.Equal(t, "news/today", got.Topic)
	assert.Equal(t, "hello", got.Payload)
	assert.Equal(t, pub.id, got.ClientID)
}

func TestWildcardDelivery(t *testing.T) {
	_, addr := startTestServer(t)
	sub, pub := dial(t, addr), dial(t, addr)
	sub.connect()
	pub.connect()
	sub.subscribe("sensors/+/temp")

	pub.send(mqtt.MQTTMessage{Type: "PUBLISH", Topic: "sensors/a/humidity", Payload: "no"})
	pub.send(mqtt.MQTTMessage{Type: "PUBLISH", Topic: "sensors/a/temp", Payload: "21"})
	got := sub.expect("PUBLISH")
	assert.Equal(t, "sensors/a/temp", got.Topic)
	assert.Equal(t, "21", got.Payload)
	sub.expectNone(200 * time.Millisecond)
}

func TestMultiClientFanout(t *testing.T) {
	_, addr := startTestServer(t)
	pub := dial(t, addr)
	pub.connect()
	subs := []*testClient{dial(t, addr), dial(t, addr), dial(t, addr)}
	for _, s := range subs {
		s.connect()
		s.subscribe("fan/out")
	}

	pub.send(mqtt.MQTTMessage{Type: "PUBLISH", Topic: "fan/out", Payload: "x"})
	for _, s := range subs {
		got := s.expect("PUBLISH")
		assert.Equal(t, "x", got.Payload)
		s.expectNone(50 * time.Millisecond)
	}
	pub.expectNone(200 * time.Millisecond)
}

func TestUnsubscribeOnDisconnect(t *testing.T) {
	server, addr := startTestServer(t)
	sub := dial(t, addr)
	sub.connect()
	sub.subscribe("t/1")
	assert.Equal(t, 1, server.broker.GetSubscriptionCount("t/1"))

	sub.send(mqtt.MQTTMessage{Type: "DISCONNECT"})
	assert.Eventually(t, func() bool { return server.broker.GetSubscriptionCount("t/1") == 0 }, waitFor, 10*time.Millisecond)
}

func TestErrorCases(t *testing.T) {
	server, addr := startTestServer(t)

	// Abrupt close removes the client.
	abrupt := dial(t, addr)
	abrupt.connect()
	require.Equal(t, 1, server.GetClientCount())
	abrupt.conn.Close()
	assert.Eventually(t, func() bool { return server.GetClientCount() == 0 }, waitFor, 10*time.Millisecond)

	// Malformed input is ignored and the connection keeps working.
	c := dial(t, addr)
	c.sendRaw("this is not json")
	c.send(mqtt.MQTTMessage{Type: "PUBLISH", Topic: ""})
	c.send(mqtt.MQTTMessage{Type: "SUBSCRIBE", Topic: ""})
	c.send(mqtt.MQTTMessage{Type: "BOGUS"})
	c.expectNone(100 * time.Millisecond)
	c.connect()
	assert.Equal(t, 1, server.GetClientCount())
}
