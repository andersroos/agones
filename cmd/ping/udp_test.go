// Copyright Contributors to Agones a Series of LF Projects, LLC.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package main

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/utils/clock"
	testclocks "k8s.io/utils/clock/testing"
)

type mockAddr struct {
	addr string
}

func (m *mockAddr) Network() string {
	return m.addr
}

func (m *mockAddr) String() string {
	return m.addr
}

func TestUDPServerVisit(t *testing.T) {
	t.Parallel()

	fc := testclocks.NewFakeClock(time.Now())
	u, err := defaultFixture(fc)
	require.NoError(t, err)
	defer u.close()

	// gate
	assert.Empty(t, u.limits)

	m := &mockAddr{addr: "[::1]:52998"}

	u.rateLimitedEchoResponse([]byte{}, m)

	// gate
	assert.NotEmpty(t, u.limits)
	assert.Len(t, u.limits, 1)
	assert.Equal(t, fc.Now(), u.limits[m.Network()].stamp)

	fc.Step(30 * time.Second)

	u.rateLimitedEchoResponse([]byte{}, m)
	assert.Len(t, u.limits, 1)
	assert.Equal(t, fc.Now(), u.limits[m.Network()].stamp)

	m = &mockAddr{addr: "[::1]:52999"}
	u.rateLimitedEchoResponse([]byte{}, m)
	assert.Len(t, u.limits, 2)
	assert.Equal(t, fc.Now(), u.limits[m.Network()].stamp)
}

func TestUDPServerCleanup(t *testing.T) {
	t.Parallel()

	fc := testclocks.NewFakeClock(time.Now())
	u, err := defaultFixture(fc)
	require.NoError(t, err)
	defer u.close()

	// gate
	assert.Empty(t, u.limits)

	m := &mockAddr{addr: "[::1]:52998"}
	u.rateLimitedEchoResponse([]byte{}, m)

	// gate
	assert.NotEmpty(t, u.limits)

	assert.Equal(t, u.clock.Now(), u.limits[m.String()].stamp)
	fc.Step(10 * time.Second)
	u.cleanUp()
	assert.NotEmpty(t, u.limits)

	fc.Step(time.Minute)
	u.cleanUp()
	assert.Empty(t, u.limits)
}

func TestUDPServerRateLimitDisabled(t *testing.T) {
	t.Parallel()

	u, err := defaultFixture(clock.RealClock{})
	require.NoError(t, err)
	defer u.close()
	u.rateLimit = 0

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	u.readWriteLoop(ctx)

	client, err := net.Dial("udp", u.conn.LocalAddr().String())
	require.NoError(t, err)
	defer client.Close() // nolint: errcheck
	require.NoError(t, client.SetReadDeadline(time.Now().Add(5*time.Second)))

	// well above the burst of the fixture, so all would not pass a rate limit
	for i := 0; i < 50; i++ {
		_, err = client.Write([]byte("ping"))
		require.NoError(t, err)

		b := make([]byte, 1024)
		n, err := client.Read(b)
		require.NoError(t, err)
		assert.Equal(t, "ping", string(b[:n]))
	}

	u.limitsMutex.Lock()
	defer u.limitsMutex.Unlock()
	assert.Empty(t, u.limits)
}

func TestUDPServerHealth(t *testing.T) {
	t.Parallel()

	fc := testclocks.NewFakeClock(time.Now())
	u, err := defaultFixture(fc)
	require.NoError(t, err)
	defer u.close()

	require.Error(t, u.Health())

	ctx, cancel := context.WithCancel(context.Background())

	u.run(ctx)
	require.NoError(t, u.Health())

	cancel()

	err = wait.PollUntilContextTimeout(context.Background(), time.Second, 5*time.Second, true, func(_ context.Context) (bool, error) {
		return u.Health() != nil, nil
	})

	assert.NoError(t, err)
}

func defaultFixture(cl clock.WithTickerAndDelayedExecution) (*udpServer, error) {
	u := newUDPServer(5)
	u.clock = cl
	var err error
	u.conn, err = net.ListenPacket("udp", ":0")
	return u, err
}
