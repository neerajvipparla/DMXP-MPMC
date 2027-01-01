package dmxp

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"runtime"
	"runtime/pprof"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// The tests use the region DMXP_REGION, or this one, and a channel each. Its number is the
// version of the memory layout, because a region that an older version left can't be opened.
const testRegion = "dmxp-go-tests-4"

func TestMain(m *testing.M) {
	if os.Getenv("DMXP_REGION") == "" {
		os.Setenv("DMXP_REGION", testRegion)
	}
	if channel := os.Getenv("DMXP_GO_TEST_SEND"); channel != "" {
		sendUntilKilled(channel)
	}
	os.Exit(m.Run())
}

func check(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func wantError(t testing.TB, err, want error) {
	t.Helper()
	if !errors.Is(err, want) {
		t.Fatalf("got error %v, want %v", err, want)
	}
}

func wantWithin(t testing.TB, start time.Time, limit time.Duration) {
	t.Helper()
	if took := time.Since(start); took > limit {
		t.Errorf("took %v, more than %v", took, limit)
	}
}

func producer(t testing.TB, channel int, options ...Option) *Producer {
	t.Helper()
	p, err := NewProducer(strconv.Itoa(channel), options...)
	check(t, err)
	t.Cleanup(func() { check(t, p.Close()) })
	return p
}

// consumer opens a channel and empties it, because an earlier run may have left messages.
func consumer(t testing.TB, channel int, options ...Option) *Consumer {
	t.Helper()
	c, err := NewConsumer(strconv.Itoa(channel), options...)
	check(t, err)
	t.Cleanup(func() { check(t, c.Close()) })
	for {
		_, ok, err := c.TryReceive()
		check(t, err)
		if !ok {
			return c
		}
	}
}

func cancelAfter(d time.Duration) context.Context {
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(d, cancel)
	return ctx
}

func TestMessagesOfAllSizes(t *testing.T) {
	c, p := consumer(t, 1), producer(t, 1)
	for _, size := range []int{0, 1, 64, 921, 922, 4095, 4096, 4097, 1_000_000, 8_000_000, 3, 0} {
		data := make([]byte, size)
		rand.Read(data)
		check(t, p.Send(data))
		m, err := c.Receive()
		check(t, err)
		if !bytes.Equal(m.Data, data) {
			t.Fatalf("%d bytes came back as %d other bytes", size, len(m.Data))
		}
	}
	check(t, p.Send(nil))
	m, ok, err := c.TryReceive()
	check(t, err)
	if !ok || m.Data == nil || len(m.Data) != 0 {
		t.Fatalf("empty message: %v %v", m.Data, ok)
	}
}

func TestMeta(t *testing.T) {
	c, p := consumer(t, 2), producer(t, 2)
	before := time.Now()
	check(t, p.Send([]byte("abc")))
	m, err := c.Receive()
	check(t, err)
	if m.Meta.ChannelID != 2 || m.Meta.SenderPID != uint32(os.Getpid()) {
		t.Errorf("wrong metadata: %+v", m.Meta)
	}
	if age := m.Meta.Time.Sub(before); age < -time.Second || age > 10*time.Second {
		t.Errorf("sent %v after the start", age)
	}
}

func TestReceivedDataBelongsToTheCaller(t *testing.T) {
	c, p := consumer(t, 3), producer(t, 3)
	check(t, p.Send([]byte("first")))
	check(t, p.Send([]byte("other")))
	first, err := c.Receive()
	check(t, err)
	_, err = c.Receive()
	check(t, err)
	if string(first.Data) != "first" {
		t.Errorf("changed to %q", first.Data)
	}
}

func TestTryReceiveOnEmptyChannel(t *testing.T) {
	c := consumer(t, 4)
	if _, ok, err := c.TryReceive(); ok || err != nil {
		t.Fatal(ok, err)
	}
}

func TestFullChannel(t *testing.T) {
	c, p := consumer(t, 5, WithCapacity(4)), producer(t, 5)
	fill := func() {
		for range 4 {
			check(t, p.TrySend([]byte("x")))
		}
		wantError(t, p.TrySend([]byte("y")), ErrChannelFull)
	}
	fill()

	start := time.Now()
	err := p.SendContext(cancelAfter(50*time.Millisecond), []byte("y"))
	wantError(t, err, context.Canceled)
	wantError(t, err, ErrChannelFull)
	wantWithin(t, start, 150*time.Millisecond)

	// Send waits for room.
	time.AfterFunc(100*time.Millisecond, func() { c.Receive() })
	start = time.Now()
	check(t, p.Send([]byte("z")))
	if time.Since(start) < 80*time.Millisecond {
		t.Error("sent before there was room")
	}

	// Nothing failed above may be in the channel.
	for _, want := range []string{"x", "x", "x", "z"} {
		m, err := c.Receive()
		check(t, err)
		if string(m.Data) != want {
			t.Fatalf("got %q, want %q", m.Data, want)
		}
	}

	fill()
	start = time.Now()
	wantError(t, p.Send([]byte("y")), ErrChannelFull)
	if took := time.Since(start); took < 4900*time.Millisecond || took > 6*time.Second {
		t.Errorf("gave up after %v", took)
	}
}

func TestReceiveContextEnds(t *testing.T) {
	c, p := consumer(t, 6), producer(t, 6)
	start := time.Now()
	_, err := c.ReceiveContext(cancelAfter(30 * time.Millisecond))
	wantError(t, err, context.Canceled)
	wantWithin(t, start, 180*time.Millisecond)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	start = time.Now()
	_, err = c.ReceiveContext(ctx)
	wantError(t, err, context.DeadlineExceeded)
	wantWithin(t, start, 180*time.Millisecond)

	// A context that has already ended takes and sends nothing.
	wantError(t, p.SendContext(ctx, []byte("x")), context.DeadlineExceeded)
	check(t, p.Send([]byte("kept")))
	_, err = c.ReceiveContext(ctx)
	wantError(t, err, context.DeadlineExceeded)
	m, err := c.Receive()
	check(t, err)
	if string(m.Data) != "kept" {
		t.Errorf("got %q", m.Data)
	}
}

// Contexts that end at random moments must not cost a message, large or small.
func TestCancellingLosesNothing(t *testing.T) {
	const total = 20_000
	c, p := consumer(t, 7), producer(t, 7)
	seen := make([]atomic.Int32, total)
	var received atomic.Int32
	var wg sync.WaitGroup
	deadline := time.Now().Add(30 * time.Second)
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; received.Load() < total && time.Now().Before(deadline); i++ {
				ctx, cancel := context.WithTimeout(context.Background(), time.Duration(i%50)*time.Microsecond)
				m, err := c.ReceiveContext(ctx)
				cancel()
				if err == nil {
					seen[binary.LittleEndian.Uint32(m.Data)].Add(1)
					received.Add(1)
				} else if !errors.Is(err, context.DeadlineExceeded) {
					t.Error(err)
					return
				}
			}
		}()
	}
	for i := range total {
		size := 8
		if i%10 == 0 {
			size = 5000 // more than the first buffer
		}
		data := make([]byte, size)
		binary.LittleEndian.PutUint32(data, uint32(i))
		check(t, p.Send(data))
	}
	wg.Wait()
	for i := range seen {
		if n := seen[i].Load(); n != 1 {
			t.Fatalf("message %d was received %d times", i, n)
		}
	}
}

func TestManyGoroutines(t *testing.T) {
	const senders, each = 16, 2000
	c, p := consumer(t, 8), producer(t, 8)
	var sum atomic.Int64
	var receivers, sending sync.WaitGroup
	for range 16 {
		receivers.Add(1)
		go func() {
			defer receivers.Done()
			for {
				m, err := c.Receive()
				if err != nil {
					t.Error(err)
					return
				}
				if len(m.Data) == 0 {
					return
				}
				sum.Add(int64(binary.LittleEndian.Uint32(m.Data)))
			}
		}()
	}
	for range senders {
		sending.Add(1)
		go func() {
			defer sending.Done()
			for i := range each {
				if err := p.Send(binary.LittleEndian.AppendUint32(nil, uint32(i))); err != nil {
					t.Error(err)
				}
			}
		}()
	}
	sending.Wait()
	for range 16 {
		check(t, p.Send(nil))
	}
	receivers.Wait()
	if want := int64(senders * each * (each - 1) / 2); sum.Load() != want {
		t.Errorf("sum is %d, want %d", sum.Load(), want)
	}
}

func TestCloseWhileOthersWait(t *testing.T) {
	c := consumer(t, 9, WithCapacity(4))
	p := producer(t, 9)
	goroutines, threads := runtime.NumGoroutine(), pprof.Lookup("threadcreate").Count()
	const waiting = 500
	results := make(chan error, waiting)
	for range waiting {
		go func() {
			_, err := c.Receive()
			results <- err
		}()
	}
	time.Sleep(200 * time.Millisecond)
	// Each thread that waits in the library would use one of 1,024 places in the region.
	if more := pprof.Lookup("threadcreate").Count() - threads; more > 30 {
		t.Errorf("%d waiting goroutines started %d threads", waiting, more)
	}
	start := time.Now()
	check(t, c.Close())
	check(t, c.Close())
	for range waiting {
		wantError(t, <-results, ErrClosed)
	}
	wantWithin(t, start, 250*time.Millisecond)
	_, err := c.Receive()
	wantError(t, err, ErrClosed)
	_, _, err = c.TryReceive()
	wantError(t, err, ErrClosed)

	// The same for senders that wait for room.
	for p.TrySend(nil) == nil {
	}
	for range waiting {
		go func() { results <- p.Send([]byte("x")) }()
	}
	time.Sleep(50 * time.Millisecond)
	start = time.Now()
	check(t, p.Close())
	for range waiting {
		wantError(t, <-results, ErrClosed)
	}
	wantWithin(t, start, 250*time.Millisecond)
	wantError(t, p.TrySend(nil), ErrClosed)

	for i := 0; runtime.NumGoroutine() > goroutines; i++ {
		if i == 100 {
			t.Fatalf("%d goroutines, was %d", runtime.NumGoroutine(), goroutines)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestCloseDuringTraffic(t *testing.T) {
	for range 50 {
		c, err := NewConsumer("10")
		check(t, err)
		p, err := NewProducer("10")
		check(t, err)
		var wg sync.WaitGroup
		for range 4 {
			wg.Add(2)
			go func() {
				defer wg.Done()
				for {
					if err := p.Send(make([]byte, 2000)); err != nil {
						wantError(t, err, ErrClosed)
						return
					}
				}
			}()
			go func() {
				defer wg.Done()
				for {
					if _, err := c.Receive(); err != nil {
						wantError(t, err, ErrClosed)
						return
					}
				}
			}()
		}
		time.Sleep(2 * time.Millisecond)
		p.Close()
		c.Close()
		wg.Wait()
	}
}

func TestDisconnect(t *testing.T) {
	// Off by default.
	c := consumer(t, 11)
	_, err := c.ReceiveContext(cancelAfter(400 * time.Millisecond))
	wantError(t, err, context.Canceled)

	c = consumer(t, 11, WithDisconnectAfter(300*time.Millisecond))
	p := producer(t, 11)
	check(t, p.Send([]byte("last")))
	check(t, p.Close())
	m, err := c.Receive()
	check(t, err)
	if string(m.Data) != "last" {
		t.Errorf("got %q", m.Data)
	}
	// All that wait are told at about the same time, and again when they come back.
	for range 2 {
		start := time.Now()
		results := make(chan error, 20)
		for range cap(results) {
			go func() {
				_, err := c.Receive()
				results <- err
			}()
		}
		for range cap(results) {
			wantError(t, <-results, ErrDisconnected)
		}
		if took := time.Since(start); took < 300*time.Millisecond || took > 800*time.Millisecond {
			t.Errorf("took %v", took)
		}
	}

	// A receive with a time limit never reports it.
	ctx, cancel := context.WithTimeout(context.Background(), 600*time.Millisecond)
	defer cancel()
	_, err = c.ReceiveContext(ctx)
	wantError(t, err, context.DeadlineExceeded)

	// A live producer that sends nothing is not gone.
	producer(t, 11)
	_, err = c.ReceiveContext(cancelAfter(600 * time.Millisecond))
	wantError(t, err, context.Canceled)
}

func TestCapacityMeansAtLeast(t *testing.T) {
	c, p := consumer(t, 12), producer(t, 12, WithCapacity(2048))
	for range 2048 {
		check(t, p.TrySend(nil))
	}
	// Smaller changes nothing.
	c2 := consumer(t, 12, WithCapacity(2))
	_, _, err := c2.TryReceive()
	check(t, err)
	_, _, err = c.TryReceive()
	check(t, err)
	for range 2048 {
		check(t, p.TrySend(nil))
	}
}

func TestErrors(t *testing.T) {
	for _, test := range []struct {
		channel string
		options []Option
		want    error
	}{
		{"", nil, ErrInvalidArgument},
		{"256", nil, ErrInvalidArgument},
		{"99999999999999999999", nil, ErrInvalidArgument},
		{"a\x00b", nil, ErrInvalidArgument},
		{"1", []Option{WithRegion("a\x00b")}, ErrInvalidArgument},
		{"1", []Option{WithCapacity(3)}, ErrInvalidArgument},
		{"1", []Option{WithCapacity(-1)}, ErrInvalidArgument},
		{"1", []Option{WithCapacity(1 << 40)}, ErrInvalidArgument},
		{" a", nil, ErrInvalidArgument},
		{"caf\xe9", nil, ErrInvalidArgument},
		{"1", []Option{WithRegion("")}, ErrInvalidArgument},
		{"1", []Option{WithRegion("12345678901234567890123456789012345678901")}, ErrInvalidArgument},
	} {
		if p, err := NewProducer(test.channel, test.options...); p != nil || !errors.Is(err, test.want) {
			t.Errorf("producer %q: %v, want %v", test.channel, err, test.want)
		}
		if c, err := NewConsumer(test.channel, test.options...); c != nil || !errors.Is(err, test.want) {
			t.Errorf("consumer %q: %v, want %v", test.channel, err, test.want)
		}
	}
	_, err := NewConsumer("1", WithDisconnectAfter(-time.Second))
	wantError(t, err, ErrInvalidArgument)

	p := producer(t, 13)
	err = p.Send(make([]byte, 64<<20))
	wantError(t, err, ErrMessageTooLarge)
	var e *Error
	if !errors.As(err, &e) || e.Code != -8 || errors.Is(err, ErrChannelFull) {
		t.Errorf("wrong error: %#v", err)
	}
}

// drained opens a channel by name and empties it.
func drained(t *testing.T, channel string, options ...Option) *Consumer {
	t.Helper()
	c, err := NewConsumer(channel, options...)
	check(t, err)
	t.Cleanup(func() { c.Close() })
	for {
		if _, ok, err := c.TryReceive(); err != nil || !ok {
			check(t, err)
			return c
		}
	}
}

func TestNames(t *testing.T) {
	// The consumer starts first, and waits for its sender.
	c := drained(t, "go names é")
	received := make(chan Message)
	go func() {
		m, err := c.Receive()
		if err != nil {
			t.Error(err)
		}
		received <- m
	}()
	time.Sleep(50 * time.Millisecond)
	p, err := NewProducer("go names é")
	check(t, err)
	defer p.Close()
	check(t, p.Send([]byte("hello")))
	m := <-received
	if string(m.Data) != "hello" {
		t.Fatalf("got %q", m.Data)
	}

	other := drained(t, "go other name")
	check(t, p.Send([]byte("not for the other")))
	if _, ok, err := other.TryReceive(); ok || err != nil {
		t.Error("two names share a channel", err)
	}
	check(t, func() error { _, err := c.Receive(); return err }())

	_, err = NewProducer(strconv.Itoa(int(m.Meta.ChannelID)))
	wantError(t, err, ErrInvalidArgument)
	if !strings.Contains(err.Error(), "go names é") {
		t.Errorf("the error doesn't say the name: %v", err)
	}
}

func TestRegions(t *testing.T) {
	here := drained(t, "regions")
	there := drained(t, "regions", WithRegion(testRegion+"-other"))
	p, err := NewProducer("regions", WithRegion(testRegion+"-other"))
	check(t, err)
	defer p.Close()
	check(t, p.Send([]byte("x")))
	if _, ok, err := here.TryReceive(); ok || err != nil {
		t.Error("arrived in the wrong region", err)
	}
	if m, ok, err := there.TryReceive(); !ok || err != nil || string(m.Data) != "x" {
		t.Error(m, ok, err)
	}
}

// A Python program answers on the channel that we name. Skipped without Python or the shared
// library.
func TestWithPython(t *testing.T) {
	const script = `
import dmxp
with dmxp.Consumer("go-to-python") as requests, dmxp.Producer("python-to-go") as replies:
    replies.send(requests.receive(10).text().upper())
`
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("no Python")
	}
	replies := drained(t, "python-to-go")
	drained(t, "go-to-python")
	command := exec.Command(python, "-B", "-c", script)
	command.Env = append(os.Environ(), "PYTHONPATH=../python/src")
	if out, err := exec.Command(python, "-B", "-c",
		"import sys; sys.path.insert(0, '../python/src'); import dmxp; dmxp._ffi.library()").CombinedOutput(); err != nil {
		t.Skipf("no Python package with its library: %s", out)
	}
	p, err := NewProducer("go-to-python")
	check(t, err)
	defer p.Close()
	check(t, p.Send([]byte("from go é")))
	out, err := command.CombinedOutput()
	if err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	m, ok, err := replies.TryReceive()
	if !ok || err != nil || string(m.Data) != "FROM GO É" {
		t.Errorf("got %q, %v, %v", m.Data, ok, err)
	}
}

// The text of an error belongs to an OS thread in the library, so it is easy to mix up.
func TestErrorTextBelongsToTheCall(t *testing.T) {
	p := producer(t, 13)
	var wg sync.WaitGroup
	for i := range 32 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			size := 40_000_000 + i
			data := make([]byte, size)
			for range 20 {
				err := p.Send(data)
				if err == nil || !bytes.Contains([]byte(err.Error()), []byte(strconv.Itoa(size))) {
					t.Errorf("size %d: %v", size, err)
				}
			}
		}()
	}
	wg.Wait()
}

func sendUntilKilled(channel string) {
	p, err := NewProducer(channel)
	for i := 0; err == nil; i++ {
		err = p.Send(fmt.Appendf(nil, "message %d", i))
	}
	fmt.Fprintln(os.Stderr, err)
	os.Exit(1)
}

func TestOtherProcessIsKilled(t *testing.T) {
	c := consumer(t, 14, WithDisconnectAfter(200*time.Millisecond))
	child := exec.Command(os.Args[0])
	child.Env = append(os.Environ(), "DMXP_GO_TEST_SEND=14")
	var output bytes.Buffer
	child.Stderr = &output
	check(t, child.Start())
	for i := range 50_000 {
		m, err := c.ReceiveContext(cancelAfter(20 * time.Second))
		check(t, err)
		if want := fmt.Sprint("message ", i); string(m.Data) != want {
			t.Fatalf("got %q, want %q; %s", m.Data, want, output.String())
		}
	}
	check(t, child.Process.Kill())
	child.Wait()
	for {
		if _, err := c.Receive(); err != nil {
			wantError(t, err, ErrDisconnected)
			break
		}
	}
}

func BenchmarkSendReceive64(b *testing.B) {
	c, p := consumer(b, 20), producer(b, 20)
	data := make([]byte, 64)
	b.ReportAllocs()
	for b.Loop() {
		if err := p.Send(data); err != nil {
			b.Fatal(err)
		}
		if _, err := c.Receive(); err != nil {
			b.Fatal(err)
		}
	}
}

// One goroutine sends and another receives, so that messages queue up.
func BenchmarkStream64(b *testing.B) {
	c, p := consumer(b, 21), producer(b, 21)
	failed := make(chan error, 1)
	b.ReportAllocs()
	b.ResetTimer()
	go func() {
		data := make([]byte, 64)
		for range b.N {
			if err := p.Send(data); err != nil {
				failed <- err
				return
			}
		}
		failed <- nil
	}()
	for range b.N {
		if _, err := c.Receive(); err != nil {
			b.Fatal(err)
		}
	}
	check(b, <-failed)
}

func ExampleConsumer_Receive() {
	jobs, err := NewConsumer("30")
	if err != nil {
		fmt.Println(err)
		return
	}
	defer jobs.Close()

	sender, err := NewProducer("30")
	if err != nil {
		fmt.Println(err)
		return
	}
	defer sender.Close()

	if err := sender.Send([]byte("hello")); err != nil {
		fmt.Println(err)
	}
	message, err := jobs.Receive()
	fmt.Println(string(message.Data), err)
	// Output: hello <nil>
}

var _ = []io.Closer{(*Producer)(nil), (*Consumer)(nil)}
