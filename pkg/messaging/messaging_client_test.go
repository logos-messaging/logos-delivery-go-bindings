package messaging

import (
	"context"
	"errors"
	"testing"
	"time"
)

const testPayloadTopic ContentTopic = "/logos-delivery-go-bindings/1/max-payload/proto"

func addLocalPreset(t *testing.T, presetName, maxMessageSize string) {
	t.Helper()
	if err := AddPreset(presetName, PresetFields{
		"clusterId":      3,
		"maxMessageSize": maxMessageSize,
		"shardingConf":   []uint16{0},
	}); err != nil {
		t.Fatalf("AddPreset(%s): %v", presetName, err)
	}
}

func newLocalClient(t *testing.T, presetName string, extra Overrides) *MessagingClient {
	t.Helper()
	overrides := Overrides{
		"listen-address":     "127.0.0.1",
		"tcp-port":           0,
		"discv5-discovery":   false,
		"local-storage-path": ":memory:",
	}
	for k, v := range extra {
		overrides[k] = v
	}
	c, err := New(Config{
		Mode:               ModeCore,
		Preset:             presetName,
		MessagingOverrides: overrides,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() {
		if err := c.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	})
	return c
}

func TestMaxPayloadSizeLifecycleAndAnonymityLevels(t *testing.T) {
	const preset = "bindings.max-payload-basic"
	addLocalPreset(t, preset, "150KiB")

	noneClient := newLocalClient(t, preset, Overrides{"anonymity-level": "None"})
	prefClient := newLocalClient(t, preset, Overrides{"anonymity-level": "Preferred"})
	reqClient := newLocalClient(t, preset, Overrides{"anonymity-level": "Required"})

	noneMax, err := noneClient.MaxPayloadSize(testPayloadTopic)
	if err != nil {
		t.Fatalf("MaxPayloadSize(None): %v", err)
	}
	prefMax, err := prefClient.MaxPayloadSize(testPayloadTopic)
	if err != nil {
		t.Fatalf("MaxPayloadSize(Preferred): %v", err)
	}
	reqMax, err := reqClient.MaxPayloadSize(testPayloadTopic)
	if err != nil {
		t.Fatalf("MaxPayloadSize(Required): %v", err)
	}

	if noneMax != prefMax {
		t.Errorf("None (%d) != Preferred (%d)", noneMax, prefMax)
	}
	if noneMax >= 150*1024 {
		t.Errorf("None = %d, want < %d", noneMax, 150*1024)
	}
	if noneMax <= reqMax {
		t.Errorf("None (%d) <= Required (%d)", noneMax, reqMax)
	}
	if reqMax <= 0 {
		t.Errorf("Required = %d, want > 0", reqMax)
	}

	if err := noneClient.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	runningMax, err := noneClient.MaxPayloadSize(testPayloadTopic)
	if err != nil {
		t.Fatalf("MaxPayloadSize while running: %v", err)
	}
	if runningMax != noneMax {
		t.Errorf("MaxPayloadSize while running = %d, want %d", runningMax, noneMax)
	}

	if err := noneClient.Stop(); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	stoppedMax, err := noneClient.MaxPayloadSize(testPayloadTopic)
	if err != nil {
		t.Fatalf("MaxPayloadSize after Stop: %v", err)
	}
	if stoppedMax != noneMax {
		t.Errorf("MaxPayloadSize after Stop = %d, want %d", stoppedMax, noneMax)
	}

	for _, bad := range []ContentTopic{"", "not-a-topic", "/app/1/\xff/proto"} {
		if _, err := noneClient.MaxPayloadSize(bad); err == nil {
			t.Errorf("MaxPayloadSize(%q) succeeded, want error", bad)
		}
	}

	if err := noneClient.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, err := noneClient.MaxPayloadSize(testPayloadTopic); !errors.Is(err, ErrClosed) {
		t.Errorf("MaxPayloadSize after Close = %v, want ErrClosed", err)
	}
}

func TestMaxPayloadSizeCappedByMaxMessageSize(t *testing.T) {
	const preset = "bindings.max-payload-cap"
	addLocalPreset(t, preset, "1KiB")

	noneClient := newLocalClient(t, preset, Overrides{"anonymity-level": "None"})
	reqClient := newLocalClient(t, preset, Overrides{"anonymity-level": "Required"})

	noneMax, err := noneClient.MaxPayloadSize(testPayloadTopic)
	if err != nil {
		t.Fatalf("MaxPayloadSize(None): %v", err)
	}
	reqMax, err := reqClient.MaxPayloadSize(testPayloadTopic)
	if err != nil {
		t.Fatalf("MaxPayloadSize(Required): %v", err)
	}
	if reqMax != noneMax || reqMax <= 0 || reqMax >= 1024 {
		t.Errorf("Required=%d None=%d, want equal and in (0, 1024)", reqMax, noneMax)
	}
}

func TestMaxPayloadSizeMatchesSend(t *testing.T) {
	const preset = "bindings.max-payload-send"
	addLocalPreset(t, preset, "150KiB")

	peer := newLocalClient(t, preset, nil)
	if err := peer.Start(); err != nil {
		t.Fatalf("peer.Start: %v", err)
	}
	if err := peer.Subscribe(testPayloadTopic); err != nil {
		t.Fatalf("peer.Subscribe: %v", err)
	}

	for _, level := range []string{"None", "Preferred", "Required"} {
		t.Run(level, func(t *testing.T) {
			client := newLocalClient(t, preset, Overrides{"anonymity-level": level})
			if err := client.Start(); err != nil {
				t.Fatalf("Start: %v", err)
			}

			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()

			if err := client.Node().Peers().ConnectTo(ctx, peer.Node()); err != nil {
				t.Fatalf("ConnectTo: %v", err)
			}

			maxSize, err := client.MaxPayloadSize(testPayloadTopic)
			if err != nil {
				t.Fatalf("MaxPayloadSize: %v", err)
			}

			// MaxPayloadSize budgets for a worst-case 10-byte sint64 timestamp (1 wire byte
			// of headroom on current clocks), so maxSize+2 always exceeds the limit.
			_, err = client.Send(ctx, testPayloadTopic, make([]byte, maxSize+2), true)
			if err == nil {
				t.Fatalf("Send(maxSize+2=%d) succeeded, want SendTooLarge", maxSize+2)
			}
			var se *SendError
			if !errors.As(err, &se) || se.Kind != SendTooLarge {
				t.Fatalf("Send(maxSize+2) error = %v, want SendTooLarge", err)
			}

			hash, err := client.Send(ctx, testPayloadTopic, make([]byte, maxSize), true)
			if err != nil {
				t.Fatalf("Send(maxSize=%d): %v", maxSize, err)
			}
			if len(hash) != 66 {
				t.Errorf("Send(maxSize=%d) hash = %q, want 0x and 64 hex digits", maxSize, hash)
			}
		})
	}
}
