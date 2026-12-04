package applog

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

// setUpRemoteLogging builds the global logger like Initialize does (local core + remote core + the label
// fields) and points the remote sink at sender.
func setUpRemoteLogging(t *testing.T, sender RemoteLogSender) *remoteSink {
	t.Helper()

	isolateLoggingState(t)

	globalLogger = zap.New(
		zapcore.NewTee(&capturingCore{}, newRemoteCore(zapcore.InfoLevel)),
		zap.AddCaller(),
	).With(zap.Uint("localUserId", 1), zap.Uint64("localGameId", 2))
	setLogger(globalLogger)

	sink := newRemoteSink(sender, 10, getEncoderConfig())
	remoteSinkInstance = sink
	return sink
}

func flattenEntries(batches [][]*LogEntry) []*LogEntry {
	var all []*LogEntry
	for _, batch := range batches {
		all = append(all, batch...)
	}
	return all
}

func fieldMap(fields []zap.Field) map[string]any {
	enc := zapcore.NewMapObjectEncoder()
	for _, f := range fields {
		f.AddTo(enc)
	}
	return enc.Fields
}

func TestContextLoggerReachesRemoteSinkWithContextFields(t *testing.T) {
	sender := &fakeRemoteLogSender{}
	sink := setUpRemoteLogging(t, sender)

	ctx := AddContextFields(context.Background(), zap.Uint("remotePlayerId", 42))
	FromContext(ctx).Info("ICE gathering finished", zap.Int("relay", 2))
	Info("package level message", zap.String("addressFamily", "IPv4"))
	FromContext(ctx).Debug("below the level, not sent")

	sink.Shutdown(time.Second)

	entries := flattenEntries(sender.getEntries())
	require.Len(t, entries, 2, "every message must reach the remote sink exactly once")

	assert.Equal(t, "ICE gathering finished", entries[0].Entry.Message)
	fields := fieldMap(entries[0].Fields)
	assert.EqualValues(t, 42, fields["remotePlayerId"])
	assert.EqualValues(t, 2, fields["relay"])
	assert.NotContains(t, fields, "localUserId", "label fields are attached by ICE-Breaker")
	assert.NotContains(t, fields, "localGameId", "label fields are attached by ICE-Breaker")

	assert.Equal(t, "package level message", entries[1].Entry.Message)
	assert.Equal(t, "IPv4", fieldMap(entries[1].Fields)["addressFamily"])
	assert.Contains(t, entries[1].Entry.Caller.File, "remote_core_test.go",
		"the caller must point at the logging call, not at applog")
}

func TestRemoteCoreWritesNothingWithoutSender(t *testing.T) {
	isolateLoggingState(t)
	core := newRemoteCore(zapcore.InfoLevel)
	remoteSinkInstance = nil

	logger := zap.New(core)
	assert.NotPanics(t, func() { logger.Info("no remote sender configured") })
}
