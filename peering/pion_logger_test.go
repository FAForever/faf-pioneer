package peering

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zapcore"
)

func TestPionLoggerDemotesBenignWarnings(t *testing.T) {
	logger, logs := newObservedLogger()
	pion := newPionLoggerFactory(logger).NewLogger("ice")

	pion.Warnf("Discard message from (%s), unknown TransactionID 0x%x", "udp4 host 192.168.0.2:1234", 42)
	pion.Warn("Failed to ping without candidate pairs. Connection is not possible yet.")
	pion.Warnf("Failed to dial TCP address %s: %v", "198.51.100.1:3478", "i/o timeout")
	pion.Infof("dropped %d", 1)

	entries := logs.All()
	require.Len(t, entries, 3)
	require.Equal(t, zapcore.DebugLevel, entries[0].Level)
	require.Equal(t, zapcore.DebugLevel, entries[1].Level)
	require.Equal(t, zapcore.WarnLevel, entries[2].Level)
	require.Equal(t, "pion: Failed to dial TCP address 198.51.100.1:3478: i/o timeout", entries[2].Message)
	require.Equal(t, "ice", entries[2].ContextMap()["pionScope"])
}
