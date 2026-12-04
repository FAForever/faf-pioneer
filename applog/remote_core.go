package applog

import (
	"sync/atomic"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

// remoteOnlyLabelKeys are fields that ICE-Breaker already attaches to every forwarded entry as stream
// labels, so sending them along as metadata would only duplicate them.
var remoteOnlyLabelKeys = map[string]struct{}{
	"localUserId": {},
	"localGameId": {},
}

// remoteCore is the zap core that feeds remoteSinkInstance. Being part of the global logger's tee, it also
// receives entries of loggers derived with With (e.g. FromContext), together with their context fields.
// It writes nothing until a remote sender is set and stops writing once Shutdown stops accepting logs.
type remoteCore struct {
	zapcore.LevelEnabler
	fields []zap.Field
}

func newRemoteCore(level zapcore.LevelEnabler) *remoteCore {
	return &remoteCore{LevelEnabler: level}
}

func (c *remoteCore) With(fields []zap.Field) zapcore.Core {
	merged := make([]zap.Field, 0, len(c.fields)+len(fields))
	merged = append(merged, c.fields...)
	for _, field := range fields {
		if _, skip := remoteOnlyLabelKeys[field.Key]; skip {
			continue
		}
		merged = append(merged, field)
	}
	return &remoteCore{LevelEnabler: c.LevelEnabler, fields: merged}
}

func (c *remoteCore) Check(entry zapcore.Entry, checked *zapcore.CheckedEntry) *zapcore.CheckedEntry {
	if c.Enabled(entry.Level) {
		return checked.AddCore(entry, c)
	}
	return checked
}

func (c *remoteCore) Write(entry zapcore.Entry, fields []zap.Field) error {
	sink := remoteSinkInstance
	if sink == nil || atomic.LoadInt32(&acceptingLogs) == 0 {
		return nil
	}

	all := make([]zap.Field, 0, len(c.fields)+len(fields))
	all = append(all, c.fields...)
	all = append(all, fields...)

	if err := sink.Write(&LogEntry{Entry: &entry, Fields: all}); err != nil {
		// Never log through a remote-enabled logger here, that would recurse into this core.
		NoRemote().Error("remote sink write failed", zap.Error(err))
	}
	// A full remote buffer must not fail the write to the local cores.
	return nil
}

func (c *remoteCore) Sync() error {
	return nil
}
