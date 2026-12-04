package peering

import (
	"fmt"

	"faf-pioneer/applog"

	"github.com/pion/logging"
	"go.uber.org/zap"
)

// pionLoggerFactory forwards warnings and errors of pion/ice (e.g. an unreachable STUN or TURN server
// while gathering) into the adapter log. Pion logs nothing by default, so without it a failing server
// would only show up as missing candidates.
type pionLoggerFactory struct {
	logger *applog.Logger
}

func newPionLoggerFactory(logger *applog.Logger) logging.LoggerFactory {
	return &pionLoggerFactory{logger: logger}
}

func (f *pionLoggerFactory) NewLogger(scope string) logging.LeveledLogger {
	return &pionLogger{logger: f.logger, scope: scope}
}

// pionLogger drops trace, debug and info output, which pion produces for every connectivity check.
type pionLogger struct {
	logger *applog.Logger
	scope  string
}

func (l *pionLogger) Trace(string)          {}
func (l *pionLogger) Tracef(string, ...any) {}
func (l *pionLogger) Debug(string)          {}
func (l *pionLogger) Debugf(string, ...any) {}
func (l *pionLogger) Info(string)           {}
func (l *pionLogger) Infof(string, ...any)  {}

func (l *pionLogger) Warn(msg string) {
	l.logger.Warn("pion: "+msg, zap.String("pionScope", l.scope))
}

func (l *pionLogger) Warnf(format string, args ...any) {
	l.Warn(fmt.Sprintf(format, args...))
}

func (l *pionLogger) Error(msg string) {
	l.logger.Error("pion: "+msg, zap.String("pionScope", l.scope))
}

func (l *pionLogger) Errorf(format string, args ...any) {
	l.Error(fmt.Sprintf(format, args...))
}
