package utils

import (
	"io"
	"os"
	"strings"

	"github.com/sirupsen/logrus"
)

// Log is the global logrus logger outputting to stderr so CLI stdout stays clean.
var Log = newDefaultLogger()

func newDefaultLogger() *logrus.Logger {
	l := logrus.New()
	l.SetOutput(os.Stderr)
	l.SetLevel(logrus.InfoLevel)
	l.SetFormatter(&logrus.TextFormatter{
		FullTimestamp:   true,
		TimestampFormat: "15:04:05.000",
	})
	return l
}

// InitLogger configures the global logger level (e.g. "debug", "info", "warn", "error").
func InitLogger(level string) error {
	if strings.TrimSpace(level) == "" {
		Log.SetLevel(logrus.InfoLevel)
		return nil
	}
	parsed, err := logrus.ParseLevel(strings.TrimSpace(level))
	if err != nil {
		return err
	}
	Log.SetLevel(parsed)
	return nil
}

func SetLogOutput(w io.Writer) {
	if w != nil {
		Log.SetOutput(w)
	}
}

func WithField(key string, value any) *logrus.Entry {
	return Log.WithField(key, value)
}

func WithFields(fields logrus.Fields) *logrus.Entry {
	return Log.WithFields(fields)
}

func Debug(args ...any)                 { Log.Debug(args...) }
func Debugf(format string, args ...any) { Log.Debugf(format, args...) }
func Info(args ...any)                  { Log.Info(args...) }
func Infof(format string, args ...any)  { Log.Infof(format, args...) }
func Warn(args ...any)                  { Log.Warn(args...) }
func Warnf(format string, args ...any)  { Log.Warnf(format, args...) }
func Error(args ...any)                 { Log.Error(args...) }
func Errorf(format string, args ...any) { Log.Errorf(format, args...) }
