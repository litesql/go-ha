package grpc

import (
	"context"
	"errors"
	"math/rand/v2"
	"reflect"
	"strings"
	"time"
)

const (
	sqliteBusyCode    = 5 // SQLITE_BUSY base result code (includes SQLITE_BUSY_SNAPSHOT = 517, etc.)
	busyBaseBackoff   = 200 * time.Microsecond
	busyMaxBackoff    = 10 * time.Millisecond
	DefaultMaxRetries = 256
)

// IsSQLiteBusyError reports whether err represents a transient SQLite busy/snapshot
// concurrency conflict (base code SQLITE_BUSY = 5, including SQLITE_BUSY_SNAPSHOT),
// ignoring context cancellation or deadline errors.
func IsSQLiteBusyError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	if hasSQLiteBusyCode(err) {
		return true
	}
	lower := strings.ToLower(err.Error())
	return strings.Contains(lower, "sqlite_busy") || strings.Contains(lower, "database is locked")
}

func isSQLiteBusyError(err error) bool {
	return IsSQLiteBusyError(err)
}

func isRetryableBusy(ctx context.Context, err error) bool {
	if ctx != nil && ctx.Err() != nil {
		return false
	}
	return IsSQLiteBusyError(err)
}

func hasSQLiteBusyCode(err error) bool {
	if err == nil {
		return false
	}
	if ec, ok := err.(interface{ ExtendedCode() int }); ok {
		if code := ec.ExtendedCode(); code > 0 && (code&0xff) == sqliteBusyCode {
			return true
		}
	}
	if c, ok := err.(interface{ Code() int }); ok {
		if code := c.Code(); code > 0 && (code&0xff) == sqliteBusyCode {
			return true
		}
	}
	if structHasSQLiteBusyField(err) {
		return true
	}
	switch u := err.(type) {
	case interface{ Unwrap() error }:
		return hasSQLiteBusyCode(u.Unwrap())
	case interface{ Unwrap() []error }:
		for _, sub := range u.Unwrap() {
			if hasSQLiteBusyCode(sub) {
				return true
			}
		}
	}
	return false
}

func structHasSQLiteBusyField(err error) bool {
	rv := reflect.ValueOf(err)
	for rv.Kind() == reflect.Pointer {
		if rv.IsNil() {
			return false
		}
		rv = rv.Elem()
	}
	if !rv.IsValid() || rv.Kind() != reflect.Struct {
		return false
	}
	extField := rv.FieldByName("ExtendedCode")
	if !extField.IsValid() {
		return false
	}
	if code, ok := intFromReflectValue(extField); ok && code > 0 && (code&0xff) == sqliteBusyCode {
		return true
	}
	if codeField := rv.FieldByName("Code"); codeField.IsValid() {
		if code, ok := intFromReflectValue(codeField); ok && code > 0 && (code&0xff) == sqliteBusyCode {
			return true
		}
	}
	return false
}

func intFromReflectValue(v reflect.Value) (int, bool) {
	switch v.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return int(v.Int()), true
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return int(v.Uint()), true
	default:
		return 0, false
	}
}

// SleepBusyBackoff waits for a short exponential backoff with full jitter
// (starting at ~200µs cap, doubling up to 10ms ceiling) and aborts immediately
// when ctx is canceled.
func SleepBusyBackoff(ctx context.Context, attempt int) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	if attempt < 0 {
		attempt = 0
	}
	capDur := busyMaxBackoff
	if attempt < 6 {
		if scaled := busyBaseBackoff << attempt; scaled < busyMaxBackoff {
			capDur = scaled
		}
	}
	delay := time.Duration(1 + rand.Int64N(int64(capDur)))
	if ctx == nil {
		time.Sleep(delay)
		return nil
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return ctx.Err()
	}
}

func sleepBusyBackoff(ctx context.Context, attempt int) error {
	return SleepBusyBackoff(ctx, attempt)
}
