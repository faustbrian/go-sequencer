package scheduler_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	sequencer "github.com/faustbrian/go-sequencer/v2"
	"github.com/faustbrian/go-sequencer/v2/scheduler"
)

func TestAdapterSchedulesExplicitEligibility(t *testing.T) {
	t.Parallel()

	destination := &schedulerStub{}
	adapter, err := scheduler.New(destination)
	if err != nil {
		t.Fatal(err)
	}
	at := time.Date(2026, 7, 20, 10, 0, 0, 0, time.UTC)
	if err := adapter.Defer(context.Background(), "postal.backfill", 2, at); err != nil {
		t.Fatal(err)
	}
	if destination.request.OperationID != "postal.backfill" || !destination.request.EligibleAt.Equal(at) {
		t.Fatalf("scheduled = %+v", destination.request)
	}
}

func TestAdapterRejectsInvalidDependenciesAndRequests(t *testing.T) {
	t.Parallel()

	if _, err := scheduler.New(nil); !errors.Is(err, scheduler.ErrInvalidAdapter) {
		t.Fatalf("New(nil) error = %v", err)
	}
	adapter := succeeded[*scheduler.Adapter](t)(scheduler.New(&schedulerStub{}))
	for _, request := range []scheduler.Request{
		{Version: 1, EligibleAt: time.Now()},
		{OperationID: "Invalid", Version: 1, EligibleAt: time.Now()},
		{OperationID: sequencer.OperationID("a" + strings.Repeat("b", 255)), Version: 1, EligibleAt: time.Now()},
		{OperationID: "a", EligibleAt: time.Now()},
		{OperationID: "a", Version: 1},
	} {
		if err := adapter.Defer(context.Background(), request.OperationID, request.Version, request.EligibleAt); !errors.Is(err, scheduler.ErrInvalidAdapter) {
			t.Fatalf("Defer(%+v) error = %v", request, err)
		}
	}
	cause := errors.New("schedule")
	adapter = succeeded[*scheduler.Adapter](t)(scheduler.New(&schedulerStub{err: cause}))
	if err := adapter.Defer(context.Background(), "a", 1, time.Now()); !errors.Is(err, cause) {
		t.Fatalf("Defer() error = %v", err)
	}
}

type schedulerStub struct {
	request scheduler.Request
	err     error
}

func (stub *schedulerStub) Schedule(_ context.Context, request scheduler.Request) error {
	stub.request = request
	return stub.err
}

// succeeded fails the test when a constructor returns an error.
func succeeded[T any](t testing.TB) func(T, error) T {
	t.Helper()
	return func(value T, err error) T {
		t.Helper()
		if err != nil {
			t.Fatalf("unexpected error = %v", err)
		}
		return value
	}
}
