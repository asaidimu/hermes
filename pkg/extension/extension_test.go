package extension

import (
	"context"
	"errors"
	"testing"
)

type stubMeter struct{ name string }

func (m stubMeter) Name() string { return m.name }
func (m stubMeter) Reserve(context.Context, Scope, int64) (Reservation, error) {
	return nil, nil
}

func TestRegistry(t *testing.T) {
	r := NewRegistry(stubMeter{"a"})
	if len(r.All()) != 1 {
		t.Fatalf("All length = %d", len(r.All()))
	}
	r.Register(stubMeter{"a"})
	r.Register(stubMeter{"b"})
	if len(r.All()) != 2 {
		t.Fatalf("All length after replacement = %d", len(r.All()))
	}
	var empty *Registry
	if empty.All() != nil {
		t.Fatal("nil registry must have no meters")
	}
}

func TestAnnotations(t *testing.T) {
	a := Annotations{"b": "2"}
	merged := a.Merge(Annotations{"a": "1", "b": "3"})
	keys := merged.Keys()
	if len(keys) != 2 || keys[0] != "a" || keys[1] != "b" || merged["b"] != "3" {
		t.Fatalf("Merge/Keys = %v / %v", merged, keys)
	}
}

func TestBlobRefs(t *testing.T) {
	v := map[string]any{"__blob_ref__": "ref-1", "size": float64(10)}
	ref, ok := IsBlobRef(v)
	if !ok || ref.Ref != "ref-1" || ref.Size != 10 {
		t.Fatalf("IsBlobRef = %+v, %v", ref, ok)
	}
	if _, err := Resolve(context.Background(), nil, ref); err == nil {
		t.Fatal("Resolve with nil store must fail")
	}
	store := &memBlobs{data: map[string][]byte{"ref-1": []byte("payload")}}
	got, err := Resolve(context.Background(), store, ref)
	if err != nil || string(got) != "payload" {
		t.Fatalf("Resolve = %q, %v", got, err)
	}
}

func TestLimitErrorUnwrap(t *testing.T) {
	cause := errors.New("scope full")
	err := &LimitError{Meter: "m", Units: 3, Cause: cause}
	if !errors.Is(err, cause) {
		t.Fatal("LimitError must unwrap its cause")
	}
}

type memBlobs struct{ data map[string][]byte }

func (s *memBlobs) Put(_ context.Context, id string, data []byte) error {
	s.data[id] = append([]byte(nil), data...)
	return nil
}
func (s *memBlobs) Get(_ context.Context, id string) ([]byte, bool) {
	b, ok := s.data[id]
	return b, ok
}
func (s *memBlobs) Delete(_ context.Context, id string) error {
	delete(s.data, id)
	return nil
}
