/*
Copyright 2026 Google LLC

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    https://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package util

import (
	"sync"
	"testing"
)

// AC-1: Store and Load (insert, overwrite, nil, empty key).
func TestVolumeStateStoreStoreAndLoad(t *testing.T) {
	s := NewVolumeStateStore()
	v1 := &VolumeState{VolumeName: "vol-1"}
	v2 := &VolumeState{VolumeName: "vol-2"}

	if got, ok := s.Load("missing"); ok || got != nil {
		t.Fatalf("Load(missing) = (%v, %v), want (nil, false)", got, ok)
	}

	// Insert new non-nil key and empty key.
	s.Store("k1", v1)
	if s.Size() != 1 {
		t.Fatalf("Size() = %d, want 1", s.Size())
	}
	if got, ok := s.Load("k1"); !ok || got != v1 {
		t.Fatalf("Load(k1) = (%v, %v), want (%v, true)", got, ok, v1)
	}

	s.Store("", v1)
	if s.Size() != 2 {
		t.Fatalf("Size() after empty key insert = %d, want 2", s.Size())
	}
	if got, ok := s.Load(""); !ok || got != v1 {
		t.Fatalf("Load(\"\") = (%v, %v), want (%v, true)", got, ok, v1)
	}

	// Insert nil value on new key.
	s.Store("nil-key", nil)
	if s.Size() != 3 {
		t.Fatalf("Size() after nil insert = %d, want 3", s.Size())
	}
	if got, ok := s.Load("nil-key"); !ok || got != nil {
		t.Fatalf("Load(nil-key) = (%v, %v), want (nil, true)", got, ok)
	}

	// Overwrite non-nil -> non-nil, nil -> non-nil, non-nil -> nil.
	s.Store("k1", v2)
	if s.Size() != 3 {
		t.Fatalf("Size() after overwrite = %d, want 3", s.Size())
	}
	if got, ok := s.Load("k1"); !ok || got != v2 {
		t.Fatalf("Load(k1) after overwrite = (%v, %v), want (%v, true)", got, ok, v2)
	}

	s.Store("nil-key", v1)
	if s.Size() != 3 {
		t.Fatalf("Size() after nil->non-nil overwrite = %d, want 3", s.Size())
	}
	if got, ok := s.Load("nil-key"); !ok || got != v1 {
		t.Fatalf("Load(nil-key) after nil->non-nil = (%v, %v), want (%v, true)", got, ok, v1)
	}

	s.Store("k1", nil)
	if s.Size() != 3 {
		t.Fatalf("Size() after non-nil->nil overwrite = %d, want 3", s.Size())
	}
	if got, ok := s.Load("k1"); !ok || got != nil {
		t.Fatalf("Load(k1) after non-nil->nil = (%v, %v), want (nil, true)", got, ok)
	}
}

// AC-2: Delete (present, missing, nil, idempotency).
func TestVolumeStateStoreDelete(t *testing.T) {
	s := NewVolumeStateStore()

	// Deleting missing key on empty store is a no-op and never negative.
	s.Delete("missing")
	if s.Size() != 0 {
		t.Fatalf("Size() after deleting missing key on empty store = %d, want 0", s.Size())
	}

	s.Store("present", &VolumeState{VolumeName: "p"})
	s.Store("nil-entry", nil)
	s.Store("", &VolumeState{VolumeName: "empty"})
	if s.Size() != 3 {
		t.Fatalf("Size() setup = %d, want 3", s.Size())
	}

	// Deleting missing key on populated store is a no-op.
	s.Delete("other")
	if s.Size() != 3 {
		t.Fatalf("Size() after deleting missing key = %d, want 3", s.Size())
	}

	// Delete present key and repeat delete (idempotency).
	s.Delete("present")
	if s.Size() != 2 {
		t.Fatalf("Size() after delete present = %d, want 2", s.Size())
	}
	if got, ok := s.Load("present"); ok || got != nil {
		t.Fatalf("Load(present) after delete = (%v, %v), want (nil, false)", got, ok)
	}
	s.Delete("present")
	if s.Size() != 2 {
		t.Fatalf("Size() after repeated delete = %d, want 2", s.Size())
	}

	// Delete nil-valued entry and empty key.
	s.Delete("nil-entry")
	if s.Size() != 1 {
		t.Fatalf("Size() after delete nil-entry = %d, want 1", s.Size())
	}
	if got, ok := s.Load("nil-entry"); ok || got != nil {
		t.Fatalf("Load(nil-entry) after delete = (%v, %v), want (nil, false)", got, ok)
	}

	s.Delete("")
	if s.Size() != 0 {
		t.Fatalf("Size() after delete empty key = %d, want 0", s.Size())
	}
	if got, ok := s.Load(""); ok || got != nil {
		t.Fatalf("Load(\"\") after delete = (%v, %v), want (nil, false)", got, ok)
	}
}

// AC-3: LoadOrStore (insert vs. existing, including nil).
func TestVolumeStateStoreLoadOrStore(t *testing.T) {
	s := NewVolumeStateStore()
	v1 := &VolumeState{VolumeName: "v1"}
	v2 := &VolumeState{VolumeName: "v2"}

	// Missing key with non-nil value.
	actual, loaded := s.LoadOrStore("k1", v1)
	if loaded || actual != v1 || s.Size() != 1 {
		t.Fatalf("LoadOrStore(k1, v1) = (%v, %v), size=%d; want (%v, false), size=1", actual, loaded, s.Size(), v1)
	}

	// Existing non-nil entry preserves existing value and size.
	actual, loaded = s.LoadOrStore("k1", v2)
	if !loaded || actual != v1 || s.Size() != 1 {
		t.Fatalf("LoadOrStore(k1, v2) = (%v, %v), size=%d; want (%v, true), size=1", actual, loaded, s.Size(), v1)
	}

	// Missing key with nil value inserts nil and increments Size().
	actual, loaded = s.LoadOrStore("nil-key", nil)
	if loaded || actual != nil || s.Size() != 2 {
		t.Fatalf("LoadOrStore(nil-key, nil) = (%v, %v), size=%d; want (nil, false), size=2", actual, loaded, s.Size())
	}

	// Existing nil entry preserves nil and leaves Size() unchanged.
	actual, loaded = s.LoadOrStore("nil-key", v2)
	if !loaded || actual != nil || s.Size() != 2 {
		t.Fatalf("LoadOrStore(nil-key, v2) = (%v, %v), size=%d; want (nil, true), size=2", actual, loaded, s.Size())
	}
	if got, ok := s.Load("nil-key"); !ok || got != nil {
		t.Fatalf("Load(nil-key) = (%v, %v), want (nil, true)", got, ok)
	}

	// Empty key works identically.
	actual, loaded = s.LoadOrStore("", v1)
	if loaded || actual != v1 || s.Size() != 3 {
		t.Fatalf("LoadOrStore(\"\", v1) = (%v, %v), size=%d; want (%v, false), size=3", actual, loaded, s.Size(), v1)
	}
}

// AC-4: Zero-value safety across all first-call method orders.
func TestVolumeStateStoreZeroValue(t *testing.T) {
	v := &VolumeState{VolumeName: "zero-check"}
	methods := []struct {
		name string
		run  func(*VolumeStateStore) (*VolumeState, bool, int32)
	}{
		{
			name: "Size",
			run: func(s *VolumeStateStore) (*VolumeState, bool, int32) {
				return nil, false, s.Size()
			},
		},
		{
			name: "Load",
			run: func(s *VolumeStateStore) (*VolumeState, bool, int32) {
				got, ok := s.Load("k")
				return got, ok, s.Size()
			},
		},
		{
			name: "Store",
			run: func(s *VolumeStateStore) (*VolumeState, bool, int32) {
				s.Store("k", v)
				got, ok := s.Load("k")
				return got, ok, s.Size()
			},
		},
		{
			name: "LoadOrStore",
			run: func(s *VolumeStateStore) (*VolumeState, bool, int32) {
				got, loaded := s.LoadOrStore("k", v)
				return got, loaded, s.Size()
			},
		},
		{
			name: "Delete",
			run: func(s *VolumeStateStore) (*VolumeState, bool, int32) {
				s.Delete("k")
				got, ok := s.Load("k")
				return got, ok, s.Size()
			},
		},
	}

	for _, tc := range methods {
		t.Run(tc.name, func(t *testing.T) {
			var zero VolumeStateStore
			init := NewVolumeStateStore()

			zVal, zBool, zSize := tc.run(&zero)
			iVal, iBool, iSize := tc.run(init)
			if zVal != iVal || zBool != iBool || zSize != iSize {
				t.Fatalf("%s first: zero=(%v, %v, %d), init=(%v, %v, %d)",
					tc.name, zVal, zBool, zSize, iVal, iBool, iSize)
			}
		})
	}
}

// AC-5: Concurrent -race safety, non-negative Size() observations, and exact quiescent count.
func TestVolumeStateStoreConcurrent(t *testing.T) {
	keys := []string{"", "vol-0", "vol-1", "vol-2", "vol-3", "vol-4", "vol-5", "vol-6", "vol-7"}
	s := NewVolumeStateStore()

	const (
		writers    = 8
		readers    = 4
		iterations = 500
	)

	var wg sync.WaitGroup
	done := make(chan struct{})

	for r := range readers {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for {
				select {
				case <-done:
					return
				default:
					if got := s.Size(); got < 0 {
						t.Errorf("reader %d observed negative Size() = %d", id, got)
					}
					_, _ = s.Load(keys[id%len(keys)])
				}
			}
		}(r)
	}

	var writerWG sync.WaitGroup
	for w := range writers {
		writerWG.Add(1)
		go func(id int) {
			defer writerWG.Done()
			state := &VolumeState{VolumeName: keys[id%len(keys)]}
			for i := range iterations {
				k := keys[(id+i)%len(keys)]
				switch (id + i) % 5 {
				case 0:
					s.Store(k, state)
				case 1:
					s.Store(k, nil)
				case 2:
					_, _ = s.LoadOrStore(k, state)
				case 3:
					_, _ = s.LoadOrStore(k, nil)
				case 4:
					s.Delete(k)
				}
				if got := s.Size(); got < 0 {
					t.Errorf("writer %d observed negative Size() = %d", id, got)
				}
			}
		}(w)
	}

	writerWG.Wait()
	close(done)
	wg.Wait()

	var present int32
	for _, k := range keys {
		if _, ok := s.Load(k); ok {
			present++
		}
	}
	if got := s.Size(); got != present {
		t.Fatalf("quiescent Size() = %d, want exact present key count %d", got, present)
	}
}
