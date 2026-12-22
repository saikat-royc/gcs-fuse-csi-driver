/*
Copyright 2018 The Kubernetes Authors.
Copyright 2022 Google LLC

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
	"context"
	"sync"
)

// VolumeStateStore provides a thread-safe map for storing volume states.
type VolumeStateStore struct {
	mu    sync.RWMutex
	store map[string]*VolumeState
}

type VolumeState struct {
	BucketAccessCheckPassed   bool
	BucketLocationType        string
	GCSFuseKernelMonitorState GCSFuseKernelParamsMonitor
	VolumeName                string
	MounterPodUID             string
}

// GCSFuseKernelParamsMonitor holds the state for a goroutine that monitors the GCSFuse kernel parameters file.
type GCSFuseKernelParamsMonitor struct {
	// StartKernelParamsFileMonitorOnce ensures the kernel params file monitor is started only once per volume (target path).
	StartKernelParamsFileMonitorOnce sync.Once
	// CancelFunc holds the cancel function for the kernel params file monitor goroutine which
	// is populated in NodePublishVolume operation and called in NodeUnpublishVolume operation.
	CancelFunc context.CancelFunc
}

// NewVolumeStateStore initializes the volume state store.
func NewVolumeStateStore() *VolumeStateStore {
	return &VolumeStateStore{store: make(map[string]*VolumeState)}
}

// Size returns the number of volume states currently stored.
func (vss *VolumeStateStore) Size() int32 {
	vss.mu.RLock()
	defer vss.mu.RUnlock()
	return int32(len(vss.store))
}

// Store adds or updates a volume state.
func (vss *VolumeStateStore) Store(volumeID string, state *VolumeState) {
	vss.mu.Lock()
	defer vss.mu.Unlock()
	if vss.store == nil {
		vss.store = make(map[string]*VolumeState)
	}
	vss.store[volumeID] = state
}

// Load retrieves the state of a volume.
func (vss *VolumeStateStore) Load(volumeID string) (*VolumeState, bool) {
	vss.mu.RLock()
	defer vss.mu.RUnlock()
	v, ok := vss.store[volumeID]
	return v, ok
}

// LoadOrStore returns the existing value for the key if present.
// Otherwise, it stores and returns the given value.
// The loaded result is true if the value was loaded, false if stored.
func (vss *VolumeStateStore) LoadOrStore(volumeID string, state *VolumeState) (*VolumeState, bool) {
	vss.mu.Lock()
	defer vss.mu.Unlock()
	if vss.store == nil {
		vss.store = make(map[string]*VolumeState)
	}
	if actual, ok := vss.store[volumeID]; ok {
		return actual, true
	}
	vss.store[volumeID] = state
	return state, false
}

// Delete removes a volume from the store.
func (vss *VolumeStateStore) Delete(volumeID string) {
	vss.mu.Lock()
	defer vss.mu.Unlock()
	delete(vss.store, volumeID)
}
