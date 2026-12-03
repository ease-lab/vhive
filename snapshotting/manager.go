// MIT License
//
// Copyright (c) 2023 Georgiy Lebedev, Amory Hoste and vHive team
//
// Permission is hereby granted, free of charge, to any person obtaining a copy
// of this software and associated documentation files (the "Software"), to deal
// in the Software without restriction, including without limitation the rights
// to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
// copies of the Software, and to permit persons to whom the Software is
// furnished to do so, subject to the following conditions:
//
// The above copyright notice and this permission notice shall be included in all
// copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
// IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
// FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
// AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
// LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
// OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
// SOFTWARE.

package snapshotting

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"container/heap"
	"container/list"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/md5"
	"encoding/csv"
	"encoding/gob"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	// "math/rand"

	"github.com/klauspost/compress/zstd"
	"github.com/pkg/errors"

	log "github.com/sirupsen/logrus"

	"github.com/vhive-serverless/vhive/snapshotting/zstdstreams"
	"github.com/vhive-serverless/vhive/storage"
	"golang.org/x/sys/unix"
)

const (
	chunkPrefix     = "_chunks"
	chunkZstdPrefix = "_chunks_zstd_v1"
	wsSharedPrefix  = "ws_shared"
	wsBaseRootfsKey = "base_rootfs"
	chunkAliasFile  = "chunk_aliases.json"
	K               = 3   // TODO: tune
	deleteBatchSize = 150 // TODO: tune
)

const (
	SecurityModeNone = "none"
	// SecurityModeFullDedup uses content-only keys across revisions.
	SecurityModeFullDedup      = "full-dedup"
	SecurityModePartial        = "partial"
	SecurityModeNoImageSharing = "no-image-sharing"
	SecurityModeFull           = "full"
	CompressionCodecNone       = "none"
	CompressionCodecZstd       = "zstd"
	DefaultZstdLevel           = 3
	DefaultZstdFetchers        = zstdstreams.MaxStreams

	SecurityModes = "none, full-dedup, partial, no-image-sharing, full"
)

func NormalizeSecurityMode(mode string) string {
	return strings.ToLower(strings.TrimSpace(mode))
}

func IsValidSecurityMode(mode string) bool {
	switch NormalizeSecurityMode(mode) {
	case SecurityModeNone, SecurityModeFullDedup, SecurityModePartial, SecurityModeNoImageSharing, SecurityModeFull:
		return true
	default:
		return false
	}
}

var imageChunks = map[string]map[[16]byte]bool{}
var rootfsChunks = map[[16]byte]bool{}
var baseSnapChunks = map[[16]byte]bool{}
var EncryptionKey = []byte("vhive-snapshot-enc") // 16 bytes key for AES-128
var wsCacheHTTPServerOnce sync.Once

type WorkingSetContentSource struct {
	Content             []byte
	Index               []byte
	CompressedSizeBytes int64
	IsCompressed        bool
}

type WorkingSetContentSources struct {
	BaseRootfs WorkingSetContentSource
	Image      WorkingSetContentSource
	Private    WorkingSetContentSource
}

// CompressionConfig controls the physical representation only.  Provenance
// hashes and recipes always continue to identify uncompressed bytes.
type CompressionConfig struct {
	WorkingSet bool
	Chunks     bool
	Codec      string
	Level      int
	FrameSize  int64
	Fetchers   int
	WSLayout   string
}

func DefaultCompressionConfig() CompressionConfig {
	return CompressionConfig{
		Codec:    CompressionCodecNone,
		Level:    DefaultZstdLevel,
		Fetchers: DefaultZstdFetchers,
		WSLayout: zstdstreams.Layout,
	}
}

func combineReleaseFuncs(releaseFuncs ...func()) func() {
	filtered := make([]func(), 0, len(releaseFuncs))
	for _, releaseFn := range releaseFuncs {
		if releaseFn != nil {
			filtered = append(filtered, releaseFn)
		}
	}

	if len(filtered) == 0 {
		return func() {}
	}

	return func() {
		for _, releaseFn := range filtered {
			releaseFn()
		}
	}
}

func decompressWorkingSetContentIfNeeded(content []byte) ([]byte, bool, error) {
	if len(content) < 2 || content[0] != 0x1f || content[1] != 0x8b {
		return content, false, nil
	}

	start := time.Now()
	defer func() {
		log.Debugf("Decompression took %v", time.Since(start))
	}()
	reader, err := gzip.NewReader(bytes.NewReader(content))
	if err != nil {
		return nil, true, err
	}

	decoded, readErr := io.ReadAll(reader)
	closeErr := reader.Close()
	if readErr != nil {
		return nil, true, readErr
	}
	if closeErr != nil {
		return nil, true, closeErr
	}

	return decoded, true, nil
}

func (mgr *SnapshotManager) GetCleanChunks() bool {
	return mgr.cleanChunks
}

func (mgr *SnapshotManager) GetChunkSize() uint64 {
	return mgr.chunkSize
}

type ChunkEntry struct {
	hash           string
	accessTimes    []time.Time
	element        *list.Element // used when in coldList
	containingList *list.List    // nil when in hotHeap
	heapIndex      int           // index in hotHeap, -1 when in coldList
}

// HotHeap implements heap.Interface for ChunkEntry items
// Min-heap based on the K-th most recent access time (oldest = highest priority for eviction)
type HotHeap struct {
	entries []*ChunkEntry
	k       int
}

func NewHotHeap(k int) *HotHeap {
	return &HotHeap{
		entries: make([]*ChunkEntry, 0),
		k:       k,
	}
}

func (h *HotHeap) Len() int { return len(h.entries) }

func (h *HotHeap) Less(i, j int) bool {
	// Min-heap: entry with older K-th access time has higher priority (comes first)
	iAccessTimes := h.entries[i].accessTimes
	jAccessTimes := h.entries[j].accessTimes
	iTime := iAccessTimes[len(iAccessTimes)-h.k]
	jTime := jAccessTimes[len(jAccessTimes)-h.k]
	return iTime.Before(jTime)
}

func (h *HotHeap) Swap(i, j int) {
	h.entries[i], h.entries[j] = h.entries[j], h.entries[i]
	h.entries[i].heapIndex = i
	h.entries[j].heapIndex = j
}

func (h *HotHeap) Push(x interface{}) {
	entry := x.(*ChunkEntry)
	entry.heapIndex = len(h.entries)
	h.entries = append(h.entries, entry)
}

func (h *HotHeap) Pop() interface{} {
	old := h.entries
	n := len(old)
	entry := old[n-1]
	old[n-1] = nil // avoid memory leak
	entry.heapIndex = -1
	h.entries = old[0 : n-1]
	return entry
}

// Peek returns the entry with the oldest K-th access time without removing it
func (h *HotHeap) Peek() *ChunkEntry {
	if len(h.entries) == 0 {
		return nil
	}
	return h.entries[0]
}

// Update re-establishes heap ordering after an entry's access times have changed
func (h *HotHeap) Update(entry *ChunkEntry) {
	if entry.heapIndex >= 0 && entry.heapIndex < len(h.entries) {
		heap.Fix(h, entry.heapIndex)
	}
}

// Remove removes a specific entry from the heap
func (h *HotHeap) Remove(entry *ChunkEntry) {
	if entry.heapIndex >= 0 && entry.heapIndex < len(h.entries) {
		heap.Remove(h, entry.heapIndex)
	}
}

type ChunkStats struct {
	Hits  int64
	Calls int64
}

type WorkingSetEntry struct {
	revision       string
	accessTimes    []time.Time
	sizeInChunks   uint64
	element        *list.Element
	containingList *list.List
	heapIndex      int
}

type WorkingSetHotHeap struct {
	entries []*WorkingSetEntry
	k       int
}

func NewWorkingSetHotHeap(k int) *WorkingSetHotHeap {
	return &WorkingSetHotHeap{
		entries: make([]*WorkingSetEntry, 0),
		k:       k,
	}
}

func (h *WorkingSetHotHeap) Len() int { return len(h.entries) }

func (h *WorkingSetHotHeap) Less(i, j int) bool {
	iAccessTimes := h.entries[i].accessTimes
	jAccessTimes := h.entries[j].accessTimes
	iTime := iAccessTimes[len(iAccessTimes)-h.k]
	jTime := jAccessTimes[len(jAccessTimes)-h.k]
	return iTime.Before(jTime)
}

func (h *WorkingSetHotHeap) Swap(i, j int) {
	h.entries[i], h.entries[j] = h.entries[j], h.entries[i]
	h.entries[i].heapIndex = i
	h.entries[j].heapIndex = j
}

func (h *WorkingSetHotHeap) Push(x interface{}) {
	entry := x.(*WorkingSetEntry)
	entry.heapIndex = len(h.entries)
	h.entries = append(h.entries, entry)
}

func (h *WorkingSetHotHeap) Pop() interface{} {
	old := h.entries
	n := len(old)
	entry := old[n-1]
	old[n-1] = nil
	entry.heapIndex = -1
	h.entries = old[0 : n-1]
	return entry
}

func (h *WorkingSetHotHeap) Peek() *WorkingSetEntry {
	if len(h.entries) == 0 {
		return nil
	}
	return h.entries[0]
}

func (h *WorkingSetHotHeap) Update(entry *WorkingSetEntry) {
	if entry.heapIndex >= 0 && entry.heapIndex < len(h.entries) {
		heap.Fix(h, entry.heapIndex)
	}
}

func (h *WorkingSetHotHeap) Remove(entry *WorkingSetEntry) {
	if entry.heapIndex >= 0 && entry.heapIndex < len(h.entries) {
		heap.Remove(h, entry.heapIndex)
	}
}

type WorkingSetRegistry struct {
	deletionLock        sync.RWMutex
	statsLock           sync.Mutex
	deleteLoopScheduled bool

	snpMgr   *SnapshotManager
	K        int
	capacity uint64
	hotHeap  *WorkingSetHotHeap
	coldList *list.List
	items    map[string]*WorkingSetEntry

	totalSizeInChunks uint64
	deleteBatchSize   uint64
}

func NewWorkingSetRegistry(snpMgr *SnapshotManager, K int) *WorkingSetRegistry {
	wr := &WorkingSetRegistry{
		snpMgr:              snpMgr,
		K:                   K,
		capacity:            snpMgr.cacheSize,
		hotHeap:             NewWorkingSetHotHeap(K),
		coldList:            list.New(),
		items:               make(map[string]*WorkingSetEntry),
		totalSizeInChunks:   0,
		deleteBatchSize:     deleteBatchSize,
		deleteLoopScheduled: false,
	}
	heap.Init(wr.hotHeap)
	return wr
}

func (wr *WorkingSetRegistry) AddAccess(revision string) error {
	wr.statsLock.Lock()
	defer wr.statsLock.Unlock()

	now := time.Now()
	sizeInChunks := wr.snpMgr.getWorkingSetSizeInChunks(revision)

	if sizeInChunks == 0 {
		wr.unregisterWorkingSetLocked(revision)
		return nil
	}

	entry, ok := wr.items[revision]
	if !ok {
		entry = &WorkingSetEntry{
			revision:       revision,
			accessTimes:    []time.Time{now},
			sizeInChunks:   sizeInChunks,
			element:        nil,
			containingList: wr.coldList,
			heapIndex:      -1,
		}
		wr.items[revision] = entry
		entry.element = wr.coldList.PushFront(entry)
		wr.totalSizeInChunks += sizeInChunks

		if wr.totalSizeInChunks > wr.capacity+wr.deleteBatchSize && !wr.deleteLoopScheduled {
			wr.deleteLoopScheduled = true
			go wr.correctLength()
		}

		return nil
	}

	if sizeInChunks != entry.sizeInChunks {
		if sizeInChunks > entry.sizeInChunks {
			wr.totalSizeInChunks += sizeInChunks - entry.sizeInChunks
		} else {
			wr.totalSizeInChunks -= entry.sizeInChunks - sizeInChunks
		}
		entry.sizeInChunks = sizeInChunks
	}

	entry.accessTimes = append(entry.accessTimes, now)
	if entry.containingList == wr.coldList {
		if len(entry.accessTimes) == wr.K {
			wr.coldList.Remove(entry.element)
			entry.element = nil
			entry.containingList = nil
			heap.Push(wr.hotHeap, entry)
		} else if len(entry.accessTimes) < wr.K {
			wr.coldList.MoveToFront(entry.element)
		} else {
			return errors.New(fmt.Sprintf("working set for revision %s is on cold list but has K or more accesses", revision))
		}
	} else if entry.heapIndex >= 0 {
		wr.hotHeap.Update(entry)
	}

	if wr.totalSizeInChunks > wr.capacity+wr.deleteBatchSize && !wr.deleteLoopScheduled {
		wr.deleteLoopScheduled = true
		go wr.correctLength()
	}

	return nil
}

func (wr *WorkingSetRegistry) correctLength() {
	wr.deletionLock.Lock()
	defer wr.deletionLock.Unlock()
	wr.statsLock.Lock()
	defer wr.statsLock.Unlock()

	if wr.totalSizeInChunks > wr.capacity+wr.deleteBatchSize {
		for wr.totalSizeInChunks > wr.capacity {
			toRemove, err := wr.getVictimWorkingSet()
			if err != nil {
				log.Errorf("error while getting the victim working set: %v", err)
				break
			}

			if err := wr.unregisterWorkingSetLocked(toRemove); err != nil {
				log.Errorf("error while unregistering working set for revision %s: %v", toRemove, err)
				continue
			}

			if err := wr.snpMgr.removeWorkingSetFiles(toRemove); err != nil {
				log.Errorf("failed to remove working-set files for revision %s: %v", toRemove, err)
			}
		}
	}

	wr.deleteLoopScheduled = false
}

func (wr *WorkingSetRegistry) getVictimWorkingSet() (string, error) {
	if len(wr.items) == 0 {
		return "", errors.New("working-set registry is empty")
	}

	var hotLRU, coldLRU *WorkingSetEntry
	if wr.hotHeap.Len() > 0 {
		hotLRU = wr.hotHeap.Peek()
	}
	if wr.coldList.Len() > 0 {
		coldLRU = wr.coldList.Back().Value.(*WorkingSetEntry)
	}

	if hotLRU == nil && coldLRU == nil {
		return "", errors.New("working-set registry has no removable entry")
	}

	if hotLRU == nil {
		return coldLRU.revision, nil
	}
	if coldLRU == nil {
		return hotLRU.revision, nil
	}

	hotScore := int(time.Since(hotLRU.accessTimes[len(hotLRU.accessTimes)-1]).Milliseconds()) / wr.K
	coldScore := int(time.Since(coldLRU.accessTimes[len(coldLRU.accessTimes)-1]).Milliseconds()) / len(coldLRU.accessTimes)
	if hotScore < coldScore {
		return coldLRU.revision, nil
	}

	return hotLRU.revision, nil
}

func (wr *WorkingSetRegistry) unregisterWorkingSetLocked(revision string) error {
	entry, ok := wr.items[revision]
	if !ok {
		return errors.New(fmt.Sprintf("working set for revision %s not in registry", revision))
	}

	if entry.containingList != nil {
		if entry.containingList.Remove(entry.element) == nil {
			return errors.New(fmt.Sprintf("working set for revision %s missing from cold list", revision))
		}
	} else if entry.heapIndex >= 0 {
		wr.hotHeap.Remove(entry)
	} else {
		return errors.New(fmt.Sprintf("working set for revision %s not in any container", revision))
	}

	if wr.totalSizeInChunks >= entry.sizeInChunks {
		wr.totalSizeInChunks -= entry.sizeInChunks
	} else {
		wr.totalSizeInChunks = 0
	}

	delete(wr.items, revision)
	log.Debugf("Unregistered working set for revision %s, size in chunks was %d. Total size in chunks is now %d", revision, entry.sizeInChunks, wr.totalSizeInChunks)
	return nil
}

func (wr *WorkingSetRegistry) UnregisterWorkingSet(revision string) {
	wr.statsLock.Lock()
	defer wr.statsLock.Unlock()
	_ = wr.unregisterWorkingSetLocked(revision)
}

func (wr *WorkingSetRegistry) GetTotalSizeInChunks() uint64 {
	wr.statsLock.Lock()
	defer wr.statsLock.Unlock()
	return wr.totalSizeInChunks
}

type ChunkRegistry struct {
	statsLock           sync.Mutex // protects hotList and coldList and other "stats": only one goroutine can AddAccess at the same time
	chunkLocks          sync.Map   // protects individual chunks. only one thread can access or change chunk files at the same time
	deleteLoopScheduled bool

	snpMgr   *SnapshotManager
	K        int
	capacity uint64
	hotHeap  *HotHeap // min-heap ordered by K-th most recent access time
	coldList *list.List
	items    sync.Map
	stats    sync.Map

	accessHistory []string
	historyLock   sync.Mutex

	deleteBatchSize uint64 // Threshold for evictor to start deleting chunks
}

func NewChunkRegistry(snpMgr *SnapshotManager, K int) *ChunkRegistry {
	cr := &ChunkRegistry{
		snpMgr:              snpMgr,
		K:                   K,
		capacity:            snpMgr.cacheSize,
		hotHeap:             NewHotHeap(K),
		coldList:            list.New(),
		deleteBatchSize:     deleteBatchSize,
		deleteLoopScheduled: false,
	}
	heap.Init(cr.hotHeap)
	return cr
}

// should only be called while holding the chunk's lock, otherwise might return true while chunk is being deleted
func (cr *ChunkRegistry) ChunkExists(hash string) bool {
	_, ok := cr.items.Load(hash)

	cr.historyLock.Lock()
	cr.accessHistory = append(cr.accessHistory, fmt.Sprintf("%v + %s", time.Now(), hash))
	cr.historyLock.Unlock()

	actualIface, _ := cr.stats.LoadOrStore(hash, &ChunkStats{})
	stats := actualIface.(*ChunkStats)
	atomic.AddInt64(&stats.Calls, 1)
	if ok {
		atomic.AddInt64(&stats.Hits, 1)
	}

	return ok
}

func (cr *ChunkRegistry) GetAccessHistory() []string {
	cr.historyLock.Lock()
	historyCopy := make([]string, len(cr.accessHistory))
	copy(historyCopy, cr.accessHistory)
	cr.historyLock.Unlock()
	return historyCopy
}

func (cr *ChunkRegistry) GetHitStats() map[string]ChunkStats {
	allStats := make(map[string]ChunkStats)

	cr.stats.Range(func(key, value interface{}) bool {
		hash := key.(string)
		statsPtr := value.(*ChunkStats)

		// Read the atomic values safely
		currentStats := ChunkStats{
			Calls: atomic.LoadInt64(&statsPtr.Calls),
			Hits:  atomic.LoadInt64(&statsPtr.Hits),
		}
		allStats[hash] = currentStats
		return true
	})

	return allStats
}

// Assumes caller holds hash's per-chunk lock.
func (cr *ChunkRegistry) AddAccess(hash string) error {
	cr.statsLock.Lock() // makes accesses to coldList and hotHeap and stats operations concurrency-safe
	defer cr.statsLock.Unlock()

	now := time.Now()

	entryIface, ok := cr.items.Load(hash)
	if !ok { // means the chunk is new
		entry := &ChunkEntry{
			hash:        hash,
			accessTimes: []time.Time{now},

			element:        nil,
			containingList: cr.coldList,
			heapIndex:      -1,
		}
		cr.items.Store(hash, entry)
		entry.element = cr.coldList.PushFront(entry)

		if cr.GetLength() > cr.capacity+cr.deleteBatchSize {
			if !cr.deleteLoopScheduled {
				cr.deleteLoopScheduled = true
				go cr.correctLength()
			}
		}

		return nil
	}

	entry := entryIface.(*ChunkEntry)
	entry.accessTimes = append(entry.accessTimes, now)

	if entry.containingList == cr.coldList {
		// Entry is in cold list
		if len(entry.accessTimes) == cr.K {
			// Promote to hot heap
			cr.coldList.Remove(entry.element)
			entry.element = nil
			entry.containingList = nil
			heap.Push(cr.hotHeap, entry)
		} else if len(entry.accessTimes) < cr.K {
			cr.coldList.MoveToFront(entry.element)
		} else {
			return errors.New(fmt.Sprintf("chunk %s is on cold list but has K or more accesses!", hash))
		}
	} else if entry.heapIndex >= 0 {
		// Entry is in hot heap, update its position after access time change
		cr.hotHeap.Update(entry)
	}
	return nil
}

// deletes extra chunk. assumes no lock.
func (cr *ChunkRegistry) correctLength() {
	start := time.Now()
	var lockDuration time.Duration

	cr.statsLock.Lock()
	firstLength := cr.GetLength()
	if firstLength <= cr.capacity+cr.deleteBatchSize {
		cr.deleteLoopScheduled = false
		cr.statsLock.Unlock()
		log.Debugf("deletionLoop short-circuited (firstLength was %d). Waited %v for locks. returning in %v", firstLength, lockDuration, time.Since(start))
		return
	}
	cr.statsLock.Unlock()

	count := 0
	for {
		cr.statsLock.Lock()
		if cr.GetLength() <= cr.capacity {
			cr.deleteLoopScheduled = false
			cr.statsLock.Unlock()
			break
		}
		toRemove, err := cr.getVictimChunk()
		cr.statsLock.Unlock()
		if err != nil {
			log.Errorf("error while getting the victim chunk")
			cr.statsLock.Lock()
			cr.deleteLoopScheduled = false
			cr.statsLock.Unlock()
			break
		}

		lockI, _ := cr.chunkLocks.LoadOrStore(toRemove, &sync.Mutex{})
		lock := lockI.(*sync.Mutex)
		lockStart := time.Now()
		lock.Lock()
		lockDuration += time.Since(lockStart)

		cr.statsLock.Lock()
		if _, ok := cr.items.Load(toRemove); !ok {
			cr.statsLock.Unlock()
			lock.Unlock()
			continue
		}
		if err := cr.UnregisterChunk(toRemove); err != nil {
			cr.statsLock.Unlock()
			log.Errorf("error while unregistering chunk %s: %v", toRemove, err)
			lock.Unlock()
			continue
		}
		cr.statsLock.Unlock()

		cr.historyLock.Lock()
		cr.accessHistory = append(cr.accessHistory, fmt.Sprintf("%v - %s", time.Now(), toRemove))
		cr.historyLock.Unlock()

		if err := cr.snpMgr.removeChunkFile(toRemove); err != nil {
			log.Errorf("failed to remove chunk: %s, err: %v", toRemove, err)
			lock.Unlock()
			continue
		}

		count += 1
		lock.Unlock()
	}

	log.Debugf("deletionLoop ran (firstLength was %d). deleted %d chunks and took %v. Waited %v for locks", firstLength, count, time.Since(start), lockDuration)
}

// assumes statsLock is held
func (cr *ChunkRegistry) getVictimChunk() (string, error) {
	// total := cr.GetLength()
	// selected := rand.Intn(total)
	// head := cr.coldList.Front()
	// for selected > 0 {
	// 	head = head.Next()
	// 	if head == nil {
	// 		head = cr.hotHeap.Peek()
	// 	}
	// 	selected -= 1
	// }
	// return head.Value.(*ChunkEntry).hash, nil

	var hotLRU, coldLRU *ChunkEntry = nil, nil

	// O(1) access to LRU entry in hot heap
	if cr.hotHeap.Len() > 0 {
		hotLRU = cr.hotHeap.Peek()
	}
	if cr.coldList.Len() > 0 {
		coldLRU = cr.coldList.Back().Value.(*ChunkEntry)
	}

	to_remove := ""
	if hotLRU == nil {
		to_remove = coldLRU.hash
	} else if coldLRU == nil {
		to_remove = hotLRU.hash
	} else {
		if int(time.Since(hotLRU.accessTimes[len(hotLRU.accessTimes)-1]).Milliseconds())/cr.K < int(time.Since(coldLRU.accessTimes[len(coldLRU.accessTimes)-1]).Milliseconds())/len(coldLRU.accessTimes) {
			to_remove = coldLRU.hash
		} else {
			to_remove = hotLRU.hash
		}
	}

	return to_remove, nil
}

// assumes caller holds lock for hash and statsLock; does NOT remove chunk from disk
func (cr *ChunkRegistry) UnregisterChunk(hash string) error {
	entryIface, ok := cr.items.Load(hash)
	if ok {
		entry := entryIface.(*ChunkEntry)
		if entry.containingList != nil {
			// Entry is in cold list
			if entry.containingList.Remove(entry.element) == nil {
				return errors.New(fmt.Sprintf("UnregisterChunk: chunk to delete (%s) not in coldList against expectation", hash))
			}
		} else if entry.heapIndex >= 0 {
			// Entry is in hot heap
			cr.hotHeap.Remove(entry)
		} else {
			return errors.New(fmt.Sprintf("UnregisterChunk: chunk (%s) not in any container", hash))
		}
		cr.items.Delete(hash)
		return nil
	} else {
		return errors.New(fmt.Sprintf("UnregisterChunk: chunk to delete (%s) not in registry", hash))
	}
}

// assumes statsLock is held
func (cr *ChunkRegistry) GetLength() uint64 {
	return uint64(cr.coldList.Len() + cr.hotHeap.Len())
}

// SnapshotManager manages snapshots stored on the node.
type SnapshotManager struct {
	sync.Mutex
	// Stored snapshots (identified by the function instance revision, which is provided by the `K_REVISION` environment
	// variable of knative).
	snapshots        map[string]*Snapshot
	baseFolder       string
	chunking         bool
	chunkRegistry    *ChunkRegistry
	wsRegistry       *WorkingSetRegistry
	lazy             bool
	wsPulling        bool
	optimizeWS       bool
	wsRecording      bool
	chunkSize        uint64
	cacheSize        uint64
	securityMode     string
	threads          int
	encryption       bool
	cleanChunks      bool
	compression      CompressionConfig
	wsBaseCache      *WorkingSetContentSource
	wsImageCache     sync.Map // image name -> *WorkingSetContentSource
	wsWarnOnce       sync.Once
	wsPersistLock    sync.Map // image name -> *sync.Mutex
	chunkEncoderPool sync.Pool
	chunkDecoderPool sync.Pool
	conversionLocks  [256]sync.Mutex
	wsStreamEpoch    sync.Map // revision -> *atomic.Uint64; invalidates asynchronous cache publications
	wsStreamPublish  sync.Map // revision -> *sync.Mutex; serializes final cache publication
	wsStreamWrites   sync.WaitGroup
	wsStreamPending  atomic.Int64

	// Used to store remote snapshots
	storage storage.ObjectStorage
	initWg  sync.WaitGroup

	chunkAliasMu      sync.RWMutex
	chunkAliases      map[string]string
	chunkAliasesDirty bool
}

func readTarChunkHashes(tarFilePath string, chunkSize uint64) (map[[16]byte]bool, error) {
	file, err := os.Open(tarFilePath)
	if err != nil {
		log.Errorf("failed to open image file %s: %v", tarFilePath, err)
		return nil, err
	}
	defer file.Close()

	tr := tar.NewReader(file)
	chunks := make(map[[16]byte]bool)
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			break // End of tar archive
		}
		if err != nil {
			log.Errorf("error reading tar header for image %s: %v", tarFilePath, err)
			break
		}
		if hdr.Typeflag != tar.TypeReg {
			continue // Skip non-regular files
		}

		// Read the file content in chunks of chunkSize
		buffer := make([]byte, chunkSize)
		for {
			n, err := io.ReadFull(tr, buffer)
			if err != nil && err != io.EOF && err != io.ErrUnexpectedEOF {
				log.Errorf("error reading file %s in tar %s: %v", hdr.Name, tarFilePath, err)
				break
			}
			if n == 0 {
				break
			}
			for i := n; i < len(buffer); i++ {
				buffer[i] = 0
			}

			hash := md5.Sum(buffer)
			chunks[hash] = true
		}
	}
	return chunks, nil
}

func NewSnapshotManager(baseFolder string, store storage.ObjectStorage, chunking, skipCleanup, lazy, wsPulling, optimizeWS, wsRecording bool,
	chunkSize uint64, cacheSize uint64, securityMode string, threads int, encryption, cleanChunks bool, cacheHTTPAddress ...string) *SnapshotManager {
	manager := &SnapshotManager{
		snapshots:     make(map[string]*Snapshot),
		baseFolder:    baseFolder,
		chunking:      chunking,
		chunkRegistry: nil, // TODO: tune params
		chunkSize:     chunkSize,
		storage:       store,
		wsPulling:     wsPulling,
		optimizeWS:    optimizeWS,
		wsRecording:   wsRecording,
		lazy:          lazy,
		cacheSize:     cacheSize,
		securityMode:  NormalizeSecurityMode(securityMode),
		threads:       threads,
		encryption:    encryption,
		cleanChunks:   cleanChunks,
		chunkAliases:  make(map[string]string),
		compression:   DefaultCompressionConfig(),
	}
	manager.chunkRegistry = NewChunkRegistry(manager, K)
	manager.wsRegistry = NewWorkingSetRegistry(manager, K)

	// Clean & init basefolder unless skipping is requested
	if !skipCleanup {
		_ = os.RemoveAll(manager.baseFolder)
	}
	_ = os.MkdirAll(manager.baseFolder, os.ModePerm)
	if chunking {
		_ = os.MkdirAll(filepath.Join(manager.baseFolder, manager.activeChunkPrefix()), os.ModePerm)
	}
	if skipCleanup {
		_ = manager.RecoverSnapshots()
	}

	if err := manager.RefreshChunkAliasMapFromRemote(); err != nil {
		log.Warnf("failed to refresh remote chunk alias map: %v", err)
	}

	cacheEndpoint := ":8081"
	if len(cacheHTTPAddress) > 0 {
		cacheEndpoint = cacheHTTPAddress[0]
	}
	if cacheEndpoint != "" {
		manager.startWorkingSetCacheServer(cacheEndpoint)
	}

	manager.initWg.Add(1)
	go func() {
		defer manager.initWg.Done()
		if !chunking || !manager.usesProvenanceClassification() {
			return
		}

		imagesDir := filepath.Join(baseFolder, "..", "images")
		entries, err := os.ReadDir(imagesDir)
		if err != nil {
			log.Errorf("failed to read images directory: %v", err)
			return
		}
		for _, entry := range entries {
			if entry.IsDir() {
				image := entry.Name()
				imageChunks[image], _ = readTarChunkHashes(filepath.Join(imagesDir, image, "container.tar"), chunkSize)
				log.Debugf("Found image directory: %s", image)
			}
		}
		log.Infof("Loaded chunk hashes for %d images", len(imageChunks))

		rootfsChunks, _ = readTarChunkHashes(filepath.Join(imagesDir, "rootfs.tar"), chunkSize)
		log.Infof("Loaded rootfs chunk hashes, total %d chunks", len(rootfsChunks))
	}()

	return manager
}

// ConfigureCompression must be called before snapshots are processed.  The
// default keeps the historical raw layout untouched.
func (mgr *SnapshotManager) ConfigureCompression(config CompressionConfig) error {
	config.Codec = strings.ToLower(strings.TrimSpace(config.Codec))
	if !config.WorkingSet && !config.Chunks {
		config.Codec = CompressionCodecNone
	}
	if config.Codec == "" {
		config.Codec = CompressionCodecNone
	}
	if config.Codec != CompressionCodecNone && config.Codec != CompressionCodecZstd {
		return fmt.Errorf("unsupported compression codec %q", config.Codec)
	}
	if (config.WorkingSet || config.Chunks) && config.Codec != CompressionCodecZstd {
		return fmt.Errorf("enabled compression requires codec %q", CompressionCodecZstd)
	}
	if config.WorkingSet {
		if !mgr.optimizeWS || mgr.chunkSize != 4096 {
			return fmt.Errorf("compressed working sets require coalescing and 4096-byte chunks")
		}
		if config.WSLayout == "" {
			config.WSLayout = zstdstreams.Layout
		}
		if config.Fetchers == 0 {
			config.Fetchers = DefaultZstdFetchers
		}
		if config.WSLayout != zstdstreams.Layout || config.Fetchers != zstdstreams.MaxStreams || config.FrameSize != 0 {
			return fmt.Errorf("compressed WS requires layout=%s, fetchers=8 and no frame-size parameter", zstdstreams.Layout)
		}
	}
	if config.Chunks && !mgr.chunking {
		return fmt.Errorf("chunk compression requires chunking")
	}
	if (config.WorkingSet || config.Chunks) && mgr.encryption {
		return fmt.Errorf("zstd compression with snapshot encryption is not implemented")
	}
	if config.Chunks {
		encoder, err := zstd.NewWriter(nil,
			zstd.WithEncoderLevel(zstd.EncoderLevelFromZstd(config.Level)),
			zstd.WithEncoderCRC(true),
			zstd.WithEncoderConcurrency(1),
		)
		if err != nil {
			return fmt.Errorf("invalid zstd chunk encoder configuration: %w", err)
		}
		encoder.Close()
	}
	mgr.compression = config
	mgr.chunkEncoderPool = sync.Pool{}
	mgr.chunkDecoderPool = sync.Pool{}
	if mgr.chunking {
		if err := os.MkdirAll(filepath.Join(mgr.baseFolder, mgr.activeChunkPrefix()), os.ModePerm); err != nil {
			return fmt.Errorf("create active chunk cache directory: %w", err)
		}
		if config.Chunks {
			mgr.chunkRegistry = NewChunkRegistry(mgr, K)
			if err := mgr.recoverChunkCache(); err != nil {
				return fmt.Errorf("recover compressed chunk cache: %w", err)
			}
		}
	}
	return nil
}

func (mgr *SnapshotManager) compressedChunkPrefix() string {
	return fmt.Sprintf("%s_l%d", chunkZstdPrefix, mgr.compression.Level)
}

func (mgr *SnapshotManager) activeChunkPrefix() string {
	if mgr.compression.Chunks {
		return mgr.compressedChunkPrefix()
	}
	return chunkPrefix
}

func isChunkNamespace(name string) bool {
	return name == chunkPrefix || strings.HasPrefix(name, chunkZstdPrefix+"_")
}

func (mgr *SnapshotManager) encodeChunkRepresentation(raw []byte) ([]byte, error) {
	if !mgr.compression.Chunks {
		return raw, nil
	}
	var encoder *zstd.Encoder
	if pooled := mgr.chunkEncoderPool.Get(); pooled != nil {
		encoder = pooled.(*zstd.Encoder)
	} else {
		var err error
		encoder, err = zstd.NewWriter(nil,
			zstd.WithEncoderLevel(zstd.EncoderLevelFromZstd(mgr.compression.Level)),
			zstd.WithEncoderCRC(true),
			zstd.WithEncoderConcurrency(1),
		)
		if err != nil {
			return nil, fmt.Errorf("create zstd chunk encoder: %w", err)
		}
	}
	defer mgr.chunkEncoderPool.Put(encoder)
	return encoder.EncodeAll(raw, nil), nil
}

func (mgr *SnapshotManager) decodeChunkRepresentation(stored []byte) ([]byte, error) {
	if !mgr.compression.Chunks {
		return stored, nil
	}
	var decoder *zstd.Decoder
	if pooled := mgr.chunkDecoderPool.Get(); pooled != nil {
		decoder = pooled.(*zstd.Decoder)
	} else {
		var err error
		decoder, err = zstd.NewReader(nil, zstd.WithDecoderConcurrency(1))
		if err != nil {
			return nil, fmt.Errorf("create zstd chunk decoder: %w", err)
		}
	}
	defer mgr.chunkDecoderPool.Put(decoder)
	raw, err := decoder.DecodeAll(stored, nil)
	if err != nil {
		return nil, fmt.Errorf("decode zstd chunk: %w", err)
	}
	if len(raw) == 0 || uint64(len(raw)) > mgr.chunkSize {
		return nil, fmt.Errorf("decoded zstd chunk size %d is outside (0,%d]", len(raw), mgr.chunkSize)
	}
	return raw, nil
}

func workingSetZstdPayloadPath(rawPath string) string {
	return rawPath + zstdstreams.PayloadSuffix
}

func workingSetZstdManifestPath(rawPath string) string {
	return rawPath + zstdstreams.ManifestSuffix
}

func (mgr *SnapshotManager) startWorkingSetCacheServer(endpoint string) {
	wsCacheHTTPServerOnce.Do(func() {
		mux := http.NewServeMux()
		mux.HandleFunc("/cached-working-sets", func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodGet {
				w.WriteHeader(http.StatusMethodNotAllowed)
				return
			}

			revisions, err := mgr.ListCachedWorkingSetRevisions()
			if err != nil {
				log.WithError(err).Error("failed to list cached working-set revisions")
				http.Error(w, "failed to list cached working-set revisions", http.StatusInternalServerError)
				return
			}

			w.Header().Set("Content-Type", "application/json")
			if encodeErr := json.NewEncoder(w).Encode(revisions); encodeErr != nil {
				log.WithError(encodeErr).Error("failed to encode cached working-set revisions")
			}
		})

		go func() {
			if err := http.ListenAndServe(endpoint, mux); err != nil {
				log.WithError(err).Warn("working-set cache HTTP server stopped")
			}
		}()
	})
}

func (mgr *SnapshotManager) ListCachedWorkingSetRevisions() ([]string, error) {
	entries, err := os.ReadDir(mgr.baseFolder)
	if err != nil {
		return nil, err
	}

	revisions := make([]string, 0, len(entries))
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}

		revision := entry.Name()
		if isChunkNamespace(revision) || revision == wsSharedPrefix {
			continue
		}

		revisionDir := filepath.Join(mgr.baseFolder, revision)
		if hasCachedWorkingSetOnDisk(revisionDir) {
			revisions = append(revisions, revision)
		}
	}

	sort.Strings(revisions)
	return revisions, nil
}

func hasCachedWorkingSetOnDisk(revisionDir string) bool {
	for _, file := range workingSetCacheFileNames() {
		if !hasCommittedStreamCompanion(revisionDir, file) {
			continue
		}
		path := filepath.Join(revisionDir, file)
		if stat, err := os.Stat(path); err == nil && stat.Size() > 0 {
			return true
		}
	}

	return false
}

func (mgr *SnapshotManager) WaitForInit() {
	mgr.initWg.Wait()
}

func (mgr *SnapshotManager) PrepareBaseSnapshotChunks() {
	if len(baseSnapChunks) > 0 {
		return
	}
	if !mgr.chunking {
		return
	}

	baseSnapChunks = make(map[[16]byte]bool)
	baseSnap, err := os.Open(mgr.snapshots["base"].GetRecipeFilePath())
	if err != nil {
		if base, ok := mgr.snapshots["base"]; ok {
			_ = mgr.uploadMemFile(base)
		}
		log.Errorf("failed to open base snapshot recipe file: %v", err)
		return
	}
	defer baseSnap.Close()
	buffer := make([]byte, 16)
	for {
		n, err := baseSnap.Read(buffer)
		if err == io.EOF {
			break
		}
		if err != nil {
			log.Errorf("error reading base snapshot recipe: %v", err)
			return
		}
		if n != 16 {
			log.Errorf("incomplete hash in base snapshot recipe")
			return
		}
		var hash [16]byte
		copy(hash[:], buffer)
		baseSnapChunks[hash] = true
	}

	log.Debugf("Base snapshot chunk hashes updated, total %d chunks", len(baseSnapChunks))
}

func (mgr *SnapshotManager) WriteHitStatsToCSV(filePath string) error {
	statsMap := mgr.chunkRegistry.GetHitStats()

	file, err := os.Create(filePath)
	if err != nil {
		return fmt.Errorf("failed to create CSV file %s: %w", filePath, err)
	}
	defer file.Close()

	writer := csv.NewWriter(file)
	defer writer.Flush()

	header := []string{"ChunkHash", "Calls", "Hits", "HitRate"}
	if err := writer.Write(header); err != nil {
		return fmt.Errorf("failed to write CSV header: %w", err)
	}

	for hash, stats := range statsMap {
		var hitRate float64
		if stats.Calls > 0 {
			hitRate = float64(stats.Hits) / float64(stats.Calls)
		} else {
			hitRate = 0.0
		}

		record := []string{
			hash,
			strconv.FormatInt(stats.Calls, 10),
			strconv.FormatInt(stats.Hits, 10),
			fmt.Sprintf("%.4f", hitRate),
		}

		if err := writer.Write(record); err != nil {
			return fmt.Errorf("failed to write record for hash %s: %w", hash, err)
		}
	}

	return nil
}

func (mgr *SnapshotManager) WriteAccessHistoryToTextFile(filePath string) error {
	accessList := mgr.chunkRegistry.GetAccessHistory()

	file, err := os.Create(filePath)
	if err != nil {
		return fmt.Errorf("failed to create text file %s: %w", filePath, err)
	}
	defer file.Close()

	for i, hash := range accessList {
		_, err := fmt.Fprintf(file, "%s\n", hash)

		if err != nil {
			return fmt.Errorf("failed to write hash at index %d (%s) to file: %w", i, hash, err)
		}
	}

	return nil
}

// RecoverSnapshots scans the base folder and recreates snapshot entries in the manager
// for any existing snapshots. This is used when skipCleanup is true to recover state
// after a restart.
func (mgr *SnapshotManager) RecoverSnapshots() error {
	logger := log.WithField("baseFolder", mgr.baseFolder)
	logger.Debug("Recovering snapshots from base folder")

	entries, err := os.ReadDir(mgr.baseFolder)
	if err != nil {
		if os.IsNotExist(err) {
			return nil // Base folder doesn't exist yet, nothing to recover
		}
		return errors.Wrapf(err, "reading base folder %s", mgr.baseFolder)
	}

	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}

		// Skip the chunks directory
		if isChunkNamespace(entry.Name()) || entry.Name() == wsSharedPrefix {
			continue
		}

		revision := entry.Name()
		snapDir := filepath.Join(mgr.baseFolder, revision)
		infoPath := filepath.Join(snapDir, "info_file")

		// Check if this looks like a valid snapshot directory
		if _, err := os.Stat(infoPath); os.IsNotExist(err) {
			logger.Warnf("Skipping directory %s: missing info_file", revision)
			continue
		}

		// Create snapshot object
		snap := NewSnapshot(revision, mgr.baseFolder, "")

		// Load snapshot info
		if err := snap.LoadSnapInfo(infoPath); err != nil {
			logger.Warnf("Failed to load snapshot info for %s: %v", revision, err)
			continue
		}

		// Mark as ready if all required files exist
		snap.ready = true
		mgr.snapshots[revision] = snap
		_ = mgr.wsRegistry.AddAccess(revision)

		logger.Infof("Recovered snapshot for revision %s", revision)
	}

	if err := mgr.recoverChunkCache(); err != nil {
		return err
	}

	logger.Infof("Recovered %d snapshot(s), %d chunks, %d working-set cache chunks", len(mgr.snapshots), mgr.chunkRegistry.GetLength(), mgr.wsRegistry.GetTotalSizeInChunks())
	return nil
}

func (mgr *SnapshotManager) recoverChunkCache() error {
	chunkRoot := filepath.Join(mgr.baseFolder, mgr.activeChunkPrefix())
	prefixes, err := os.ReadDir(chunkRoot)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	for _, prefix := range prefixes {
		if !prefix.IsDir() {
			continue
		}
		chunks, err := os.ReadDir(filepath.Join(chunkRoot, prefix.Name()))
		if err != nil {
			return err
		}
		for _, chunk := range chunks {
			if !chunk.IsDir() {
				_ = mgr.chunkRegistry.AddAccess(chunk.Name())
			}
		}
	}
	return nil
}

// AcquireSnapshot returns a snapshot for the specified revision if it is available.
func (mgr *SnapshotManager) AcquireSnapshot(revision string) (*Snapshot, error) {
	mgr.Lock()
	defer mgr.Unlock()

	// Check if idle snapshot is available for the given image
	snap, ok := mgr.snapshots[revision]
	if !ok {
		return nil, errors.New(fmt.Sprintf("Get: Snapshot for revision %s does not exist", revision))
	}

	// Snapshot registered in manager but creation not finished yet
	if !snap.ready {
		return nil, errors.New("Snapshot is not yet usable")
	}

	// Return snapshot for supplied revision
	return mgr.snapshots[revision], nil
}

// InitSnapshot initializes a snapshot by adding its metadata to the SnapshotManager. Once the snapshot has
// been created, CommitSnapshot must be run to finalize the snapshot creation and make the snapshot available for use.
func (mgr *SnapshotManager) InitSnapshot(revision, image string) (*Snapshot, error) {
	mgr.Lock()

	logger := log.WithFields(log.Fields{"revision": revision, "image": image})
	logger.Debug("Initializing snapshot corresponding to revision and image")

	if snp, present := mgr.snapshots[revision]; present {
		ready := snp.ready
		mgr.Unlock()
		return snp, errors.New(fmt.Sprintf("Add: Snapshot for revision %s already exists and its ready is %v", revision, ready))
	}

	// Create snapshot object and move into creating state
	snap := NewSnapshot(revision, mgr.baseFolder, image)
	mgr.snapshots[snap.GetId()] = snap
	mgr.Unlock()

	// Create directory to store snapshot data
	err := snap.CreateSnapDir()
	if err != nil {
		return nil, errors.Wrapf(err, "creating snapDir for snapshots %s", revision)
	}

	return snap, nil
}

// CommitSnapshot finalizes the snapshot creation and makes it available for use.
func (mgr *SnapshotManager) CommitSnapshot(revision string) error {
	mgr.Lock()
	defer mgr.Unlock()

	snap, ok := mgr.snapshots[revision]
	if !ok {
		return errors.New(fmt.Sprintf("Snapshot for revision %s to commit does not exist", revision))
	}

	if snap.ready {
		return errors.New(fmt.Sprintf("Snapshot for revision %s has already been committed", revision))
	}

	snap.ready = true

	logger := log.WithFields(log.Fields{"revision": revision})
	logger.Debug("finished commiting snapshot " + revision)

	return nil
}

// DeleteSnapshot removes the snapshot for the specified revision from the manager
func (mgr *SnapshotManager) DeleteSnapshot(revision string) error {
	mgr.Lock()
	defer mgr.Unlock()

	snap, ok := mgr.snapshots[revision]
	if !ok {
		return errors.New(fmt.Sprintf("Delete: Snapshot for revision %s does not exist", revision))
	}

	mgr.wsRegistry.deletionLock.Lock()
	defer mgr.wsRegistry.deletionLock.Unlock()
	mgr.streamEpoch(revision).Add(1)
	_ = snap.Cleanup()
	mgr.wsRegistry.UnregisterWorkingSet(revision)

	delete(mgr.snapshots, revision)

	return nil
}

func (mgr *SnapshotManager) CleanChunks() error {
	if !mgr.chunking {
		return nil
	}

	mgr.Lock()
	defer mgr.Unlock()

	hashes := []string{}

	mgr.chunkRegistry.items.Range(func(key, value interface{}) bool {
		hash := key.(string)

		lockI, _ := mgr.chunkRegistry.chunkLocks.LoadOrStore(hash, &sync.Mutex{})
		lock := lockI.(*sync.Mutex)
		lock.Lock()
		defer lock.Unlock()

		hashes = append(hashes, hash)
		return true
	})

	for _, hash := range hashes {
		os.Remove(mgr.GetChunkFilePath(hash))
	}

	mgr.chunkRegistry = NewChunkRegistry(mgr, K)
	return nil
}

// UploadSnapshot Uploads a snapshot to MinIO.
// A manifest is created and uploaded to MinIO to describe the snapshot contents.
func (mgr *SnapshotManager) UploadSnapshot(revision string) error {
	snap, err := mgr.AcquireSnapshot(revision)
	if err != nil {
		return errors.Wrapf(err, "acquiring snapshot")
	}

	files := []string{
		snap.GetSnapshotFilePath(),
		snap.GetInfoFilePath(),
	}

	for _, filePath := range files {
		if err := mgr.uploadFile(revision, filePath); err != nil {
			return err
		}
	}

	err = mgr.uploadMemFile(snap)
	if err != nil {
		return errors.Wrapf(err, "uploading memory file for snapshot %s", revision)
	}

	return nil
}

func (mgr *SnapshotManager) UpdateWorkingSet(revision string, diffFile string) error {
	snap, err := mgr.AcquireSnapshot(revision)
	if err != nil {
		return errors.Wrapf(err, "acquiring snapshot")
	}

	os.Remove(snap.GetWSFilePath())                    // remove old working set file if exists
	ws_pages_data, err := mgr.GetWorkingSetPages(snap) // get the most up-to-date one
	if err != nil {
		return errors.Wrapf(err, "getting working set pages for snapshot %s", revision)
	}

	reader := csv.NewReader(bytes.NewReader(ws_pages_data))
	records, err := reader.ReadAll()
	if err != nil {
		return errors.Wrapf(err, "parsing working set CSV for snapshot %s", revision)
	}
	if len(records) == 0 || len(records[0]) == 0 || records[0][0] != "pfn" {
		return fmt.Errorf("unexpected ws source index format: expected pfn header")
	}

	ws_pages := make([]uint64, 0, len(records))
	for i := 1; i < len(records); i++ {
		if len(records[i]) == 0 {
			continue
		}
		pfn, err := strconv.ParseUint(records[i][0], 10, 64)
		if err != nil {
			continue
		}
		ws_pages = append(ws_pages, pfn)
	}

	df, err := os.Open(diffFile)
	if err != nil {
		return errors.Wrapf(err, "opening working set diff file for snapshot %s", revision)
	}
	defer df.Close()
	diffReader := csv.NewReader(io.Reader(df))
	records, err = diffReader.ReadAll()
	if err != nil {
		return errors.Wrapf(err, "parsing working set CSV for snapshot %s", revision)
	}
	if len(records) == 0 || len(records[0]) == 0 || records[0][0] != "pfn" {
		return fmt.Errorf("unexpected ws source index format: expected pfn header")
	}

	cnt := 0
	for i := 1; i < len(records); i++ {
		if len(records[i]) == 0 {
			continue
		}
		pfn, err := strconv.ParseUint(records[i][0], 10, 64)
		if err != nil {
			continue
		}

		if !slices.Contains(ws_pages, pfn) {
			cnt++
			ws_pages = append(ws_pages, pfn)
		}
	}
	log.Debugf("UpdateWorkingSet: %d new pages added to working set of snapshot %s", cnt, revision)

	var buf bytes.Buffer
	writer := csv.NewWriter(&buf)
	if err := writer.Write([]string{"pfn"}); err != nil {
		return errors.Wrapf(err, "writing header to working set CSV for snapshot %s", revision)
	}
	for _, pfn := range ws_pages {
		if err := writer.Write([]string{strconv.FormatUint(pfn, 10)}); err != nil {
			return errors.Wrapf(err, "writing record to working set CSV for snapshot %s", revision)
		}
	}
	writer.Flush()
	if err := writer.Error(); err != nil {
		return errors.Wrapf(err, "finalizing working set CSV for snapshot %s", revision)
	}

	if err := os.WriteFile(snap.GetWSFilePath(), buf.Bytes(), 0644); err != nil {
		return errors.Wrapf(err, "writing updated working set CSV for snapshot %s", revision)
	}
	_ = mgr.wsRegistry.AddAccess(revision)

	return mgr.UploadWorkingSet(revision)
}

func (mgr *SnapshotManager) UploadWorkingSet(revision string) error {
	if revision == "base" {
		return nil // base snapshot's working set is not uploaded since it is not used as a base for other snapshots
	}
	snap, err := mgr.AcquireSnapshot(revision)
	if err != nil {
		return errors.Wrapf(err, "acquiring snapshot")
	}

	if err := mgr.uploadFile(revision, snap.GetWSFilePath()); err != nil {
		return errors.Wrapf(err, "uploading working set file for snapshot %s", revision)
	}
	_ = mgr.wsRegistry.AddAccess(revision)

	if mgr.optimizeWS && mgr.chunkSize == 4096 {
		wsFile, err := os.Open(snap.GetWSFilePath())
		if err != nil {
			return errors.Wrapf(err, "opening working set file")
		}
		defer wsFile.Close()

		var memFile *os.File
		useChunks := false

		if _, err := os.Stat(snap.GetMemFilePath()); err == nil {
			memFile, err = os.Open(snap.GetMemFilePath())
			if err != nil {
				return errors.Wrapf(err, "opening memory file")
			}
			defer memFile.Close()
		} else {
			useChunks = true
		}

		var recipe []byte
		if useChunks {
			recipe, err = os.ReadFile(snap.GetRecipeFilePath())
			if err != nil {
				return errors.Wrapf(err, "reading recipe file")
			}
		}

		reader := csv.NewReader(wsFile)
		records, err := reader.ReadAll()
		if err != nil {
			return errors.Wrapf(err, "reading working set CSV")
		}

		if mgr.securityMode == SecurityModeFull {
			contentPath := snap.GetWSContentFilePath()
			contentFile, err := os.Create(contentPath)
			if err != nil {
				return errors.Wrapf(err, "creating monolithic working set content file")
			}

			defer contentFile.Close()

			page := make([]byte, 4096)
			for i := 1; i < len(records); i++ {
				record := records[i]
				if len(record) == 0 {
					continue
				}
				pfn, parseErr := strconv.ParseUint(record[0], 10, 64)
				if parseErr != nil {
					continue
				}

				if !useChunks {
					offset := int64(pfn * 4096)
					if _, err := memFile.Seek(offset, 0); err != nil {
						return errors.Wrapf(err, "seeking memory file")
					}
					if _, err := io.ReadFull(memFile, page); err != nil {
						return errors.Wrapf(err, "reading page from memory file")
					}
				} else {
					for j := range page {
						page[j] = 0
					}

					chunkIndex := int(pfn)
					hashStart := chunkIndex * md5.Size
					hashEnd := hashStart + md5.Size

					if hashEnd > len(recipe) {
						log.Warnf("Page %d (index %d) is beyond recipe size", pfn, chunkIndex)
					} else {
						hash := hex.EncodeToString(recipe[hashStart:hashEnd])
						data, dlErr := mgr.DownloadAndReturnChunk(hash)
						if dlErr != nil {
							return errors.Wrapf(dlErr, "downloading chunk %s", hash)
						}
						copy(page, data)
					}
				}

				if _, err := contentFile.Write(page); err != nil {
					_ = contentFile.Close()
					return errors.Wrapf(err, "writing page to monolithic working set content file")
				}
			}

			if err := contentFile.Close(); err != nil {
				return errors.Wrapf(err, "closing monolithic working set content file")
			}
			content, err := os.ReadFile(contentPath)
			if err != nil {
				return errors.Wrapf(err, "reading monolithic working set content file")
			}
			if err := mgr.persistWorkingSetContent(revision, contentPath, content); err != nil {
				return errors.Wrapf(err, "persisting monolithic working set content file")
			}
			_ = mgr.wsRegistry.AddAccess(revision)

			return nil
		}

		type wsSourceBuild struct {
			pfns    []uint64
			content []byte
		}

		type wsSharedSourceBuild struct {
			hashes  []string
			content []byte
			seen    map[string]bool
		}

		appendPage := func(builder *wsSourceBuild, pfn uint64, page []byte) {
			builder.pfns = append(builder.pfns, pfn)
			builder.content = append(builder.content, page...)
		}

		appendSharedPage := func(builder *wsSharedSourceBuild, hash [md5.Size]byte, page []byte) {
			hashStr := hex.EncodeToString(hash[:])
			if builder.seen[hashStr] {
				return
			}
			builder.seen[hashStr] = true
			builder.hashes = append(builder.hashes, hashStr)
			builder.content = append(builder.content, page...)
		}

		baseBuild := &wsSharedSourceBuild{seen: make(map[string]bool)}
		imageBuild := &wsSharedSourceBuild{seen: make(map[string]bool)}
		privateBuild := &wsSourceBuild{}

		imageName := normalizeImageName(snap.GetImage())
		page := make([]byte, 4096)

		for i := 1; i < len(records); i++ {
			record := records[i]
			if len(record) == 0 {
				continue
			}
			pfn, parseErr := strconv.ParseUint(record[0], 10, 64)
			if parseErr != nil {
				continue
			}

			if !useChunks {
				offset := int64(pfn * 4096)
				if _, err := memFile.Seek(offset, 0); err != nil {
					return errors.Wrapf(err, "seeking memory file")
				}
				if _, err := io.ReadFull(memFile, page); err != nil {
					return errors.Wrapf(err, "reading page from memory file")
				}
			} else {
				for j := range page {
					page[j] = 0
				}

				chunkIndex := int(pfn)
				hashStart := chunkIndex * md5.Size
				hashEnd := hashStart + md5.Size

				if hashEnd > len(recipe) {
					log.Warnf("Page %d (index %d) is beyond recipe size", pfn, chunkIndex)
				} else {
					hash := hex.EncodeToString(recipe[hashStart:hashEnd])
					data, dlErr := mgr.DownloadAndReturnChunk(hash)
					if dlErr != nil {
						return errors.Wrapf(dlErr, "downloading chunk %s", hash)
					}
					copy(page, data)
				}
			}

			pageCopy := make([]byte, 4096)
			copy(pageCopy, page)
			hash := md5.Sum(pageCopy)

			if mgr.isBaseRootfsChunk(hash) {
				appendSharedPage(baseBuild, hash, pageCopy)
			} else if mgr.sharesImagePages() && mgr.isImageChunk(hash, imageName) {
				appendSharedPage(imageBuild, hash, pageCopy)
			} else {
				appendPage(privateBuild, pfn, pageCopy)
			}
		}

		privateIndex, err := buildWSPFNIndexCSV(privateBuild.pfns)
		if err != nil {
			return errors.Wrapf(err, "building private working set index")
		}
		if err := os.WriteFile(snap.GetWSPrivateIndexFilePath(), privateIndex, 0644); err != nil {
			return errors.Wrapf(err, "writing private working set index file")
		}
		if err := mgr.persistWorkingSetContent(revision, snap.GetWSPrivateContentFilePath(), privateBuild.content); err != nil {
			return errors.Wrapf(err, "persisting private working set content file")
		}
		if err := mgr.uploadFile(revision, snap.GetWSPrivateIndexFilePath()); err != nil {
			return errors.Wrapf(err, "uploading private working set index file")
		}
		_ = mgr.wsRegistry.AddAccess(revision)

		if len(baseBuild.hashes) > 0 {
			baseIndex, idxErr := buildWSHashIndexCSV(baseBuild.hashes)
			if idxErr != nil {
				return errors.Wrapf(idxErr, "building base/rootfs working set index")
			}
			if err := mgr.persistSharedWSSource("", baseBuild.content, baseIndex); err != nil {
				return errors.Wrapf(err, "persisting base/rootfs shared working set source")
			}
		}

		if mgr.sharesImagePages() && len(imageBuild.hashes) > 0 && imageName != "" {
			imageIndex, idxErr := buildWSHashIndexCSV(imageBuild.hashes)
			if idxErr != nil {
				return errors.Wrapf(idxErr, "building image working set index")
			}
			if err := mgr.persistSharedWSSource(imageName, imageBuild.content, imageIndex); err != nil {
				return errors.Wrapf(err, "persisting image shared working set source")
			}
		}
	}

	return nil
}

// persistWorkingSetContent writes either the historical raw representation or
// an eight-stream Zstandard representation.  For Zstandard, the
// payload is uploaded first and the validated manifest last as the commit
// marker; a restore configured for compression never silently falls back to a
// raw object.
func (mgr *SnapshotManager) persistWorkingSetContent(revision, rawPath string, content []byte) error {
	if !mgr.compression.WorkingSet {
		if err := os.WriteFile(rawPath, content, 0644); err != nil {
			return err
		}
		return mgr.uploadFile(revision, rawPath)
	}

	return mgr.persistWorkingSetStreams(revision, rawPath, content)
}

func normalizeImageName(imageName string) string {
	imageName = strings.TrimSpace(imageName)
	if imageName == "" {
		return ""
	}

	if at := strings.Index(imageName, "@"); at != -1 {
		imageName = imageName[:at]
	}

	lastSlash := strings.LastIndex(imageName, "/")
	lastColon := strings.LastIndex(imageName, ":")
	if lastColon > lastSlash {
		imageName = imageName[:lastColon]
	}

	if idx := strings.LastIndex(imageName, "/"); idx != -1 {
		return imageName[idx+1:]
	}
	return imageName
}

func buildWSPFNIndexCSV(pfns []uint64) ([]byte, error) {
	var buf bytes.Buffer
	writer := csv.NewWriter(&buf)
	if err := writer.Write([]string{"pfn"}); err != nil {
		return nil, err
	}
	for _, pfn := range pfns {
		if err := writer.Write([]string{strconv.FormatUint(pfn, 10)}); err != nil {
			return nil, err
		}
	}
	writer.Flush()
	if err := writer.Error(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func buildWSHashIndexCSV(hashes []string) ([]byte, error) {
	var buf bytes.Buffer
	writer := csv.NewWriter(&buf)
	if err := writer.Write([]string{"hash"}); err != nil {
		return nil, err
	}
	for _, hash := range hashes {
		if err := writer.Write([]string{hash}); err != nil {
			return nil, err
		}
	}
	writer.Flush()
	if err := writer.Error(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func (mgr *SnapshotManager) isBaseRootfsChunk(hash [16]byte) bool {
	if ok, _ := rootfsChunks[hash]; ok {
		return true
	}
	if ok, _ := baseSnapChunks[hash]; ok {
		return true
	}
	return false
}

func (mgr *SnapshotManager) usesProvenanceClassification() bool {
	return mgr.securityMode == SecurityModePartial || mgr.securityMode == SecurityModeNoImageSharing
}

func (mgr *SnapshotManager) sharesImagePages() bool {
	return mgr.securityMode == SecurityModePartial || mgr.securityMode == SecurityModeNone
}

func (mgr *SnapshotManager) isImageChunk(hash [16]byte, imageName string) bool {
	if imageName == "" {
		return false
	}
	hashes, ok := imageChunks[imageName]
	if !ok {
		return false
	}
	_, hit := hashes[hash]
	return hit
}

func (mgr *SnapshotManager) getSharedWSLocalPaths(imageName string) (string, string) {
	if imageName == "" {
		base := filepath.Join(mgr.baseFolder, wsSharedPrefix, wsBaseRootfsKey)
		return base + "_content", base + "_index"
	}
	base := filepath.Join(mgr.baseFolder, wsSharedPrefix, "images", imageName)
	return base + "_content", base + "_index"
}

func (mgr *SnapshotManager) getSharedWSObjectKeys(imageName string) (string, string) {
	if imageName == "" {
		return fmt.Sprintf("%s/%s/content", wsSharedPrefix, wsBaseRootfsKey), fmt.Sprintf("%s/%s/index", wsSharedPrefix, wsBaseRootfsKey)
	}
	return fmt.Sprintf("%s/images/%s/content", wsSharedPrefix, imageName), fmt.Sprintf("%s/images/%s/index", wsSharedPrefix, imageName)
}

func (mgr *SnapshotManager) getSharedWSChunkLocalDir(imageName string) string {
	if imageName == "" {
		return filepath.Join(mgr.baseFolder, wsSharedPrefix, wsBaseRootfsKey, "chunks")
	}
	return filepath.Join(mgr.baseFolder, wsSharedPrefix, "images", imageName, "chunks")
}

func (mgr *SnapshotManager) getSharedWSChunkObjectPrefix(imageName string) string {
	if imageName == "" {
		return fmt.Sprintf("%s/%s/chunks", wsSharedPrefix, wsBaseRootfsKey)
	}
	return fmt.Sprintf("%s/images/%s/chunks", wsSharedPrefix, imageName)
}

func parseWSHashIndex(index []byte) ([]string, error) {
	reader := csv.NewReader(bytes.NewReader(index))
	records, err := reader.ReadAll()
	if err != nil {
		return nil, err
	}
	if len(records) == 0 || len(records[0]) == 0 || records[0][0] != "hash" {
		return nil, fmt.Errorf("shared index is not hash-indexed")
	}

	hashes := make([]string, 0, len(records)-1)
	for i := 1; i < len(records); i++ {
		if len(records[i]) == 0 || records[i][0] == "" {
			continue
		}
		hashes = append(hashes, records[i][0])
	}

	return hashes, nil
}

func (mgr *SnapshotManager) getSharedWSPersistLock(imageName string) *sync.Mutex {
	key := imageName
	if key == "" {
		key = wsBaseRootfsKey
	}
	lockIface, _ := mgr.wsPersistLock.LoadOrStore(key, &sync.Mutex{})
	return lockIface.(*sync.Mutex)
}

func (mgr *SnapshotManager) persistSharedWSSource(imageName string, content []byte, index []byte) error {
	hashes, err := parseWSHashIndex(index)
	if err != nil {
		return errors.Wrapf(err, "parsing shared working set index")
	}
	if len(hashes) == 0 {
		return nil
	}

	if len(content) < len(hashes)*4096 {
		return errors.Errorf("shared content shorter than expected: have %d, expected at least %d", len(content), len(hashes)*4096)
	}

	lock := mgr.getSharedWSPersistLock(imageName)
	lock.Lock()
	defer lock.Unlock()

	contentPath, indexPath := mgr.getSharedWSLocalPaths(imageName)
	contentObj, indexObj := mgr.getSharedWSObjectKeys(imageName)

	pageByHash := make(map[string][]byte, len(hashes))
	for i, hash := range hashes {
		start := i * 4096
		end := start + 4096
		if end > len(content) {
			break
		}
		if _, ok := pageByHash[hash]; ok {
			continue
		}
		pageByHash[hash] = append([]byte(nil), content[start:end]...)
	}

	existingContent, existingErr := mgr.getOptionalSharedFile(contentPath, contentObj)
	if existingErr != nil {
		return errors.Wrapf(existingErr, "loading existing shared content")
	}
	decodedExistingContent, _, decodeErr := decompressWorkingSetContentIfNeeded(existingContent)
	if decodeErr != nil {
		return errors.Wrapf(decodeErr, "decompressing existing shared content")
	}
	existingIndex, existingErr := mgr.getOptionalSharedFile(indexPath, indexObj)
	if existingErr != nil {
		return errors.Wrapf(existingErr, "loading existing shared index")
	}
	if len(decodedExistingContent) > 0 && len(existingIndex) > 0 {
		existingHashes, parseErr := parseWSHashIndex(existingIndex)
		if parseErr == nil && len(decodedExistingContent) >= len(existingHashes)*4096 {
			for i, hash := range existingHashes {
				if _, ok := pageByHash[hash]; ok {
					continue
				}
				start := i * 4096
				end := start + 4096
				pageByHash[hash] = append([]byte(nil), decodedExistingContent[start:end]...)
			}
		}
	}

	mergedHashes := make([]string, 0, len(pageByHash))
	for hash := range pageByHash {
		mergedHashes = append(mergedHashes, hash)
	}
	sort.Strings(mergedHashes)

	mergedContent := make([]byte, 0, len(mergedHashes)*4096)
	for _, hash := range mergedHashes {
		mergedContent = append(mergedContent, pageByHash[hash]...)
	}

	mergedIndex, err := buildWSHashIndexCSV(mergedHashes)
	if err != nil {
		return errors.Wrapf(err, "building merged shared hash index")
	}

	if mkErr := os.MkdirAll(filepath.Dir(contentPath), os.ModePerm); mkErr != nil {
		return mkErr
	}
	if mkErr := os.MkdirAll(filepath.Dir(indexPath), os.ModePerm); mkErr != nil {
		return mkErr
	}
	if writeErr := os.WriteFile(contentPath, mergedContent, 0644); writeErr != nil {
		return errors.Wrapf(writeErr, "writing merged shared content file")
	}
	if writeErr := os.WriteFile(indexPath, mergedIndex, 0644); writeErr != nil {
		return errors.Wrapf(writeErr, "writing merged shared index file")
	}

	if mgr.storage != nil {
		if upErr := mgr.storage.UploadObject(contentObj, bytes.NewReader(mergedContent), int64(len(mergedContent))); upErr != nil {
			return errors.Wrapf(upErr, "uploading merged shared content object %s", contentObj)
		}
		if upErr := mgr.storage.UploadObject(indexObj, bytes.NewReader(mergedIndex), int64(len(mergedIndex))); upErr != nil {
			return errors.Wrapf(upErr, "uploading merged shared index object %s", indexObj)
		}
	}

	if imageName == "" {
		mgr.wsBaseCache = nil
	} else {
		mgr.wsImageCache.Delete(imageName)
	}

	return nil
}

func isHashSensitiveChunk(hash [16]byte, image string) bool {
	if image == "" { // case of base snapshot
		return false
	}

	lastSlash := strings.LastIndex(image, "/")
	if lastSlash != -1 {
		image = image[lastSlash+1:]
	}
	if colon := strings.Index(image, ":"); colon != -1 {
		image = image[:colon]
	}
	if ok, _ := imageChunks[image][hash]; ok {
		return false
	}

	if ok, _ := rootfsChunks[hash]; ok {
		return false
	}

	if ok, _ := baseSnapChunks[hash]; ok {
		return false
	}

	return true
}

func (mgr *SnapshotManager) DeriveChunkHash(chunk []byte, revision, image string) [16]byte {
	hash := md5.Sum(chunk)
	if mgr.IsChunkSensitive(hash, image) {
		return md5.Sum(append(hash[:], []byte(revision)...))
	}
	return hash
}

func (mgr *SnapshotManager) uploadMemFile(snap *Snapshot) error {
	startTime := time.Now()
	log.Debugf("starting uploadMemFile for snapshot %s at %v", snap.id, startTime)
	if !mgr.chunking {
		error := mgr.uploadFile(snap.GetId(), snap.GetMemFilePath())
		log.Infof("unchunked uploadMemFile for snapshot %s completed in %s", snap.GetId(), time.Since(startTime))
		return error
	}

	file, err := os.Open(snap.GetMemFilePath())
	if err != nil {
		return errors.Wrapf(err, "opening memory file for chunked upload")
	}
	defer file.Close()

	recipe, chunkIndex, err := mgr.uploadChunkedMemoryContent(file, snap.id, snap.Image, true)
	if err != nil {
		return err
	}

	log.Infof("All chunks uploaded, preparing recipe file")
	recipeFilePath := snap.GetRecipeFilePath()
	log.Infof("Recipe file path: %s", recipeFilePath)

	recipeFile, err := os.Create(recipeFilePath)
	if err != nil {
		log.Errorf("Failed to create recipe file: %v", err)
		return errors.Wrapf(err, "creating recipe file for chunked upload")
	}
	defer func() {
		recipeFile.Close()
		log.Infof("Closed recipe file handle")
	}()

	log.Infof("Writing recipe file (%d bytes)", len(recipe))
	if _, err := recipeFile.Write(recipe); err != nil {
		log.Errorf("Failed to write recipe file: %v", err)
		return errors.Wrapf(err, "writing recipe file for chunked upload")
	}
	log.Infof("Recipe file written successfully")

	log.Infof("Uploading recipe file for snapshot %s", snap.GetId())
	if err := mgr.uploadFile(snap.GetId(), recipeFilePath); err != nil {
		log.Errorf("Failed to upload recipe file: %v", err)
		return err
	}
	log.Infof("Recipe file uploaded successfully")

	if err := mgr.UploadChunkAliasMap(); err != nil {
		log.Warnf("Failed to upload chunk alias map after snapshot %s: %v", snap.GetId(), err)
	}

	log.Infof("uploadMemFile for snapshot %s completed in %s, total chunks: %d", snap.GetId(), time.Since(startTime), chunkIndex)
	return nil
}

func (mgr *SnapshotManager) uploadChunkedMemoryContent(reader io.Reader, revision, image string, cacheLocally bool) ([]byte, int, error) {
	if mgr.chunkSize == 0 {
		return nil, 0, errors.New("chunkSize must be greater than 0")
	}

	workerCount := mgr.threads
	if workerCount < 1 {
		workerCount = 1
	}

	type chunkJob struct {
		idx       int
		storeHash string
		data      []byte
	}

	jobs := make(chan chunkJob, 128)
	var wg sync.WaitGroup
	var firstErr error
	var firstErrOnce sync.Once
	recordErr := func(err error) {
		firstErrOnce.Do(func() {
			firstErr = err
		})
	}

	for w := 0; w < workerCount; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for job := range jobs {
				stripe, _ := strconv.ParseUint(job.storeHash[:2], 16, 8)
				lock := &mgr.conversionLocks[stripe]
				if cacheLocally {
					lockI, _ := mgr.chunkRegistry.chunkLocks.LoadOrStore(job.storeHash, &sync.Mutex{})
					lock = lockI.(*sync.Mutex)
				}
				lock.Lock()

				if cacheLocally && mgr.chunkRegistry.ChunkExists(job.storeHash) {
					lock.Unlock()
					continue
				}

				activePrefix := mgr.activeChunkPrefix()
				if found, existsErr := mgr.storage.Exists(mgr.getObjectKey(activePrefix, job.storeHash)); existsErr == nil && found {
					lock.Unlock()
					continue
				} else if existsErr != nil {
					recordErr(fmt.Errorf("checking chunk existence %s: %w", job.storeHash, existsErr))
					lock.Unlock()
					continue
				}

				toWrite := job.data
				if mgr.encryption {
					encryptedData := make([]byte, len(job.data))
					if _, encErr := EncryptData(job.data, encryptedData, EncryptionKey[:16]); encErr != nil {
						recordErr(fmt.Errorf("encrypting chunk %s: %w", job.storeHash, encErr))
						lock.Unlock()
						continue
					}
					toWrite = encryptedData
				} else if mgr.compression.Chunks {
					var compressErr error
					toWrite, compressErr = mgr.encodeChunkRepresentation(job.data)
					if compressErr != nil {
						recordErr(fmt.Errorf("compressing chunk %s: %w", job.storeHash, compressErr))
						lock.Unlock()
						continue
					}
				}
				if !cacheLocally {
					key := mgr.getObjectKey(activePrefix, job.storeHash)
					if err := mgr.storage.UploadObject(key, bytes.NewReader(toWrite), int64(len(toWrite))); err != nil {
						recordErr(fmt.Errorf("uploading chunk %d: %w", job.idx, err))
					}
					lock.Unlock()
					continue
				}

				chunkFilePath := mgr.GetChunkFilePath(job.storeHash)
				dir := filepath.Dir(chunkFilePath)
				if err := os.MkdirAll(dir, os.ModePerm); err != nil {
					recordErr(fmt.Errorf("creating chunk dir %s: %w", dir, err))
					lock.Unlock()
					continue
				}
				chunkFile, err := os.Create(chunkFilePath)
				if err != nil {
					recordErr(fmt.Errorf("creating chunk %s: %w", chunkFilePath, err))
					lock.Unlock()
					continue
				}

				if _, writeErr := chunkFile.Write(toWrite); writeErr != nil {
					chunkFile.Close()
					recordErr(fmt.Errorf("writing chunk %d: %w", job.idx, writeErr))
					lock.Unlock()
					continue
				}
				chunkFile.Close()

				if uploadErr := mgr.uploadFile(activePrefix, chunkFilePath); uploadErr != nil {
					recordErr(fmt.Errorf("uploading chunk %d: %w", job.idx, uploadErr))
					lock.Unlock()
					continue
				}

				_ = mgr.chunkRegistry.AddAccess(job.storeHash)
				lock.Unlock()
			}
		}()
	}

	buffer := make([]byte, mgr.chunkSize)
	chunkIndex := 0
	recipe := make([]byte, 0)
	var queued map[string]struct{}
	if !cacheLocally {
		queued = make(map[string]struct{})
	}

	for {
		n, readErr := io.ReadFull(reader, buffer)
		if readErr != nil && readErr != io.EOF && readErr != io.ErrUnexpectedEOF {
			close(jobs)
			wg.Wait()
			return nil, chunkIndex, errors.Wrapf(readErr, "reading chunk %d", chunkIndex)
		}
		if n == 0 {
			break
		}

		requestedHash := mgr.DeriveChunkHash(buffer[:n], revision, image)
		canonicalHash := md5.Sum(buffer[:n])

		recipe = append(recipe, requestedHash[:]...)
		storeHash := hex.EncodeToString(requestedHash[:])
		if requestedHash != canonicalHash && !mgr.compression.Chunks && mgr.securityMode != SecurityModeNoImageSharing {
			canonicalName := hex.EncodeToString(canonicalHash[:])
			mgr.recordChunkAlias(storeHash, canonicalName)
			storeHash = canonicalName
		}

		if _, exists := queued[storeHash]; !exists {
			if queued != nil {
				queued[storeHash] = struct{}{}
			}
			jobs <- chunkJob{idx: chunkIndex, storeHash: storeHash, data: bytes.Clone(buffer[:n])}
		}

		chunkIndex++
		if readErr == io.EOF {
			break
		}
	}

	close(jobs)
	wg.Wait()

	if firstErr != nil {
		log.Printf("Chunk upload error: %v", firstErr)
		return nil, chunkIndex, firstErr
	}

	return recipe, chunkIndex, nil
}

// DownloadSnapshot downloads a snapshot from MinIO.
func (mgr *SnapshotManager) DownloadSnapshot(revision string) (*Snapshot, error) {
	snap, err := mgr.InitSnapshot(revision, "")
	if err != nil {
		return nil, errors.Wrapf(err, "initializing snapshot for revision %s", revision)
	}

	defer func() {
		// Clean up if the snapshot wasn't committed
		if !snap.ready {
			_ = mgr.DeleteSnapshot(revision)
		}
	}()

	infoPath := snap.GetInfoFilePath()
	type downloadJob struct {
		name string
		run  func() error
	}

	jobs := []downloadJob{
		{
			name: "manifest",
			run: func() error {
				return mgr.downloadFile(revision, infoPath, filepath.Base(infoPath))
			},
		},
		{
			name: "snapshot",
			run: func() error {
				snapshotPath := snap.GetSnapshotFilePath()
				return mgr.downloadFile(revision, snapshotPath, filepath.Base(snapshotPath))
			},
		},
	}

	if !mgr.lazy && revision != "base" {
		jobs = append(jobs, downloadJob{
			name: "memory",
			run: func() error {
				return mgr.downloadMemFile(snap)
			},
		})
	}

	if revision == "base" && mgr.chunking {
		jobs = append(jobs, downloadJob{
			name: "recipe",
			run: func() error {
				recipePath := snap.GetRecipeFilePath()
				return mgr.downloadFile(revision, recipePath, filepath.Base(recipePath))
			},
		})
	}

	errCh := make(chan error, len(jobs))
	var wg sync.WaitGroup
	for _, job := range jobs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if jobErr := job.run(); jobErr != nil {
				errCh <- errors.Wrapf(jobErr, "downloading %s for snapshot %s", job.name, revision)
			}
		}()
	}
	wg.Wait()
	close(errCh)

	for downloadErr := range errCh {
		if downloadErr != nil {
			return nil, downloadErr
		}
	}

	if err := snap.LoadSnapInfo(infoPath); err != nil {
		return nil, errors.Wrapf(err, "loading manifest from %s", infoPath)
	}

	log.Debug("Finished downloading memfile for revision " + revision)
	// stat, _ := os.Stat(snap.GetMemFilePath())
	// log.Infof("Downloaded memory file for snapshot %s, size is %d", snap.GetId(), stat.Size())

	if err := mgr.CommitSnapshot(revision); err != nil {
		return nil, errors.Wrap(err, "committing snapshot")
	}

	return snap, nil
}

func (mgr *SnapshotManager) downloadMemFile(snap *Snapshot) error {
	startTime := time.Now()

	if !mgr.chunking {
		error := mgr.downloadFile(snap.GetId(), snap.GetMemFilePath(), filepath.Base(snap.GetMemFilePath()))
		log.Infof("unchunked downloadMemFile for snapshot %s completed in %s", snap.GetId(), time.Since(startTime))
		return error
	}

	recipeFilePath := snap.GetRecipeFilePath()
	recipeFileName := filepath.Base(recipeFilePath)
	if err := mgr.downloadFile(snap.GetId(), recipeFilePath, recipeFileName); err != nil {
		return errors.Wrapf(err, "downloading recipe file for chunked download")
	}

	outFile, err := os.Create(snap.GetMemFilePath())
	if err != nil {
		return errors.Wrapf(err, "creating memory file for chunked download")
	}
	defer outFile.Close()

	// Worker pool
	type job struct {
		idx  int
		hash string
	}

	recipe, err := os.ReadFile(recipeFilePath)
	if err != nil {
		return errors.Wrapf(err, "reading recipe file")
	}

	// Extract chunk hashes
	var hashes []string
	for i := 0; i < len(recipe); i += md5.Size {
		if i+md5.Size > len(recipe) {
			break
		}
		hashes = append(hashes, hex.EncodeToString(recipe[i:i+md5.Size]))
	}

	var wg sync.WaitGroup
	var firstErr error
	var firstErrOnce sync.Once
	recordErr := func(err error) {
		firstErrOnce.Do(func() { firstErr = err })
	}
	jobs := make(chan job, len(hashes))

	for w := 0; w < mgr.threads; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range jobs {
				hash := j.hash
				idx := j.idx

				chunk_bytes, err := mgr.DownloadAndReturnChunk(hash)
				if err != nil {
					recordErr(fmt.Errorf("downloading memory chunk %d: %w", idx, err))
					continue
				}

				offset := int64(idx * int(mgr.chunkSize))
				if _, err := outFile.WriteAt(chunk_bytes, offset); err != nil {
					recordErr(fmt.Errorf("writing memory chunk %d: %w", idx, err))
				}
			}
		}()
	}

	for idx, hash := range hashes {
		jobs <- job{idx, hash}
	}
	close(jobs)

	wg.Wait()
	if firstErr != nil {
		return firstErr
	}

	log.Infof("downloadMemFile for snapshot %s completed in %s, %d chunks downloaded", snap.GetId(), time.Since(startTime), len(hashes))
	return nil
}

func (mgr *SnapshotManager) DownloadAndReturnChunk(hash string) ([]byte, error) {
	lockI, _ := mgr.chunkRegistry.chunkLocks.LoadOrStore(hash, &sync.Mutex{})
	lock := lockI.(*sync.Mutex)

	lock.Lock()
	defer lock.Unlock()

	chunkFilePath := mgr.GetChunkFilePath(hash)

	// Return from in-memory registry if already downloaded
	if mgr.chunkRegistry.ChunkExists(hash) {
		stored, err := os.ReadFile(chunkFilePath)
		if err == nil {
			_ = mgr.chunkRegistry.AddAccess(hash)
			if mgr.encryption {
				if _, encErr := EncryptData(stored, stored, EncryptionKey[:16]); encErr != nil {
					return nil, encErr
				}
				return stored, nil
			}
			return mgr.decodeChunkRepresentation(stored)
		}
		// Fallback to download if reading fails (e.g. file deleted)
	}

	// Download and store chunk
	resolvedHash := mgr.ResolveChunkName(hash)
	objectKey := mgr.getObjectKey(mgr.activeChunkPrefix(), resolvedHash)

	stored, err := mgr.storage.DownloadObject(objectKey)
	if err != nil {
		return nil, errors.Wrapf(err, "downloading chunk %s", hash)
	}
	data, err := mgr.decodeChunkRepresentation(stored)
	if err != nil {
		return nil, errors.Wrapf(err, "decoding chunk %s", hash)
	}

	if !mgr.cleanChunks {
		persistData := append([]byte(nil), stored...)
		// Write to file in background
		go func(data []byte, hash string) {
			lockI, _ := mgr.chunkRegistry.chunkLocks.LoadOrStore(hash, &sync.Mutex{})
			lock := lockI.(*sync.Mutex)
			lock.Lock()
			defer lock.Unlock()

			// Double check if already exists/written by another thread
			if mgr.chunkRegistry.ChunkExists(hash) {
				return
			}

			chunkFilePath := mgr.GetChunkFilePath(hash)
			dir := filepath.Dir(chunkFilePath)
			if mkErr := os.MkdirAll(dir, os.ModePerm); mkErr != nil {
				log.Errorf("creating chunk directory %s: %v", dir, mkErr)
				return
			}

			if err := os.WriteFile(chunkFilePath, data, 0644); err != nil {
				log.Errorf("writing chunk file %s: %v", hash, err)
				return
			}

			// Mark as downloaded
			mgr.chunkRegistry.AddAccess(hash)
		}(persistData, hash)
	}

	if mgr.encryption {
		if _, encErr := EncryptData(data, data, EncryptionKey[:16]); encErr != nil {
			return nil, encErr
		}
	}

	return data, nil
}

func (mgr *SnapshotManager) DownloadAndReturnChunkManaged(hash string) ([]byte, func(), error) {
	if mgr.compression.Chunks {
		data, err := mgr.DownloadAndReturnChunk(hash)
		return data, func() {}, err
	}
	lockI, _ := mgr.chunkRegistry.chunkLocks.LoadOrStore(hash, &sync.Mutex{})
	lock := lockI.(*sync.Mutex)

	lock.Lock()
	defer lock.Unlock()

	chunkFilePath := mgr.GetChunkFilePath(hash)

	if mgr.chunkRegistry.ChunkExists(hash) {
		if !mgr.encryption {
			if stat, statErr := os.Stat(chunkFilePath); statErr == nil && stat.Size() > 0 {
				file, openErr := os.Open(chunkFilePath)
				if openErr == nil {
					mapped, mmapErr := unix.Mmap(int(file.Fd()), 0, int(stat.Size()), unix.PROT_READ, unix.MAP_PRIVATE)
					if closeErr := file.Close(); closeErr != nil {
						log.Warnf("Failed to close chunk fd %s after mmap attempt: %v", chunkFilePath, closeErr)
					}
					if mmapErr == nil {
						_ = mgr.chunkRegistry.AddAccess(hash)
						var once sync.Once
						releaseFn := func() {
							once.Do(func() {
								if unmapErr := unix.Munmap(mapped); unmapErr != nil {
									log.Warnf("Failed to munmap chunk %s: %v", hash, unmapErr)
								}
							})
						}
						return mapped, releaseFn, nil
					}
					log.Warnf("Failed to mmap chunk %s: %v", hash, mmapErr)
				}
			}
		}

		data, err := os.ReadFile(chunkFilePath)
		if err == nil {
			_ = mgr.chunkRegistry.AddAccess(hash)
			if mgr.encryption {
				EncryptData(data, data, EncryptionKey[:16])
			}
			return data, func() {}, nil
		}
	}

	resolvedHash := mgr.ResolveChunkName(hash)
	objectKey := mgr.getObjectKey(mgr.activeChunkPrefix(), resolvedHash)
	data, err := mgr.storage.DownloadObject(objectKey)
	if err != nil {
		return nil, func() {}, errors.Wrapf(err, "downloading chunk %s", hash)
	}

	if !mgr.cleanChunks {
		persistData := data
		if mgr.encryption {
			persistData = append([]byte(nil), data...)
		}

		go func(chunkData []byte, hash string) {
			lockI, _ := mgr.chunkRegistry.chunkLocks.LoadOrStore(hash, &sync.Mutex{})
			lock := lockI.(*sync.Mutex)
			lock.Lock()
			defer lock.Unlock()

			if mgr.chunkRegistry.ChunkExists(hash) {
				return
			}

			chunkFilePath := mgr.GetChunkFilePath(hash)
			dir := filepath.Dir(chunkFilePath)
			if mkErr := os.MkdirAll(dir, os.ModePerm); mkErr != nil {
				log.Errorf("creating chunk directory %s: %v", dir, mkErr)
				return
			}

			if writeErr := os.WriteFile(chunkFilePath, chunkData, 0644); writeErr != nil {
				log.Errorf("writing chunk file %s: %v", hash, writeErr)
				return
			}

			_ = mgr.chunkRegistry.AddAccess(hash)
		}(persistData, hash)
	}

	if mgr.encryption {
		EncryptData(data, data, EncryptionKey[:16])
	}

	return data, func() {}, nil
}

func EncryptData(data, out []byte, key []byte) ([]byte, error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, fmt.Errorf("failed to create cipher: %w", err)
	}

	if len(data) < aes.BlockSize {
		return nil, fmt.Errorf("chunk content too short for IV")
	}

	stream := cipher.NewCTR(block, make([]byte, 16))
	stream.XORKeyStream(out, data)
	return out, nil
}

func (mgr *SnapshotManager) DownloadChunk(hash string) error {
	lockI, _ := mgr.chunkRegistry.chunkLocks.LoadOrStore(hash, &sync.Mutex{})
	lock := lockI.(*sync.Mutex)

	lock.Lock()
	defer lock.Unlock()

	if mgr.chunkRegistry.ChunkExists(hash) {
		mgr.chunkRegistry.AddAccess(hash)
		return nil // already downloaded
	}
	chunkFilePath := mgr.GetChunkFilePath(hash)

	resolvedHash := mgr.ResolveChunkName(hash)
	if err := mgr.downloadFile(mgr.activeChunkPrefix(), chunkFilePath, resolvedHash); err != nil {
		return err
	}

	mgr.chunkRegistry.AddAccess(hash)
	return nil
}

// RemoveChunk safely removes the chunk from the registry and disk.
func (mgr *SnapshotManager) RemoveChunk(hash string) error {
	lockI, _ := mgr.chunkRegistry.chunkLocks.LoadOrStore(hash, &sync.Mutex{})
	lock := lockI.(*sync.Mutex)
	lock.Lock()
	defer lock.Unlock()

	mgr.chunkRegistry.statsLock.Lock()
	if err := mgr.chunkRegistry.UnregisterChunk(hash); err != nil {
		log.Warnf("RemoveChunk: UnregisterChunk failed for %s: %v", hash, err)
	}
	mgr.chunkRegistry.statsLock.Unlock()

	return mgr.removeChunkFile(hash)
}

// removes the chunk from local disk. assumes chunk lock is held
func (mgr *SnapshotManager) removeChunkFile(hash string) error {
	chunkFilePath := mgr.GetChunkFilePath(hash)

	// Check if file exists
	if _, err := os.Stat(chunkFilePath); err != nil {
		if os.IsNotExist(err) {
			return fmt.Errorf("chunk %s does not exist at %s", hash, chunkFilePath)
		}
		return fmt.Errorf("failed to stat chunk %s: %w", hash, err)
	}

	// Remove the file
	if err := os.Remove(chunkFilePath); err != nil {
		return fmt.Errorf("failed to remove chunk %s: %w", hash, err)
	}

	return nil
}

func (mgr *SnapshotManager) GetChunkFilePath(hash string) string {
	return filepath.Join(mgr.baseFolder, mgr.activeChunkPrefix(), hash[:2], hash)
}

// uploadFile uploads a single file to MinIO under the specified revision and file name.
func (mgr *SnapshotManager) uploadFile(revision, filePath string) error {
	objectKey := mgr.getObjectKey(revision, filepath.Base(filePath))
	return mgr.storage.UploadFile(objectKey, filePath)
}

// downloadFile Downloads a file from MinIO and save it to the specified path
func (mgr *SnapshotManager) downloadFile(revision, filePath, fileName string) error {
	objectKey := mgr.getObjectKey(revision, fileName)

	dir := filepath.Dir(filePath)
	if _, err := os.Stat(dir); os.IsNotExist(err) {
		os.MkdirAll(dir, os.ModePerm)
	}

	return mgr.storage.DownloadFile(objectKey, filePath)
}

func (mgr *SnapshotManager) GetWorkingSetContent(snap *Snapshot) ([]byte, error) {
	data, release, _, _, err := mgr.GetWorkingSetContentManaged(snap)
	defer release()
	if err != nil {
		return nil, err
	}
	return append([]byte(nil), data...), nil
}

func (mgr *SnapshotManager) GetWorkingSetContentSources(snap *Snapshot) (*WorkingSetContentSources, error) {
	sources, release, err := mgr.GetWorkingSetContentSourcesManaged(snap)
	if err != nil {
		return nil, err
	}
	defer release()
	if sources == nil {
		return nil, nil
	}
	// The unmanaged caller owns private bytes after the managed mmap is released.
	result := *sources
	result.Private.Content = append([]byte(nil), sources.Private.Content...)
	result.Private.Index = append([]byte(nil), sources.Private.Index...)
	return &result, nil
}

func (mgr *SnapshotManager) getSharedWSSource(imageName string) (*WorkingSetContentSource, error) {
	if imageName == "" {
		if mgr.wsBaseCache != nil {
			return mgr.wsBaseCache, nil
		}
	} else {
		if cached, ok := mgr.wsImageCache.Load(imageName); ok {
			return cached.(*WorkingSetContentSource), nil
		}
	}

	// Primary path: read aggregated content/index files.
	contentPath, indexPath := mgr.getSharedWSLocalPaths(imageName)
	contentObj, indexObj := mgr.getSharedWSObjectKeys(imageName)
	sharedContent, err := mgr.getOptionalSharedFile(contentPath, contentObj)
	if err != nil {
		return nil, err
	}
	sharedIndex, err := mgr.getOptionalSharedFile(indexPath, indexObj)
	if err != nil {
		return nil, err
	}
	if len(sharedContent) > 0 && len(sharedIndex) > 0 {
		decodedSharedContent, isCompressed, decodeErr := decompressWorkingSetContentIfNeeded(sharedContent)
		if decodeErr != nil {
			return nil, errors.Wrapf(decodeErr, "decompressing coalesced shared working set content")
		}
		hashes, parseErr := parseWSHashIndex(sharedIndex)
		if parseErr != nil {
			return nil, errors.Wrapf(parseErr, "parsing coalesced shared working set index")
		}
		if len(decodedSharedContent) >= len(hashes)*4096 {
			source := &WorkingSetContentSource{
				Content:             decodedSharedContent,
				Index:               sharedIndex,
				CompressedSizeBytes: int64(len(sharedContent)),
				IsCompressed:        isCompressed,
			}
			mgr.warnWSRecordingForCoalescedSharedWS(imageName)
			if imageName == "" {
				mgr.wsBaseCache = source
			} else {
				mgr.wsImageCache.Store(imageName, source)
			}
			return source, nil
		}

		log.Warnf("Coalesced shared WS content for image=%q is truncated: have %d bytes, expected at least %d; falling back to legacy chunk lookup",
			imageName,
			len(decodedSharedContent),
			len(hashes)*4096)
	}

	// Backward-compatibility fallback: merge legacy per-hash chunk objects.
	chunkMap := make(map[string][]byte)
	localChunkDir := mgr.getSharedWSChunkLocalDir(imageName)
	if entries, dirErr := os.ReadDir(localChunkDir); dirErr == nil {
		for _, entry := range entries {
			if entry.IsDir() {
				continue
			}
			hash := entry.Name()
			if _, ok := chunkMap[hash]; ok {
				continue
			}
			data, readErr := os.ReadFile(filepath.Join(localChunkDir, hash))
			if readErr == nil && len(data) >= 4096 {
				chunkMap[hash] = append([]byte(nil), data[:4096]...)
			}
		}
	}

	if mgr.storage != nil {
		prefix := mgr.getSharedWSChunkObjectPrefix(imageName)
		objectKeys, listErr := mgr.storage.ListObjects(prefix, true)
		if listErr != nil {
			return nil, errors.Wrapf(listErr, "listing shared chunk objects with prefix %s", prefix)
		}

		for _, objectKey := range objectKeys {
			hash := filepath.Base(objectKey)
			if _, ok := chunkMap[hash]; ok {
				continue
			}

			data, dlErr := mgr.storage.DownloadObject(objectKey)
			if dlErr != nil || len(data) < 4096 {
				continue
			}
			chunkMap[hash] = append([]byte(nil), data[:4096]...)

			if mkErr := os.MkdirAll(localChunkDir, os.ModePerm); mkErr == nil {
				_ = os.WriteFile(filepath.Join(localChunkDir, hash), data[:4096], 0644)
			}
		}
	}

	if len(chunkMap) == 0 {
		return nil, nil
	}

	hashes := make([]string, 0, len(chunkMap))
	for hash := range chunkMap {
		hashes = append(hashes, hash)
	}
	sort.Strings(hashes)

	index, err := buildWSHashIndexCSV(hashes)
	if err != nil {
		return nil, err
	}

	content := make([]byte, 0, len(hashes)*4096)
	for _, hash := range hashes {
		content = append(content, chunkMap[hash]...)
	}

	source := &WorkingSetContentSource{Content: content, Index: index, CompressedSizeBytes: -1, IsCompressed: false}
	mgr.warnWSRecordingForCoalescedSharedWS(imageName)
	if imageName == "" {
		mgr.wsBaseCache = source
	} else {
		mgr.wsImageCache.Store(imageName, source)
	}

	return source, nil
}

func (mgr *SnapshotManager) warnWSRecordingForCoalescedSharedWS(imageName string) {
	if !mgr.wsRecording {
		return
	}

	mgr.wsWarnOnce.Do(func() {
		target := wsBaseRootfsKey
		if imageName != "" {
			target = imageName
		}
		log.Warnf("wsRecording=true while loading coalesced shared working set source (%s); coalesced shared WS is treated as immutable and will not be updated after upload", target)
	})
}

func (mgr *SnapshotManager) getOptionalSharedFile(localPath string, objectKey string) ([]byte, error) {
	if stat, err := os.Stat(localPath); err == nil && stat != nil {
		data, readErr := os.ReadFile(localPath)
		if readErr == nil {
			return data, nil
		}
	}

	if mgr.storage == nil {
		return nil, nil
	}

	exists, err := mgr.storage.Exists(objectKey)
	if err != nil {
		return nil, errors.Wrapf(err, "checking shared object %s", objectKey)
	}
	if !exists {
		return nil, nil
	}

	data, err := mgr.storage.DownloadObject(objectKey)
	if err != nil {
		return nil, errors.Wrapf(err, "downloading shared object %s", objectKey)
	}

	if err := os.MkdirAll(filepath.Dir(localPath), os.ModePerm); err == nil {
		_ = os.WriteFile(localPath, data, 0644)
	}

	return data, nil
}

func (mgr *SnapshotManager) GetWorkingSetPages(snap *Snapshot) ([]byte, error) {
	return mgr.GetSnapshotFileContent(snap, snap.GetWSFilePath())
}

func (mgr *SnapshotManager) GetWorkingSetPagesManaged(snap *Snapshot) ([]byte, func(), error) {
	return mgr.GetSnapshotFileContentManaged(snap, snap.GetWSFilePath())
}

func (mgr *SnapshotManager) GetWorkingSetPagesManagedContext(ctx context.Context, snap *Snapshot) ([]byte, func(), error) {
	if !mgr.compression.WorkingSet {
		return mgr.GetWorkingSetPagesManaged(snap)
	}
	data, err := mgr.readWSMetadataContext(ctx, snap, snap.GetWSFilePath())
	return data, func() {}, err
}

func (mgr *SnapshotManager) GetUffdMemoryContent(snap *Snapshot, lazy bool) ([]byte, error) {
	if lazy {
		return mgr.GetSnapshotFileContent(snap, snap.GetRecipeFilePath())
	}
	return mgr.GetSnapshotFileContent(snap, snap.GetMemFilePath())
}

func (mgr *SnapshotManager) GetUffdMemoryContentManaged(snap *Snapshot, lazy bool) ([]byte, func(), error) {
	if lazy {
		return mgr.GetSnapshotFileContentManaged(snap, snap.GetRecipeFilePath())
	}
	return mgr.GetSnapshotFileContentManaged(snap, snap.GetMemFilePath())
}

func (mgr *SnapshotManager) GetWorkingSetContentManaged(snap *Snapshot) ([]byte, func(), int64, bool, error) {
	return mgr.GetWorkingSetContentManagedContext(context.Background(), snap)
}

func (mgr *SnapshotManager) GetWorkingSetContentManagedContext(ctx context.Context, snap *Snapshot) ([]byte, func(), int64, bool, error) {
	path := snap.GetWSPrivateContentFilePath()
	if mgr.securityMode == SecurityModeFull {
		path = snap.GetWSContentFilePath()
	}
	if mgr.compression.WorkingSet {
		data, release, size, err := mgr.getWorkingSetPathManagedContext(ctx, snap, path)
		return data, release, size, err == nil, err
	}
	data, release, err := mgr.GetSnapshotFileContentManaged(snap, path)
	if err != nil && mgr.securityMode != SecurityModeFull {
		release()
		data, release, err = mgr.GetSnapshotFileContentManaged(snap, snap.GetWSContentFilePath())
	}
	if err != nil {
		return nil, release, -1, false, err
	}
	decoded, compressed, err := decompressWorkingSetContentIfNeeded(data)
	if err != nil {
		return nil, release, -1, compressed, errors.Wrap(err, "decompressing working set content")
	}
	return decoded, release, int64(len(data)), compressed, nil
}

func (mgr *SnapshotManager) GetWorkingSetContentSourcesManaged(snap *Snapshot) (*WorkingSetContentSources, func(), error) {
	return mgr.GetWorkingSetContentSourcesManagedContext(context.Background(), snap)
}

func (mgr *SnapshotManager) GetWorkingSetContentSourcesManagedContext(ctx context.Context, snap *Snapshot) (*WorkingSetContentSources, func(), error) {
	if mgr.securityMode == SecurityModeFull {
		return nil, func() {}, nil
	}

	privateContent, privateContentRelease, privateCompressedSize, privateCompressed, err := mgr.GetWorkingSetContentManagedContext(ctx, snap)
	if err != nil {
		privateContentRelease()
		if mgr.RequiresCompressedWorkingSet(snap) || privateCompressed {
			return nil, func() {}, errors.Wrap(err, "loading private working set")
		}
		privateContent = nil
		privateContentRelease = func() {}
	}

	var privateIndex []byte
	privateIndexRelease := func() {}
	if mgr.compression.WorkingSet {
		privateIndex, err = mgr.readWSMetadataContext(ctx, snap, snap.GetWSPrivateIndexFilePath())
	} else {
		privateIndex, privateIndexRelease, err = mgr.GetSnapshotFileContentManaged(snap, snap.GetWSPrivateIndexFilePath())
	}
	if err != nil {
		if mgr.RequiresCompressedWorkingSet(snap) {
			combineReleaseFuncs(privateContentRelease, privateIndexRelease)()
			return nil, func() {}, fmt.Errorf("required private WS index: %w", err)
		}
		privateIndex = nil
		privateIndexRelease = func() {}
	}

	baseSource, err := mgr.getSharedWSSource("")
	if err != nil {
		combineReleaseFuncs(privateContentRelease, privateIndexRelease)()
		return nil, func() {}, err
	}

	var imageSource *WorkingSetContentSource
	if mgr.sharesImagePages() {
		imageSource, err = mgr.getSharedWSSource(normalizeImageName(snap.GetImage()))
		if err != nil {
			combineReleaseFuncs(privateContentRelease, privateIndexRelease)()
			return nil, func() {}, err
		}
	}

	releaseFn := combineReleaseFuncs(privateContentRelease, privateIndexRelease)

	if len(privateContent) == 0 && len(privateIndex) == 0 && baseSource == nil && imageSource == nil {
		return nil, releaseFn, nil
	}

	sources := &WorkingSetContentSources{
		Private: WorkingSetContentSource{
			Content:             privateContent,
			Index:               privateIndex,
			CompressedSizeBytes: privateCompressedSize,
			IsCompressed:        privateCompressed,
		},
	}
	if baseSource != nil {
		sources.BaseRootfs = *baseSource
	}
	if imageSource != nil {
		sources.Image = *imageSource
	}

	return sources, releaseFn, nil
}

type captureReadCloser struct {
	io.Reader
	closer io.Closer
}

func (reader *captureReadCloser) Close() error {
	return reader.closer.Close()
}

type fixedSliceWriter struct {
	data []byte
	pos  int
}

func (writer *fixedSliceWriter) Write(data []byte) (int, error) {
	if len(data) > len(writer.data)-writer.pos {
		return 0, io.ErrShortBuffer
	}
	copy(writer.data[writer.pos:], data)
	writer.pos += len(data)
	return len(data), nil
}

func (mgr *SnapshotManager) GetSnapshotFileContent(snap *Snapshot, localPath string) ([]byte, error) {
	return mgr.getFileContent(snap.GetId(), localPath)
}

func (mgr *SnapshotManager) GetSnapshotFileContentManaged(snap *Snapshot, localPath string) ([]byte, func(), error) {
	return mgr.getFileContentManaged(snap.GetId(), localPath)
}

func (mgr *SnapshotManager) getFileContent(revision, localPath string) ([]byte, error) {
	if stat, err := os.Stat(localPath); err == nil && stat != nil {
		data, err := os.ReadFile(localPath)
		if err == nil {
			mgr.registerWorkingSetAccessForPath(localPath)
			return data, nil
		}
		log.Warnf("Failed to read local file %s: %v", localPath, err)
	}

	if mgr.storage == nil {
		return nil, errors.Errorf("file %s not found locally and remote storage is not configured", localPath)
	}

	objectKey := mgr.getObjectKey(revision, filepath.Base(localPath))
	data, err := mgr.storage.DownloadObject(objectKey)
	if err != nil {
		return nil, errors.Wrapf(err, "downloading object %s for fast download", objectKey)
	}

	if !mgr.cleanChunks {
		go func(path string, content []byte) {
			dir := filepath.Dir(path)
			if _, err := os.Stat(dir); os.IsNotExist(err) {
				if err := os.MkdirAll(dir, os.ModePerm); err != nil {
					log.Warnf("Failed to create directory %s for background persist: %v", dir, err)
					return
				}
			}
			if err := os.WriteFile(path, content, 0644); err != nil {
				log.Warnf("Failed to write file %s in background: %v", path, err)
				return
			}
			mgr.registerWorkingSetAccessForPath(path)
		}(localPath, data)
	}

	return data, nil
}

func (mgr *SnapshotManager) getFileContentManaged(revision, localPath string) ([]byte, func(), error) {
	if stat, err := os.Stat(localPath); err == nil && stat != nil {
		if stat.Size() == 0 {
			mgr.registerWorkingSetAccessForPath(localPath)
			return []byte{}, func() {}, nil
		}

		file, openErr := os.Open(localPath)
		if openErr != nil {
			log.Warnf("Failed to open local file %s for mmap: %v", localPath, openErr)
		} else {
			mapped, mmapErr := unix.Mmap(int(file.Fd()), 0, int(stat.Size()), unix.PROT_READ, unix.MAP_PRIVATE)
			if closeErr := file.Close(); closeErr != nil {
				log.Warnf("Failed to close file descriptor for %s after mmap attempt: %v", localPath, closeErr)
			}
			if mmapErr == nil {
				mgr.registerWorkingSetAccessForPath(localPath)
				var once sync.Once
				releaseFn := func() {
					once.Do(func() {
						if unmapErr := unix.Munmap(mapped); unmapErr != nil {
							log.Warnf("Failed to munmap local file %s: %v", localPath, unmapErr)
						}
					})
				}
				return mapped, releaseFn, nil
			}
			log.Warnf("Failed to mmap local file %s: %v", localPath, mmapErr)
		}

		data, readErr := os.ReadFile(localPath)
		if readErr == nil {
			mgr.registerWorkingSetAccessForPath(localPath)
			return data, func() {}, nil
		}
		log.Warnf("Failed to read local file %s after mmap fallback: %v", localPath, readErr)
	}

	if mgr.storage == nil {
		return nil, func() {}, errors.Errorf("file %s not found locally and remote storage is not configured", localPath)
	}

	objectKey := mgr.getObjectKey(revision, filepath.Base(localPath))
	data, err := mgr.storage.DownloadObject(objectKey)
	if err != nil {
		return nil, func() {}, errors.Wrapf(err, "downloading object %s for fast download", objectKey)
	}

	if !mgr.cleanChunks {
		go func(path string, content []byte) {
			dir := filepath.Dir(path)
			if _, err := os.Stat(dir); os.IsNotExist(err) {
				if err := os.MkdirAll(dir, os.ModePerm); err != nil {
					log.Warnf("Failed to create directory %s for background persist: %v", dir, err)
					return
				}
			}
			if err := os.WriteFile(path, content, 0644); err != nil {
				log.Warnf("Failed to write file %s in background: %v", path, err)
				return
			}
			mgr.registerWorkingSetAccessForPath(path)
		}(localPath, data)
	}

	return data, func() {}, nil
}

func (mgr *SnapshotManager) isWorkingSetCacheFile(localPath string) bool {
	name := filepath.Base(localPath)
	for _, candidate := range workingSetCacheFileNames() {
		if name == candidate {
			return true
		}
	}
	return false
}

func workingSetCacheFileNames() []string {
	return []string{
		"working_set_pages",
		"working_set_pages_content",
		"working_set_pages_content.zstd.frames",
		"working_set_pages_content.zstd.json",
		"working_set_pages_content.zstd.streams",
		"working_set_pages_content.zstd.streams.json",
		"working_set_pages_content_private",
		"working_set_pages_content_private.zstd.frames",
		"working_set_pages_content_private.zstd.json",
		"working_set_pages_content_private.zstd.streams",
		"working_set_pages_content_private.zstd.streams.json",
		"working_set_pages_index_private",
	}
}

func (mgr *SnapshotManager) registerWorkingSetAccessForPath(localPath string) {
	if !mgr.isWorkingSetCacheFile(localPath) {
		return
	}

	revision := filepath.Base(filepath.Dir(localPath))
	if revision == "" || revision == "." || isChunkNamespace(revision) || revision == wsSharedPrefix {
		return
	}

	if err := mgr.wsRegistry.AddAccess(revision); err != nil {
		log.Warnf("failed to register working-set access for revision %s: %v", revision, err)
	}
}

func (mgr *SnapshotManager) getWorkingSetSizeInChunks(revision string) uint64 {
	snapDir := filepath.Join(mgr.baseFolder, revision)
	var totalSize uint64
	for _, name := range workingSetCacheFileNames() {
		if !hasCommittedStreamCompanion(snapDir, name) {
			continue
		}
		path := filepath.Join(snapDir, name)
		if stat, err := os.Stat(path); err == nil && stat != nil && stat.Size() > 0 {
			totalSize += uint64(stat.Size())
		}
	}

	if totalSize == 0 {
		return 0
	}

	unit := mgr.chunkSize
	if unit == 0 {
		unit = 4096
	}

	return (totalSize + unit - 1) / unit
}

func (mgr *SnapshotManager) removeWorkingSetFiles(revision string) error {
	// Caller holds deletionLock exclusively (including eviction's stats lock).
	mgr.streamEpoch(revision).Add(1)
	snapDir := filepath.Join(mgr.baseFolder, revision)
	var firstErr error
	for _, name := range workingSetCacheFileNames() {
		path := filepath.Join(snapDir, name)
		if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
			if firstErr == nil {
				firstErr = err
			}
		}
	}

	return firstErr
}

// SnapshotExists checks if all required snapshot files exist in remote storage
func (mgr *SnapshotManager) SnapshotExists(revision string) (bool, error) {
	log.Infof("[SnapshotExists] Checking snapshot existence for revision=%s", revision)

	// Create a temporary snapshot to get the expected file names
	snap := NewSnapshot(revision, mgr.baseFolder, "")
	requiredFiles := []string{
		filepath.Base(snap.GetSnapshotFilePath()),
		filepath.Base(snap.GetInfoFilePath()),
	}

	log.Infof("[SnapshotExists] Required files for revision=%s: %v", revision, requiredFiles)

	// Check each file exists
	for _, fileName := range requiredFiles {
		objectKey := mgr.getObjectKey(revision, fileName)
		log.Infof("[SnapshotExists] Checking existence of object key=%s", objectKey)

		exists, err := mgr.storage.Exists(objectKey)
		if err != nil {
			log.Errorf("[SnapshotExists] Error checking file=%s for revision=%s: %v",
				fileName, revision, err)
			return false, errors.Wrapf(err, "checking if file %s exists for snapshot %s", fileName, revision)
		}

		if !exists {
			log.Warnf("[SnapshotExists] File missing: %s (objectKey=%s) for revision=%s",
				fileName, objectKey, revision)
			return false, nil
		}

		log.Infof("[SnapshotExists] File present: %s (objectKey=%s)", fileName, objectKey)
	}

	log.Infof("[SnapshotExists] All required snapshot files exist for revision=%s", revision)
	return true, nil
}

// Helper function to construct object keys (you may need to adjust this based on your key structure)
func (mgr *SnapshotManager) getObjectKey(revision, fileName string) string {
	if isChunkNamespace(revision) {
		return fmt.Sprintf("%s/%s/%s", revision, fileName[:2], fileName)
	}
	return fmt.Sprintf("%s/%s", revision, fileName)
}

func (mgr *SnapshotManager) getChunkAliasObjectKey() string {
	return fmt.Sprintf("%s/%s", chunkPrefix, chunkAliasFile)
}

func (mgr *SnapshotManager) getChunkAliasLocalPath() string {
	return filepath.Join(mgr.baseFolder, chunkPrefix, chunkAliasFile)
}

func (mgr *SnapshotManager) ResolveChunkName(requestedHash string) string {
	if mgr.compression.Chunks || mgr.securityMode == SecurityModeNoImageSharing {
		return requestedHash
	}
	return mgr.resolveChunkAlias(requestedHash)
}

func (mgr *SnapshotManager) resolveChunkAlias(requestedHash string) string {
	mgr.chunkAliasMu.RLock()
	defer mgr.chunkAliasMu.RUnlock()

	current := requestedHash
	visited := map[string]bool{current: true}
	for {
		next, ok := mgr.chunkAliases[current]
		if !ok || next == "" || next == current {
			return current
		}
		if visited[next] {
			return current
		}
		visited[next] = true
		current = next
	}
}

func (mgr *SnapshotManager) recordChunkAlias(requestedHash, canonicalHash string) {
	if requestedHash == "" || canonicalHash == "" || requestedHash == canonicalHash {
		return
	}

	mgr.chunkAliasMu.Lock()
	defer mgr.chunkAliasMu.Unlock()

	if current, ok := mgr.chunkAliases[requestedHash]; ok && current == canonicalHash {
		return
	}
	mgr.chunkAliases[requestedHash] = canonicalHash
	mgr.chunkAliasesDirty = true
}

func (mgr *SnapshotManager) loadChunkAliasMapFromBytes(data []byte) error {
	decoded := make(map[string]string)
	if len(data) > 0 {
		if err := json.Unmarshal(data, &decoded); err != nil {
			return err
		}
	}

	mgr.chunkAliasMu.Lock()
	defer mgr.chunkAliasMu.Unlock()
	mgr.chunkAliases = decoded
	mgr.chunkAliasesDirty = false
	return nil
}

func (mgr *SnapshotManager) RefreshChunkAliasMapFromRemote() error {
	localPath := mgr.getChunkAliasLocalPath()
	if data, err := os.ReadFile(localPath); err == nil {
		if loadErr := mgr.loadChunkAliasMapFromBytes(data); loadErr != nil {
			return errors.Wrapf(loadErr, "parsing local chunk alias map")
		}
	}

	if mgr.storage == nil {
		return nil
	}

	objectKey := mgr.getChunkAliasObjectKey()
	exists, err := mgr.storage.Exists(objectKey)
	if err != nil {
		return errors.Wrapf(err, "checking chunk alias map existence")
	}
	if !exists {
		return nil
	}

	data, err := mgr.storage.DownloadObject(objectKey)
	if err != nil {
		return errors.Wrapf(err, "downloading chunk alias map")
	}
	if err := mgr.loadChunkAliasMapFromBytes(data); err != nil {
		return errors.Wrapf(err, "parsing remote chunk alias map")
	}

	if mkErr := os.MkdirAll(filepath.Dir(localPath), os.ModePerm); mkErr == nil {
		_ = os.WriteFile(localPath, data, 0644)
	}

	return nil
}

func (mgr *SnapshotManager) UploadChunkAliasMap() error {
	mgr.chunkAliasMu.Lock()
	defer mgr.chunkAliasMu.Unlock()
	if !mgr.chunkAliasesDirty {
		return nil
	}
	payload, err := json.Marshal(mgr.chunkAliases)
	if err != nil {
		return errors.Wrapf(err, "serializing chunk alias map")
	}

	localPath := mgr.getChunkAliasLocalPath()
	if mkErr := os.MkdirAll(filepath.Dir(localPath), os.ModePerm); mkErr == nil {
		if writeErr := os.WriteFile(localPath, payload, 0644); writeErr != nil {
			log.Warnf("failed writing local chunk alias map: %v", writeErr)
		}
	}

	if mgr.storage != nil {
		if err := mgr.storage.UploadObject(mgr.getChunkAliasObjectKey(), bytes.NewReader(payload), int64(len(payload))); err != nil {
			return errors.Wrapf(err, "uploading chunk alias map")
		}
	}

	mgr.chunkAliasesDirty = false
	return nil
}

func (mgr *SnapshotManager) IsChunkSensitive(hash [16]byte, image string) bool {
	switch mgr.securityMode {
	case SecurityModeFull:
		return true
	case SecurityModePartial:
		return isHashSensitiveChunk(hash, image)
	case SecurityModeNoImageSharing:
		return image != "" && !mgr.isBaseRootfsChunk(hash)
	default:
		return false
	}
}

// EnsureRemoteSnapshotChunked converts an existing remote snapshot to chunked format in-place.
// If recipe_file already exists, hashes may be rewritten based on current security mode.
// If recipe_file is missing, the method derives recipe/chunks from mem_file.
func (mgr *SnapshotManager) EnsureRemoteSnapshotChunked(revision string) error {
	if !mgr.chunking {
		return errors.New("chunking must be enabled to convert remote snapshots")
	}
	if mgr.storage == nil {
		return errors.New("storage backend is not configured")
	}

	infoKey := mgr.getObjectKey(revision, "info_file")
	infoData, err := mgr.storage.DownloadObject(infoKey)
	if err != nil {
		return errors.Wrapf(err, "downloading info_file for %s", revision)
	}

	var tempSnap Snapshot
	if decodeErr := gob.NewDecoder(bytes.NewReader(infoData)).Decode(&tempSnap); decodeErr != nil {
		return errors.Wrapf(decodeErr, "decoding info_file for %s", revision)
	}

	recipeKey := mgr.getObjectKey(revision, "recipe_file")
	recipeData, err := mgr.storage.DownloadObject(recipeKey)
	if err != nil {
		return mgr.convertRemoteUnchunkedSnapshot(revision, tempSnap.Image)
	}

	if mgr.compression.Chunks || mgr.securityMode == SecurityModeNoImageSharing || mgr.securityMode == SecurityModeFullDedup {
		return mgr.rekeyRemoteRecipe(revision, tempSnap.Image, recipeData)
	}
	return mgr.rewriteRemoteRecipeForSecurityMode(revision, tempSnap.Image, recipeData)
}

// EnsureRemoteSnapshotChunkRepresentation materializes the configured physical
// representation for every chunk referenced by an already chunked snapshot
// without changing the snapshot's recipe.  This is the matched-codec path: the
// provenance policy and its derived chunk keys were fixed when the raw corpus
// was created, so recomputing them here could salt private keys a second time
// or reclassify image pages with a different image inventory.
func (mgr *SnapshotManager) EnsureRemoteSnapshotChunkRepresentation(revision string) error {
	if !mgr.chunking {
		return errors.New("chunking must be enabled to convert remote snapshot chunks")
	}
	if mgr.storage == nil {
		return errors.New("storage backend is not configured")
	}
	if !mgr.compression.Chunks {
		return errors.New("chunk compression must be enabled to materialize a compressed representation")
	}

	recipeKey := mgr.getObjectKey(revision, "recipe_file")
	recipeData, err := mgr.storage.DownloadObject(recipeKey)
	if err != nil {
		return errors.Wrapf(err, "downloading recipe_file for %s", revision)
	}
	if len(recipeData)%md5.Size != 0 {
		return fmt.Errorf("recipe_file for %s has invalid length %d", revision, len(recipeData))
	}

	seen := make(map[string]struct{}, len(recipeData)/md5.Size)
	for offset := 0; offset < len(recipeData); offset += md5.Size {
		hash := hex.EncodeToString(recipeData[offset : offset+md5.Size])
		if _, ok := seen[hash]; ok {
			continue
		}
		seen[hash] = struct{}{}

		compressedKey := mgr.getObjectKey(mgr.activeChunkPrefix(), hash)
		exists, existsErr := mgr.storage.Exists(compressedKey)
		if existsErr != nil {
			return errors.Wrapf(existsErr, "checking compressed chunk %s", hash)
		}
		if exists {
			continue
		}

		raw, downloadErr := mgr.downloadRawChunkForConversion(hash)
		if downloadErr != nil {
			return errors.Wrapf(downloadErr, "downloading recipe-referenced raw chunk %s", hash)
		}
		stored, encodeErr := mgr.encodeChunkRepresentation(raw)
		if encodeErr != nil {
			return errors.Wrapf(encodeErr, "compressing recipe-referenced chunk %s", hash)
		}
		if uploadErr := mgr.storage.UploadObject(compressedKey, bytes.NewReader(stored), int64(len(stored))); uploadErr != nil {
			return errors.Wrapf(uploadErr, "uploading compressed chunk %s", hash)
		}
	}

	return nil
}

func (mgr *SnapshotManager) rewriteRemoteRecipeForSecurityMode(revision, image string, recipeData []byte) error {
	newRecipe := make([]byte, len(recipeData))
	copy(newRecipe, recipeData)

	modified := false
	for i := 0; i < len(recipeData); i += md5.Size {
		if i+md5.Size > len(recipeData) {
			break
		}

		var currentHash [md5.Size]byte
		copy(currentHash[:], recipeData[i:i+md5.Size])

		if !mgr.IsChunkSensitive(currentHash, image) {
			continue
		}
		targetHash := md5.Sum(append(currentHash[:], []byte(revision)...))
		mgr.recordChunkAlias(hex.EncodeToString(targetHash[:]), hex.EncodeToString(currentHash[:]))
		copy(newRecipe[i:i+md5.Size], targetHash[:])
		modified = true
	}

	if !modified {
		return nil
	}

	recipeKey := mgr.getObjectKey(revision, "recipe_file")
	if err := mgr.storage.UploadObject(recipeKey, bytes.NewReader(newRecipe), int64(len(newRecipe))); err != nil {
		return errors.Wrapf(err, "uploading updated recipe for %s", revision)
	}

	// if err := mgr.UploadChunkAliasMap(); err != nil {
	// 	return err
	// }

	return nil
}

// Rekey from content so conversion also works on previously salted recipes,
// including recipes copied from another revision.
func (mgr *SnapshotManager) rekeyRemoteRecipe(revision, image string, recipe []byte) error {
	if len(recipe)%md5.Size != 0 {
		return fmt.Errorf("recipe_file for %s has invalid length %d", revision, len(recipe))
	}

	newRecipe := make([]byte, len(recipe))
	rekeyed := make(map[[md5.Size]byte][md5.Size]byte)
	for offset := 0; offset < len(recipe); offset += md5.Size {
		oldHash := [md5.Size]byte(recipe[offset : offset+md5.Size])
		newHash, seen := rekeyed[oldHash]
		if !seen {
			source := hex.EncodeToString(oldHash[:])
			content, err := mgr.downloadRawChunkForConversion(source)
			if err != nil {
				return errors.Wrapf(err, "reading chunk %s for %s", source, revision)
			}
			raw := content
			if mgr.encryption {
				raw, err = EncryptData(content, make([]byte, len(content)), EncryptionKey[:16])
				if err != nil {
					return errors.Wrapf(err, "decrypting chunk %s for %s", source, revision)
				}
			}
			newHash = mgr.DeriveChunkHash(raw, revision, image)
			target := hex.EncodeToString(newHash[:])
			if err := mgr.materializeChunk(target, content); err != nil {
				return err
			}
			rekeyed[oldHash] = newHash
		}
		copy(newRecipe[offset:offset+md5.Size], newHash[:])
	}
	if bytes.Equal(recipe, newRecipe) {
		return nil
	}

	return mgr.storage.UploadObject(mgr.getObjectKey(revision, "recipe_file"), bytes.NewReader(newRecipe), int64(len(newRecipe)))
}

func (mgr *SnapshotManager) downloadRawChunkForConversion(hash string) ([]byte, error) {
	read := func(name string) ([]byte, error) {
		if mgr.compression.Chunks {
			stored, err := mgr.storage.DownloadObject(mgr.getObjectKey(mgr.activeChunkPrefix(), name))
			if err == nil {
				return mgr.decodeChunkRepresentation(stored)
			}
		}
		return mgr.storage.DownloadObject(mgr.getObjectKey(chunkPrefix, name))
	}
	raw, err := read(hash)
	if err != nil {
		if alias := mgr.resolveChunkAlias(hash); alias != hash {
			return read(alias)
		}
	}
	return raw, err
}

func (mgr *SnapshotManager) materializeChunk(hash string, content []byte) error {
	key := mgr.getObjectKey(mgr.activeChunkPrefix(), hash)
	exists, err := mgr.storage.Exists(key)
	if err != nil {
		return errors.Wrapf(err, "checking converted chunk %s", key)
	}
	if exists {
		return nil
	}
	stored, err := mgr.encodeChunkRepresentation(content)
	if err != nil {
		return errors.Wrapf(err, "compressing converted chunk %s", key)
	}
	return mgr.storage.UploadObject(key, bytes.NewReader(stored), int64(len(stored)))
}

func (mgr *SnapshotManager) convertRemoteUnchunkedSnapshot(revision, image string) error {
	memKey := mgr.getObjectKey(revision, "mem_file")
	memData, err := mgr.storage.DownloadObject(memKey)
	if err != nil {
		return errors.Wrapf(err, "downloading mem_file for %s", revision)
	}

	recipe, _, err := mgr.uploadChunkedMemoryContent(bytes.NewReader(memData), revision, image, false)
	if err != nil {
		return errors.Wrapf(err, "uploading chunked content for %s", revision)
	}

	recipeKey := mgr.getObjectKey(revision, "recipe_file")
	if err := mgr.storage.UploadObject(recipeKey, bytes.NewReader(recipe), int64(len(recipe))); err != nil {
		return errors.Wrapf(err, "uploading recipe_file for %s", revision)
	}

	if err := mgr.UploadChunkAliasMap(); err != nil {
		return err
	}

	return nil
}
