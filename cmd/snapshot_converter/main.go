package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	log "github.com/sirupsen/logrus"
	"github.com/vhive-serverless/vhive/snapshotting"
	"github.com/vhive-serverless/vhive/storage"
)

type ksvcList struct {
	Items []struct {
		Metadata struct {
			Name string `json:"name"`
		} `json:"metadata"`
	} `json:"items"`
}

// rawSnapshotSource keeps the original memory images in their source bucket.
// Converted metadata, chunks, and working sets are written to the destination.
type rawSnapshotSource struct {
	storage.ObjectStorage
	source storage.ObjectStorage
}

func (s rawSnapshotSource) DownloadObject(key string) ([]byte, error) {
	if strings.HasSuffix(key, "/mem_file") {
		return s.source.DownloadObject(key)
	}
	return s.ObjectStorage.DownloadObject(key)
}

func copyRawMetadata(source, target storage.ObjectStorage, revision string, files ...string) error {
	for _, file := range files {
		key := revision + "/" + file
		data, err := source.DownloadObject(key)
		if err != nil {
			return fmt.Errorf("read %s: %w", key, err)
		}
		if err := target.UploadObject(key, bytes.NewReader(data), int64(len(data))); err != nil {
			return fmt.Errorf("copy %s: %w", key, err)
		}
	}
	return nil
}

func functionType(revision string) string {
	idx := strings.LastIndex(revision, "-")
	if idx <= 0 || idx == len(revision)-1 || strings.HasPrefix(revision, "cold") {
		return revision
	}
	return revision[:idx]
}

func chooseRepresentativeByType(revisions map[string]bool) map[string]string {
	typeToRep := make(map[string]string)
	for rev := range revisions {
		fnType := functionType(rev)
		current, exists := typeToRep[fnType]
		if !exists || rev < current {
			typeToRep[fnType] = rev
		}
	}
	return typeToRep
}

func listKnativeServices() ([]string, error) {
	cmd := exec.Command("kubectl", "get", "ksvc", "-A", "-o", "json")
	out, err := cmd.Output()
	if err != nil {
		return nil, err
	}

	var parsed ksvcList
	if err := json.Unmarshal(out, &parsed); err != nil {
		return nil, fmt.Errorf("parse ksvc list: %w", err)
	}

	names := make([]string, 0, len(parsed.Items))
	for _, item := range parsed.Items {
		name := strings.TrimSpace(item.Metadata.Name)
		nameComponents := strings.Split(name, "-")
		name = strings.Join(nameComponents[:len(nameComponents)-1], "-") // replace dots with dashes to match revision naming
		if name != "" {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	return names, nil
}

func copyRevisionObjects(st storage.ObjectStorage, srcRevision, dstRevision string) error {
	prefix := srcRevision + "/"
	objects, err := st.ListObjects(prefix, true)
	if err != nil {
		return fmt.Errorf("list objects for %s: %w", srcRevision, err)
	}

	for _, srcKey := range objects {
		if !strings.HasPrefix(srcKey, prefix) {
			continue
		}
		suffix := strings.TrimPrefix(srcKey, prefix)
		if suffix == "" || suffix == "mem_file" {
			continue
		}

		dstKey := dstRevision + "/" + suffix
		data, dlErr := st.DownloadObject(srcKey)
		if dlErr != nil {
			return fmt.Errorf("download source object %s: %w", srcKey, dlErr)
		}
		if upErr := st.UploadObject(dstKey, bytes.NewReader(data), int64(len(data))); upErr != nil {
			return fmt.Errorf("upload copied object %s: %w", dstKey, upErr)
		}
	}

	return nil
}

func main() {
	minioURL := flag.String("minioURL", "10.0.1.1:9000", "MinIO URL")
	minioAccessKey := flag.String("minioAccessKey", "minio", "MinIO Access Key")
	minioSecretKey := flag.String("minioSecretKey", "minio123", "MinIO Secret Key")
	bucketName := flag.String("bucket", "snapshots", "MinIO bucket name")
	sourceBucket := flag.String("sourceBucket", "", "Read raw snapshots from a separate MinIO bucket")
	revisionsFile := flag.String("revisions", "", "Convert exactly the snapshot names in this file, one per line")
	targetMode := flag.String("mode", snapshotting.SecurityModeNone, "Target security mode: "+snapshotting.SecurityModes)
	encryption := flag.Bool("encryption", false, "Use encryption")
	baseDir := flag.String("baseDir", "/tmp", "Base directory containing images folder")
	wsCoalescing := flag.Bool("wsCoalescing", false, "Enable WS coalescing")
	wsCompression := flag.Bool("wsCompression", false, "Store coalesced private/full working sets as eight independent Zstd streams")
	chunkCompression := flag.Bool("chunkCompression", false, "Store each snapshot memory chunk as an independent Zstd frame")
	zstdLevel := flag.Int("zstdLevel", snapshotting.DefaultZstdLevel, "Zstd compression level")
	zstdWSLayout := flag.String("zstdWSLayout", snapshotting.DefaultCompressionConfig().WSLayout, "Coalesced working set layout (streams8-v1)")
	zstdFetchers := flag.Int("zstdFetchers", snapshotting.DefaultZstdFetchers, "Working set stream fetcher count (must be 8)")
	wsRecording := flag.Bool("wsRecording", false, "Enable WS recording")
	chunkSize := flag.Uint64("chunkSize", 4096, "Chunk size for chunking")
	workers := flag.Int("workers", runtime.NumCPU(), "Number of concurrent snapshot workers")
	preserveRecipe := flag.Bool("preserveRecipe", false, "Preserve existing chunk recipe hashes while materializing Zstd chunks")
	lazy := flag.Bool("lazy", false, "Convert working sets directly from chunk recipes")
	flag.Parse()

	*targetMode = snapshotting.NormalizeSecurityMode(*targetMode)
	if !snapshotting.IsValidSecurityMode(*targetMode) {
		log.Fatalf("Invalid snapshot security mode %q. Expected one of: %s", *targetMode, snapshotting.SecurityModes)
	}
	if *targetMode == snapshotting.SecurityModeFullDedup && *wsCoalescing {
		log.Fatal("full-dedup requires -wsCoalescing=false because coalesced working-set objects are revision-scoped")
	}
	if *wsCompression && !*wsCoalescing {
		log.Fatal("-wsCompression requires -wsCoalescing")
	}
	if *preserveRecipe && !*chunkCompression {
		log.Fatal("-preserveRecipe requires -chunkCompression")
	}

	log.SetLevel(log.DebugLevel)

	minioClient, err := minio.New(*minioURL, &minio.Options{
		Creds:  credentials.NewStaticV4(*minioAccessKey, *minioSecretKey, ""),
		Secure: false,
	})
	if err != nil {
		log.Fatalf("Failed to initialize MinIO client: %v", err)
	}

	destination, err := storage.NewMinioStorage(minioClient, *bucketName)
	if err != nil {
		log.Fatalf("Failed to initialize storage: %v", err)
	}
	var st storage.ObjectStorage = destination
	var source storage.ObjectStorage
	if *sourceBucket != "" {
		if *sourceBucket == *bucketName || *revisionsFile == "" || *preserveRecipe {
			log.Fatal("-sourceBucket requires a distinct destination, -revisions, and raw memory images")
		}
		raw, err := storage.NewMinioStorage(minioClient, *sourceBucket)
		if err != nil {
			log.Fatalf("Failed to initialize source storage: %v", err)
		}
		source = raw
		st = rawSnapshotSource{ObjectStorage: destination, source: source}
		if err := copyRawMetadata(source, destination, "base", "info_file", "snap_file"); err != nil {
			log.Fatalf("Failed preparing base snapshot: %v", err)
		}
	}

	if *chunkSize == 0 {
		log.Fatalf("chunkSize must be greater than 0")
	}
	if *workers < 1 {
		*workers = 1
	}

	// Initialize SnapshotManager to load chunk info
	smBase := filepath.Join(*baseDir, "snapshots")
	// Conversion writes durable chunks directly to MinIO. Avoid recreating a
	// local per-chunk cache when reading them back to build working sets.
	mgr := snapshotting.NewSnapshotManager(smBase, st, true, false, *lazy, false, *wsCoalescing, *wsRecording, *chunkSize, 128*1024*1024, *targetMode, 1, *encryption, true)
	if err := mgr.ConfigureCompression(snapshotting.CompressionConfig{
		WorkingSet: *wsCompression,
		Chunks:     *chunkCompression,
		Codec:      snapshotting.CompressionCodecZstd,
		Level:      *zstdLevel,
		WSLayout:   *zstdWSLayout,
		Fetchers:   *zstdFetchers,
	}); err != nil {
		log.Fatalf("Invalid snapshot compression configuration: %v", err)
	}
	log.Info("Waiting for snapshot manager to initialize chunks...")
	mgr.WaitForInit()
	defer func() {
		if err := mgr.UploadChunkAliasMap(); err != nil {
			log.Warnf("Failed uploading chunk alias map after conversion: %v", err)
		} else {
			log.Info("Uploaded chunk alias map for private chunk deduplication")
		}
	}()

	convert := mgr.EnsureRemoteSnapshotChunked
	if *preserveRecipe {
		convert = mgr.EnsureRemoteSnapshotChunkRepresentation
	}

	log.Infof("Preparing base snapshot chunks...")
	if err := convert("base"); err != nil {
		if *preserveRecipe || source != nil {
			log.Fatalf("Failed to materialize the base snapshot chunks: %v", err)
		}
		log.Warnf("Failed to convert base snapshot: %v", err)
	}
	if _, err := mgr.DownloadSnapshot("base"); err != nil {
		if source != nil {
			log.Fatalf("Failed to download base snapshot metadata: %v", err)
		}
		log.Warnf("Failed to download base snapshot metadata: %v", err)
	} else {
		mgr.PrepareBaseSnapshotChunks()
	}

	log.Info("Snapshot manager initialized.")

	// List all snapshots
	snapshots := make(map[string]bool)
	var objects []string
	if *revisionsFile != "" {
		data, err := os.ReadFile(*revisionsFile)
		if err != nil {
			log.Fatal(err)
		}
		for _, revision := range strings.Fields(string(data)) {
			snapshots[revision] = true
		}
	} else {
		objects, err = st.ListObjects("", false)
		if err != nil {
			log.Fatalf("Failed to list objects: %v", err)
		}
	}
	for _, path := range objects {
		parts := strings.Split(path, "/")
		if len(parts) > 1 {
			rev := parts[0]
			if !strings.HasPrefix(rev, "_chunks") && rev != "ws_shared" && rev != "" && rev != "base" {
				snapshots[rev] = true
			}
		}
	}
	if *revisionsFile != "" && len(snapshots) == 0 {
		log.Fatal("-revisions must contain at least one snapshot name")
	}

	log.Infof("Found %d snapshots to process", len(snapshots))
	representatives := make([]string, 0, len(snapshots))
	if *revisionsFile != "" {
		for revision := range snapshots {
			representatives = append(representatives, revision)
		}
	} else {
		for _, rep := range chooseRepresentativeByType(snapshots) {
			representatives = append(representatives, rep)
		}
	}
	sort.Strings(representatives)
	log.Infof("Processing %d snapshots", len(representatives))

	numWorkers := *workers
	log.Infof("Starting processing with %d workers", numWorkers)

	var wg sync.WaitGroup
	snapChan := make(chan string, len(representatives))
	processed := make(map[string]bool, len(representatives))
	processedMu := sync.Mutex{}

	for i := 0; i < numWorkers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for snapID := range snapChan {
				if source != nil {
					if err := copyRawMetadata(source, destination, snapID, "info_file", "snap_file", "working_set_pages"); err != nil {
						log.Errorf("Failed staging snapshot %s: %v", snapID, err)
						continue
					}
				}
				if err := convert(snapID); err != nil {
					log.Errorf("Failed processing snapshot %s: %v", snapID, err)
					continue
				}
				snap, err := mgr.DownloadSnapshot(snapID)
				if err != nil {
					log.Errorf("Failed downloading snapshot %s: %v", snapID, err)
					continue
				}
				if *lazy && *wsCoalescing {
					recipePath := snap.GetRecipeFilePath()
					if err := st.DownloadFile(snapID+"/recipe_file", recipePath); err != nil {
						log.Errorf("Failed to download recipe for %s: %v", snapID, err)
						continue
					}
				}
				wsPath := snap.GetWSFilePath()
				if err := st.DownloadFile(snapID+"/working_set_pages", wsPath); err != nil {
					log.Errorf("Failed to download working set pages for %s: %v", snapID, err)
					continue
				}
				if err := mgr.UploadWorkingSet(snapID); err != nil {
					log.Errorf("Failed uploading working set for snapshot %s: %v", snapID, err)
					continue
				}

				processedMu.Lock()
				processed[snapID] = true
				processedMu.Unlock()
			}
		}()
	}

	for _, snapID := range representatives {
		snapChan <- snapID
	}
	close(snapChan)
	wg.Wait()

	if len(processed) != len(representatives) {
		log.Fatalf("Conversion incomplete: processed %d of %d representative revisions", len(processed), len(representatives))
	}
	if *revisionsFile != "" {
		return
	}

	processedByType := make(map[string]string, len(processed))
	for rep := range processed {
		processedByType[functionType(rep)] = rep
	}

	services, err := listKnativeServices()
	if err != nil {
		log.Warnf("Failed to list knative services via kubectl, skipping service fan-out: %v", err)
		return
	}
	log.Infof("Discovered %d knative services", len(services))

	targets := make([]string, 0)
	for _, service := range services {
		if processed[service] {
			continue
		}
		targets = append(targets, service)
	}

	if len(targets) == 0 {
		log.Info("No additional services require snapshot fan-out")
		return
	}

	log.Infof("Fanning out snapshots to %d additional services", len(targets))
	targetChan := make(chan string, len(targets))

	for i := 0; i < numWorkers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for targetRevision := range targetChan {
				fnType := functionType(targetRevision)
				sourceRevision, ok := processedByType[fnType]
				if !ok {
					log.Warnf("No processed source snapshot for service %s (function type %s)", targetRevision, fnType)
					continue
				}
				if sourceRevision == targetRevision {
					continue
				}

				if err := copyRevisionObjects(st, sourceRevision, targetRevision); err != nil {
					log.Errorf("Failed copying snapshot objects from %s to %s: %v", sourceRevision, targetRevision, err)
					continue
				}

				if !*preserveRecipe && *targetMode != snapshotting.SecurityModeFullDedup {
					if err := mgr.EnsureRemoteSnapshotChunked(targetRevision); err != nil {
						log.Errorf("Failed updating recipe/private chunks for %s after copy: %v", targetRevision, err)
						continue
					}
				}

				log.Infof("Replicated snapshot from %s to %s", sourceRevision, targetRevision)
			}
		}()
	}

	for _, target := range targets {
		targetChan <- target
	}
	close(targetChan)
	wg.Wait()
}
