package snapshotting

import (
	"bytes"
	"crypto/md5"
	"encoding/gob"
	"encoding/hex"
	"io"
	"os"
	"testing"

	"github.com/vhive-serverless/vhive/storage"
)

func revisionHash(page []byte, revision string) [md5.Size]byte {
	hash := md5.Sum(page)
	return md5.Sum(append(hash[:], []byte(revision)...))
}

func TestSecurityModeValidation(t *testing.T) {
	valid := []string{
		SecurityModeNone,
		SecurityModeFullDedup,
		SecurityModePartial,
		SecurityModeNoImageSharing,
		SecurityModeFull,
		" NO-IMAGE-SHARING ",
		" FULL-DEDUP ",
	}
	for _, mode := range valid {
		if !IsValidSecurityMode(mode) {
			t.Fatalf("expected security mode %q to be valid", mode)
		}
	}
	if IsValidSecurityMode("unknown") {
		t.Fatal("unexpectedly accepted unknown security mode")
	}
}

func TestDeriveChunkHashBySecurityMode(t *testing.T) {
	originalImages := imageChunks
	originalRootfs := rootfsChunks
	originalBase := baseSnapChunks
	t.Cleanup(func() {
		imageChunks = originalImages
		rootfsChunks = originalRootfs
		baseSnapChunks = originalBase
	})

	rootfsPage := []byte("rootfs-page")
	basePage := []byte("base-page")
	imagePage := []byte("image-page")
	privatePage := []byte("private-page")
	rootfsHash := md5.Sum(rootfsPage)
	baseHash := md5.Sum(basePage)
	imageHash := md5.Sum(imagePage)

	rootfsChunks = map[[md5.Size]byte]bool{rootfsHash: true}
	baseSnapChunks = map[[md5.Size]byte]bool{baseHash: true}
	imageChunks = map[string]map[[md5.Size]byte]bool{
		"image-rotate-go": {imageHash: true},
	}

	revision := "revision-a"
	image := "registry.local/liquidzk/image-rotate-go:tag"
	raw := func(page []byte) [md5.Size]byte { return md5.Sum(page) }

	tests := []struct {
		name     string
		mode     string
		page     []byte
		expected [md5.Size]byte
	}{
		{name: "none-private", mode: SecurityModeNone, page: privatePage, expected: raw(privatePage)},
		{name: "full-dedup-rootfs", mode: SecurityModeFullDedup, page: rootfsPage, expected: raw(rootfsPage)},
		{name: "full-dedup-image", mode: SecurityModeFullDedup, page: imagePage, expected: raw(imagePage)},
		{name: "full-dedup-private", mode: SecurityModeFullDedup, page: privatePage, expected: raw(privatePage)},
		{name: "partial-rootfs", mode: SecurityModePartial, page: rootfsPage, expected: raw(rootfsPage)},
		{name: "partial-base", mode: SecurityModePartial, page: basePage, expected: raw(basePage)},
		{name: "partial-image", mode: SecurityModePartial, page: imagePage, expected: raw(imagePage)},
		{name: "partial-private", mode: SecurityModePartial, page: privatePage, expected: revisionHash(privatePage, revision)},
		{name: "no-image-rootfs", mode: SecurityModeNoImageSharing, page: rootfsPage, expected: raw(rootfsPage)},
		{name: "no-image-base", mode: SecurityModeNoImageSharing, page: basePage, expected: raw(basePage)},
		{name: "no-image-image", mode: SecurityModeNoImageSharing, page: imagePage, expected: revisionHash(imagePage, revision)},
		{name: "no-image-private", mode: SecurityModeNoImageSharing, page: privatePage, expected: revisionHash(privatePage, revision)},
		{name: "full-rootfs", mode: SecurityModeFull, page: rootfsPage, expected: revisionHash(rootfsPage, revision)},
		{name: "full-image", mode: SecurityModeFull, page: imagePage, expected: revisionHash(imagePage, revision)},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			mgr := &SnapshotManager{securityMode: test.mode}
			actual := mgr.DeriveChunkHash(test.page, revision, image)
			if actual != test.expected {
				t.Fatalf("unexpected hash for mode %s: got %x want %x", test.mode, actual, test.expected)
			}
		})
	}
}

func TestNoImageSharingWorkingSetPolicy(t *testing.T) {
	current := &SnapshotManager{securityMode: SecurityModePartial}
	if !current.usesProvenanceClassification() || !current.sharesImagePages() {
		t.Fatal("partial mode must classify and share image working-set pages")
	}

	noImage := &SnapshotManager{securityMode: SecurityModeNoImageSharing}
	if !noImage.usesProvenanceClassification() {
		t.Fatal("no-image-sharing mode must retain provenance classification")
	}
	if noImage.sharesImagePages() {
		t.Fatal("no-image-sharing mode must place image working-set pages in the private source")
	}
}

func TestFullDedupSharesPrivateChunksAcrossRevisions(t *testing.T) {
	page := []byte("same-private-page-content")
	fullDedup := &SnapshotManager{securityMode: SecurityModeFullDedup}
	first := fullDedup.DeriveChunkHash(page, "revision-a", "example/image:tag")
	second := fullDedup.DeriveChunkHash(page, "revision-b", "example/image:tag")
	if first != second {
		t.Fatalf("full-dedup must reuse the raw content key across revisions: %x != %x", first, second)
	}

	current := &SnapshotManager{securityMode: SecurityModePartial}
	first = current.DeriveChunkHash(page, "revision-a", "example/image:tag")
	second = current.DeriveChunkHash(page, "revision-b", "example/image:tag")
	if first == second {
		t.Fatalf("partial mode must keep private chunk keys revision-scoped: %x == %x", first, second)
	}
}

type recipeTestStore struct {
	storage.ObjectStorage
	objects map[string][]byte
}

func (s recipeTestStore) DownloadObject(key string) ([]byte, error) {
	data, ok := s.objects[key]
	if !ok {
		return nil, os.ErrNotExist
	}
	return data, nil
}

func (s recipeTestStore) Exists(key string) (bool, error) {
	_, ok := s.objects[key]
	return ok, nil
}

func (s recipeTestStore) UploadObject(key string, reader io.Reader, _ int64) error {
	data, err := io.ReadAll(reader)
	if err == nil {
		s.objects[key] = data
	}
	return err
}

func TestConvertAlreadyChunkedSecurityModes(t *testing.T) {
	const revision = "revision-b"
	page := []byte("image-page-shared-with-another-revision")
	rawHash := md5.Sum(page)
	oldHash := revisionHash(page, "revision-a")
	privateHash := revisionHash(page, revision)
	var manifest bytes.Buffer
	if err := gob.NewEncoder(&manifest).Encode(Snapshot{Image: "example/image:tag"}); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		mode string
		want [md5.Size]byte
	}{
		{mode: SecurityModeFullDedup, want: rawHash},
		{mode: SecurityModeNoImageSharing, want: privateHash},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			store := recipeTestStore{objects: make(map[string][]byte)}
			mgr := &SnapshotManager{
				storage:      store,
				chunking:     true,
				securityMode: tc.mode,
				chunkAliases: map[string]string{
					hex.EncodeToString(oldHash[:]):     hex.EncodeToString(rawHash[:]),
					hex.EncodeToString(privateHash[:]): hex.EncodeToString(rawHash[:]),
				},
			}
			recipeKey := mgr.getObjectKey(revision, "recipe_file")
			store.objects[mgr.getObjectKey(revision, "info_file")] = manifest.Bytes()
			store.objects[mgr.getObjectKey(chunkPrefix, hex.EncodeToString(rawHash[:]))] = page
			store.objects[recipeKey] = bytes.Repeat(oldHash[:], 2)

			// A retry must keep the same keys after the first conversion.
			for i := 0; i < 2; i++ {
				if err := mgr.EnsureRemoteSnapshotChunked(revision); err != nil {
					t.Fatal(err)
				}
				if got := store.objects[recipeKey]; !bytes.Equal(got, bytes.Repeat(tc.want[:], 2)) {
					t.Fatalf("wrong converted recipe: %x", got)
				}
			}
			name := hex.EncodeToString(tc.want[:])
			if got := store.objects[mgr.getObjectKey(chunkPrefix, name)]; !bytes.Equal(got, page) {
				t.Fatalf("missing materialized %s chunk", name)
			}
			if got := mgr.ResolveChunkName(name); got != name {
				t.Fatalf("converted key %s resolved to %s", name, got)
			}
		})
	}
}
