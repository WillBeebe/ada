package localstore

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/WillBeebe/ada/self"
	"github.com/WillBeebe/mater/durable"
)

const (
	fileLock          = "LOCK"
	fileQuarantine    = "quarantine.json"
	fileRevocations   = "revocations.json"
	filePendingRevoke = "revocations.pending.json"
	fileTombstones    = "tombstones.json"
	fileLeases        = "leases.json"
	dirObjects        = "objects"
	dirHeads          = "heads"
	dirManifests      = "manifests"
	dirIntents        = "intents"
	dirPublications   = "publications"
	dirStaging        = "staging"
	dirFences         = "fences"
)

func partitionKeyHex(subject self.Subject, partition string) string {
	sum := sha256.Sum256([]byte(subject.Key() + "\x00" + partition))
	return hex.EncodeToString(sum[:])
}

func safeIDHash(prefix, id string) string {
	sum := sha256.Sum256([]byte(prefix + "\x00" + id))
	return hex.EncodeToString(sum[:])
}

func subjectPtr(s self.Subject) *self.Subject {
	cp := s
	return &cp
}

func subjectsEqualPtr(a, b *self.Subject) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return a.Equal(*b)
}

func checkNodeSafe(path string, info os.FileInfo, expectDir bool) error {
	if info.Mode()&os.ModeSymlink != 0 {
		return corruptErr(fmt.Sprintf("symlink rejected at %s", path), ErrSymlink)
	}
	if expectDir && !info.IsDir() {
		return corruptErr(fmt.Sprintf("expected directory at %s", path))
	}
	if !expectDir && info.IsDir() {
		return corruptErr(fmt.Sprintf("expected file at %s", path))
	}
	return nil
}

func checkDirSafe(dir string) error {
	info, err := os.Lstat(dir)
	if err != nil {
		return err
	}
	return checkNodeSafe(dir, info, true)
}

func checkFileSafe(path string) error {
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	return checkNodeSafe(path, info, false)
}

func checkPathChainSafe(root, target string, targetIsDir bool) error {
	cleanRoot := filepath.Clean(root)
	cleanTarget := filepath.Clean(target)
	if err := checkDirSafe(cleanRoot); err != nil {
		return err
	}
	if cleanTarget == cleanRoot {
		if !targetIsDir {
			return corruptErr(fmt.Sprintf("expected file, got root dir %s", cleanTarget))
		}
		return nil
	}
	rel, err := filepath.Rel(cleanRoot, cleanTarget)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(os.PathSeparator)) {
		return invalidErr(fmt.Sprintf("path %q escapes store root", target))
	}
	parts := strings.Split(rel, string(os.PathSeparator))
	cur := cleanRoot
	for i, part := range parts {
		if part == "" || part == "." || part == ".." {
			return invalidErr(fmt.Sprintf("unsafe path segment %q", part))
		}
		cur = filepath.Join(cur, part)
		isLast := i == len(parts)-1
		expectDir := !isLast || targetIsDir
		info, err := os.Lstat(cur)
		if err != nil {
			return err
		}
		if err := checkNodeSafe(cur, info, expectDir); err != nil {
			return err
		}
	}
	return nil
}

func ensureSafeDir(root, targetDir string) error {
	cleanRoot := filepath.Clean(root)
	cleanTarget := filepath.Clean(targetDir)
	if info, err := os.Lstat(cleanRoot); errors.Is(err, os.ErrNotExist) {
		if mkErr := os.MkdirAll(cleanRoot, 0o700); mkErr != nil {
			return unavailableErr("create store root", mkErr)
		}
	} else if err != nil {
		return unavailableErr("stat store root", err)
	} else if err := checkNodeSafe(cleanRoot, info, true); err != nil {
		return err
	}
	if cleanTarget == cleanRoot {
		return nil
	}
	rel, err := filepath.Rel(cleanRoot, cleanTarget)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(os.PathSeparator)) {
		return invalidErr(fmt.Sprintf("dir %q escapes store root", targetDir))
	}
	cur := cleanRoot
	for _, part := range strings.Split(rel, string(os.PathSeparator)) {
		if part == "" || part == "." || part == ".." {
			return invalidErr(fmt.Sprintf("unsafe dir segment %q", part))
		}
		cur = filepath.Join(cur, part)
		info, err := os.Lstat(cur)
		if errors.Is(err, os.ErrNotExist) {
			if mkErr := os.Mkdir(cur, 0o700); mkErr != nil {
				return unavailableErr("mkdir "+part, mkErr)
			}
			continue
		}
		if err != nil {
			return unavailableErr("stat "+part, err)
		}
		if err := checkNodeSafe(cur, info, true); err != nil {
			return err
		}
	}
	return nil
}

func readSafeFile(root, target string) ([]byte, error) {
	if err := checkPathChainSafe(root, target, false); err != nil {
		return nil, err
	}
	return os.ReadFile(target)
}

func decodeStrictJSONFile(root, target string, dst any) (bool, error) {
	raw, err := readSafeFile(root, target)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return false, err
	}
	if err := self.DecodeStrictJSON(raw, dst); err != nil {
		return true, corruptErr(fmt.Sprintf("strict JSON decode %s", filepath.Base(target)), err)
	}
	return true, nil
}

func marshalDeterministicJSON(v any) ([]byte, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return nil, invalidErr("marshal JSON", err)
	}
	raw = append(raw, '\n')
	return raw, nil
}

type scopedFS struct {
	base     durable.FS
	onRename func(oldpath, newpath string) error
}

func (f scopedFS) CreateTemp(dir, pattern string) (durable.TempFile, error) {
	return f.base.CreateTemp(dir, pattern)
}

func (f scopedFS) Rename(oldpath, newpath string) error {
	if f.onRename != nil {
		if err := f.onRename(oldpath, newpath); err != nil {
			return err
		}
	}
	return f.base.Rename(oldpath, newpath)
}

func (f scopedFS) Remove(name string) error {
	return f.base.Remove(name)
}

func (f scopedFS) OpenDir(dir string) (durable.SyncCloser, error) {
	return f.base.OpenDir(dir)
}

func atomicReplaceBytes(root string, baseFS durable.FS, target string, data []byte, onRename func(oldpath, newpath string) error) (durable.Outcome, error) {
	dir := filepath.Dir(target)
	if err := ensureSafeDir(root, dir); err != nil {
		return durable.OutcomeNotReplaced, err
	}
	if err := checkFileSafe(target); err != nil && !errors.Is(err, os.ErrNotExist) {
		return durable.OutcomeNotReplaced, err
	}
	fs := baseFS
	if fs == nil {
		fs = durable.OSFS{}
	}
	if onRename != nil {
		fs = scopedFS{base: fs, onRename: onRename}
	}
	rep := &durable.Replacer{FS: fs}
	res, err := rep.ReplaceFile(target, data, durable.Options{
		TempPattern: ".tmp-" + filepath.Base(target) + "-*",
		Perm:        0o600,
	})
	if err == nil {
		return durable.OutcomeDurable, nil
	}
	if res.Outcome == durable.OutcomeNotReplaced || durable.IsNotReplaced(err) {
		return durable.OutcomeNotReplaced, err
	}
	return durable.OutcomeDurabilityUnknown, err
}

func removeFileDurable(root string, baseFS durable.FS, target string) (durable.Outcome, error) {
	if err := checkPathChainSafe(root, target, false); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return durable.OutcomeDurable, nil
		}
		return durable.OutcomeNotReplaced, err
	}
	fs := baseFS
	if fs == nil {
		fs = durable.OSFS{}
	}
	if err := fs.Remove(target); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return durable.OutcomeDurable, nil
		}
		return durable.OutcomeNotReplaced, err
	}
	rep := &durable.Replacer{FS: fs}
	if err := rep.SyncDir(filepath.Dir(target)); err != nil {
		return durable.OutcomeDurabilityUnknown, &durable.Error{
			Outcome: durable.OutcomeDurabilityUnknown,
			Phase:   durable.PhaseSyncDir,
			Target:  target,
			Dir:     filepath.Dir(target),
			Err:     err,
		}
	}
	return durable.OutcomeDurable, nil
}

func sweepTempEntriesInDir(root, dir string) (int, error) {
	if err := checkPathChainSafe(root, dir, true); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return 0, nil
		}
		return 0, err
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return 0, err
	}
	swept := 0
	isStaging := filepath.Base(dir) == dirStaging
	for _, e := range entries {
		name := e.Name()
		full := filepath.Join(dir, name)
		info, lerr := os.Lstat(full)
		if lerr != nil {
			continue
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return swept, corruptErr(fmt.Sprintf("symlink rejected during staging sweep at %s", full), ErrSymlink)
		}
		if isStaging || strings.HasPrefix(name, ".tmp-") {
			if err := os.RemoveAll(full); err != nil {
				return swept, err
			}
			swept++
		}
	}
	return swept, nil
}

func verifyStagedObjectSHA256(tempPath string, expectedDigest self.Digest) error {
	raw, err := os.ReadFile(tempPath)
	if err != nil {
		return corruptErr("read staged object", ErrDigestMismatch, err)
	}
	if got := self.DigestBytes(raw); got != expectedDigest {
		return corruptErr(fmt.Sprintf("staged object %s SHA-256 mismatch: got %s", expectedDigest, got), ErrDigestMismatch)
	}
	return nil
}

func invokeHook(ctx context.Context, fn FaultHook, point HookPoint, target string) error {
	if fn == nil {
		return nil
	}
	return fn(ctx, point, target)
}
