package gateway

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"hash"
	"io"
	"os"
	"path/filepath"

	inference "github.com/openabstractions/abstraction-inference/go"
)

// memStage is one input staged in a memContent. Its bytes are hashed as they
// arrive and kept in memory, or in a file under the store's folder when it
// has one, as the runtime's staging file keeps them.
type memStage struct {
	m       *memContent
	subject inference.Subject
	data    bytes.Buffer
	file    *os.File
	sum     hash.Hash
	closed  bool
}

// close ends the stage's count as open, once.
func (s *memStage) close() {
	if !s.closed {
		s.closed = true
		s.m.open--
	}
}

func (s *memStage) Write(p []byte) (int, error) {
	s.m.mu.Lock()
	s.m.staged += int64(len(p))
	fail := s.m.failWrites
	s.m.mu.Unlock()
	if fail != nil {
		return 0, fail
	}
	s.sum.Write(p)
	if s.file != nil {
		return s.file.Write(p)
	}
	return s.data.Write(p)
}

func (s *memStage) Discard() {
	s.data.Reset()
	if s.file != nil {
		s.file.Close()
		os.Remove(s.file.Name())
		s.file = nil
	}
	s.m.mu.Lock()
	s.close()
	s.m.mu.Unlock()
}

func (s *memStage) Commit(context.Context) (string, func(), inference.ContentOutcome) {
	digest := "sha256:" + hex.EncodeToString(s.sum.Sum(nil))
	key := s.subject.Program + " " + digest
	s.m.mu.Lock()
	defer s.m.mu.Unlock()
	s.close()
	if s.m.blobs == nil {
		s.m.blobs = map[string][]byte{}
	}
	if s.m.holds == nil {
		s.m.holds, s.m.files = map[string]int{}, map[string]string{}
	}
	if s.file != nil {
		s.file.Close()
		s.m.files[key] = s.file.Name()
		s.file = nil
	} else {
		s.m.blobs[key] = bytes.Clone(s.data.Bytes())
	}
	s.m.holds[key]++
	s.m.writes = append(s.m.writes, key)
	released := false
	return digest, func() {
		s.m.mu.Lock()
		defer s.m.mu.Unlock()
		if !released {
			released = true
			s.m.holds[key]--
		}
	}, inference.ContentResolved
}

// stage opens a stage for subject. The store refuses every profile when it
// refuses writes, and refuseProfile alone otherwise.
func (m *memContent) stage(_ context.Context, s inference.Subject, profile string, head []byte) (InputStage, inference.ContentOutcome, string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.profiles = append(m.profiles, profile)
	// A picture is admitted by the profile its head names, as the runtime's
	// stager admits it.
	if profile != inputText && inference.InputProfileOf(head) == "" {
		return nil, inference.ContentUnknown, ""
	}
	if m.refuse || m.refuseProfile == profile {
		return nil, inference.ContentForbidden, m.refuseReason
	}
	stage := &memStage{m: m, subject: s, sum: sha256.New()}
	m.open++
	if m.dir != "" {
		file, err := os.CreateTemp(m.dir, "stage-*")
		if err != nil {
			m.open--
			return nil, inference.ContentUnavailable, ""
		}
		stage.file = file
	}
	return stage, inference.ContentResolved, ""
}

// blob is a stored object's bytes, from memory or its file.
func (m *memContent) blob(key string) ([]byte, bool) {
	if data, ok := m.blobs[key]; ok {
		return data, true
	}
	path, ok := m.files[key]
	if !ok {
		return nil, false
	}
	data, err := os.ReadFile(path)
	return data, err == nil
}

// openText opens a stored list or part text for subject.
func (m *memContent) openText(_ context.Context, s inference.Subject, digest string) (io.ReadCloser, inference.ContentOutcome) {
	m.mu.Lock()
	defer m.mu.Unlock()
	key := s.Program + " " + digest
	if path, ok := m.files[key]; ok {
		f, err := os.Open(filepath.Clean(path))
		if err != nil {
			return nil, inference.ContentUnavailable
		}
		return f, inference.ContentResolved
	}
	data, ok := m.blobs[key]
	if !ok {
		return nil, inference.ContentUnknown
	}
	return io.NopCloser(bytes.NewReader(data)), inference.ContentResolved
}

// held is how many stored inputs requests still hold.
func (m *memContent) held() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	n := 0
	for _, h := range m.holds {
		n += h
	}
	return n
}

// asked is the input profiles the stage was asked for.
func (m *memContent) asked() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]string(nil), m.profiles...)
}

// openStages is the stages neither committed nor discarded.
func (m *memContent) openStages() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.open
}

// loose is the files in the store's folder no stored object names.
func (m *memContent) loose() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	named := map[string]bool{}
	for _, path := range m.files {
		named[filepath.Clean(path)] = true
	}
	var out []string
	entries, _ := os.ReadDir(m.dir)
	for _, e := range entries {
		if path := filepath.Join(m.dir, e.Name()); !named[filepath.Clean(path)] {
			out = append(out, e.Name())
		}
	}
	return out
}
