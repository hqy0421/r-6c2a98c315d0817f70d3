package sampler

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"
)

var frameMagic = [4]byte{'M', 'F', 'R', '2'}

const (
	frameHeaderSize = 4 + 1 + 1 + 8 + 4 + 4
	frameVersion    = byte(2)
	maxFramePayload = 8 << 20
)

type FrameType byte

const (
	FrameSample     FrameType = 1
	FrameClock      FrameType = 2
	FrameIdentity   FrameType = 3
	FrameCheckpoint FrameType = 4
)

type Frame struct {
	Offset   int64           `json:"offset"`
	Version  byte            `json:"version"`
	Type     FrameType       `json:"type"`
	Sequence uint64          `json:"sequence"`
	Payload  json.RawMessage `json:"payload"`
	Checksum uint32          `json:"checksum"`
}

type LogPosition struct {
	Offset   int64  `json:"offset"`
	Sequence uint64 `json:"sequence"`
	Digest   string `json:"digest"`
}

type FrameLog struct {
	mu       sync.Mutex
	path     string
	file     *os.File
	offset   int64
	sequence uint64
}

func OpenFrameLog(path string) (*FrameLog, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, err
	}
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o640)
	if err != nil {
		return nil, err
	}
	frames, valid, err := scanFrames(file)
	if err != nil {
		file.Close()
		return nil, err
	}
	if stat, statErr := file.Stat(); statErr != nil {
		file.Close()
		return nil, statErr
	} else if stat.Size() != valid {
		// A partial tail is never silently accepted. The caller can explicitly
		// repair it after recording diagnostics.
		file.Close()
		return nil, fmt.Errorf("frame log has truncated or corrupt tail at offset %d of %d", valid, stat.Size())
	}
	var seq uint64
	if len(frames) > 0 {
		seq = frames[len(frames)-1].Sequence
	}
	if _, err := file.Seek(valid, io.SeekStart); err != nil {
		file.Close()
		return nil, err
	}
	return &FrameLog{path: path, file: file, offset: valid, sequence: seq}, nil
}

func RepairFrameLog(path string) (int64, error) {
	file, err := os.OpenFile(path, os.O_RDWR, 0o640)
	if err != nil {
		return 0, err
	}
	defer file.Close()
	_, valid, scanErr := scanFrames(file)
	if scanErr == nil {
		return valid, nil
	}
	if err := file.Truncate(valid); err != nil {
		return valid, err
	}
	if err := file.Sync(); err != nil {
		return valid, err
	}
	return valid, nil
}

func (l *FrameLog) Append(kind FrameType, value any) (LogPosition, error) {
	payload, err := json.Marshal(value)
	if err != nil {
		return LogPosition{}, err
	}
	if len(payload) > maxFramePayload {
		return LogPosition{}, fmt.Errorf("frame payload is %d bytes, maximum is %d", len(payload), maxFramePayload)
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	sequence := l.sequence + 1
	encoded := encodeFrame(kind, sequence, payload)
	start := l.offset
	written, err := l.file.Write(encoded)
	if err != nil {
		return LogPosition{}, err
	}
	if written != len(encoded) {
		return LogPosition{}, io.ErrShortWrite
	}
	if err := l.file.Sync(); err != nil {
		return LogPosition{}, err
	}
	l.offset += int64(written)
	l.sequence = sequence
	digest := sha256.Sum256(encoded)
	return LogPosition{Offset: start, Sequence: sequence, Digest: fmt.Sprintf("%x", digest[:])}, nil
}

func encodeFrame(kind FrameType, sequence uint64, payload []byte) []byte {
	header := make([]byte, frameHeaderSize)
	copy(header[0:4], frameMagic[:])
	header[4] = frameVersion
	header[5] = byte(kind)
	binary.BigEndian.PutUint64(header[6:14], sequence)
	binary.BigEndian.PutUint32(header[14:18], uint32(len(payload)))
	checksum := crc32.Checksum(payload, crc32.MakeTable(crc32.Castagnoli))
	binary.BigEndian.PutUint32(header[18:22], checksum)
	return append(header, payload...)
}

func scanFrames(file *os.File) ([]Frame, int64, error) {
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		return nil, 0, err
	}
	reader := bufio.NewReader(file)
	var frames []Frame
	var offset int64
	var prior uint64
	for {
		header := make([]byte, frameHeaderSize)
		read, err := io.ReadFull(reader, header)
		if errors.Is(err, io.EOF) && read == 0 {
			return frames, offset, nil
		}
		if err != nil {
			return frames, offset, fmt.Errorf("frame header at %d: %w", offset, err)
		}
		if !bytes.Equal(header[0:4], frameMagic[:]) {
			return frames, offset, fmt.Errorf("invalid frame magic at %d", offset)
		}
		version := header[4]
		if version != frameVersion {
			return frames, offset, fmt.Errorf("unsupported frame version %d at %d", version, offset)
		}
		sequence := binary.BigEndian.Uint64(header[6:14])
		if sequence != prior+1 {
			return frames, offset, fmt.Errorf("frame sequence %d follows %d", sequence, prior)
		}
		length := binary.BigEndian.Uint32(header[14:18])
		if length > maxFramePayload {
			return frames, offset, fmt.Errorf("frame payload length %d exceeds limit", length)
		}
		payload := make([]byte, length)
		if _, err := io.ReadFull(reader, payload); err != nil {
			return frames, offset, fmt.Errorf("frame payload at %d: %w", offset, err)
		}
		checksum := binary.BigEndian.Uint32(header[18:22])
		actual := crc32.Checksum(payload, crc32.MakeTable(crc32.Castagnoli))
		if checksum != actual {
			return frames, offset, fmt.Errorf("frame checksum mismatch at %d", offset)
		}
		frames = append(frames, Frame{Offset: offset, Version: version, Type: FrameType(header[5]), Sequence: sequence, Payload: payload, Checksum: checksum})
		prior = sequence
		offset += int64(frameHeaderSize) + int64(length)
	}
}

func ReadFrames(path string, fromOffset int64) ([]Frame, int64, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, 0, err
	}
	defer file.Close()
	frames, valid, scanErr := scanFrames(file)
	if scanErr != nil {
		return frames, valid, scanErr
	}
	if fromOffset <= 0 {
		return frames, valid, nil
	}
	idx := 0
	for idx < len(frames) && frames[idx].Offset < fromOffset {
		idx++
	}
	return append([]Frame(nil), frames[idx:]...), valid, nil
}

func (l *FrameLog) Position() LogPosition {
	l.mu.Lock()
	defer l.mu.Unlock()
	return LogPosition{Offset: l.offset, Sequence: l.sequence}
}

func (l *FrameLog) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.file == nil {
		return nil
	}
	err := l.file.Close()
	l.file = nil
	return err
}
