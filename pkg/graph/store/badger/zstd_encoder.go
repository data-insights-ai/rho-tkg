package badger

import (
	"errors"
	"fmt"
	"runtime"
	"sync"
	_ "unsafe" // go:linkname

	"github.com/klauspost/compress/zstd"
)

// badger compresses every ZSTD table block of the process through ONE
// encoder (y.ZSTDCompress, y/zstd.go), built on its first call at that
// call's level with klauspost's defaults: GOMAXPROCS encoders and a 4 to
// 8 MiB window. The level and the encoder count are so a property of the
// process, not of a store. A block of more than 128 KiB (one holding a
// large inline value) makes an encoder allocate its history, twice the
// window (zstd fastBase.ensureHist): 8.6 MiB an encoder at level 1,
// 17.6 MiB at level 3, which no badger option bounds. SetProcessZSTDEncoder
// fills badger's slot before its first compression with a capped encoder.
// The frames stay standard zstd (a frame carries its window), so every
// table reads as before.
//
// Verified against github.com/dgraph-io/badger/v4 v4.9.2 (y/zstd.go: var
// encoder *zstd.Encoder, encOnce sync.Once); TestSetProcessZSTDEncoder
// fails when a badger bump renames them.
//
//go:linkname badgerZSTDEncoder github.com/dgraph-io/badger/v4/y.encoder
var badgerZSTDEncoder *zstd.Encoder

//go:linkname badgerZSTDEncOnce github.com/dgraph-io/badger/v4/y.encOnce
var badgerZSTDEncOnce sync.Once

const (
	// zstdEncoderMaxConcurrency is the encoder count SetProcessZSTDEncoder
	// takes for 0: at most this many, at most GOMAXPROCS. A table builder's
	// block workers (2 x NumCPU, table/builder.go NewTableBuilder) wait for
	// a free encoder, so the count bounds compression to that many cores.
	zstdEncoderMaxConcurrency = 8
	// zstdEncoderWindow covers a block holding the largest inline value
	// (ValueThreshold, at most 1 MiB). Each block is a frame of its own
	// (EncodeAll), so a larger window finds no further match.
	zstdEncoderWindow = 1 << 20
)

// ErrProcessZSTDEncoder is returned by SetProcessZSTDEncoder when the
// process's encoder is already set: by an earlier call with another level
// or count, or by badger at a first ZSTD compression before the call.
var ErrProcessZSTDEncoder = errors.New("graph: the process's badger ZSTD encoder is already set")

// zstdSlot is badger's encoder slot and what rho installed in it; the
// process has one (processZSTD), a test makes its own.
type zstdSlot struct {
	once *sync.Once
	enc  **zstd.Encoder

	mu       sync.Mutex
	set      bool // rho filled the slot
	level    int
	encoders int
}

var processZSTD = zstdSlot{once: &badgerZSTDEncOnce, enc: &badgerZSTDEncoder}

// SetProcessZSTDEncoder installs the ZSTD encoder every badger store of the
// process compresses with (badger keeps one per process): level is a badger
// ZSTD level (1-15, as Config.ZSTDCompressionLevel, which badger's own
// encoder ignores past its first compression), encoders the encoder count,
// 0 for min(GOMAXPROCS, 8); a 1 MiB window and klauspost's lower-memory
// buffers. A host calls it once before it opens any badger store, rho's or
// another; no open installs anything. A repeated call with the same values
// returns nil; with others, or once badger built its own encoder,
// ErrProcessZSTDEncoder.
func SetProcessZSTDEncoder(level, encoders int) error {
	return processZSTD.install(level, encoders)
}

func (s *zstdSlot) install(level, encoders int) error {
	if level < minZSTDCompressionLevel || level > maxZSTDCompressionLevel {
		return fmt.Errorf("graph: ZSTD level %d out of range [1, 15]", level)
	}
	if encoders < 0 {
		return fmt.Errorf("graph: ZSTD encoder count %d must be 0 (min(GOMAXPROCS, 8)) or more", encoders)
	}
	if encoders == 0 {
		encoders = min(runtime.GOMAXPROCS(0), zstdEncoderMaxConcurrency)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	// The encoder is built before the Once, so a failed build leaves badger's
	// Once unused and badger builds its own at its first compression.
	var enc *zstd.Encoder
	if !s.set {
		var err error
		if enc, err = newZSTDEncoder(level, encoders); err != nil {
			return err
		}
	}
	ran := false
	s.once.Do(func() {
		ran = true
		*s.enc = enc
		s.set, s.level, s.encoders = true, level, encoders
	})
	switch {
	case ran:
		return nil
	case !s.set:
		return fmt.Errorf("%w: badger built its own at a first ZSTD compression", ErrProcessZSTDEncoder)
	case s.level != level || s.encoders != encoders:
		return fmt.Errorf("%w: at level %d with %d encoders", ErrProcessZSTDEncoder, s.level, s.encoders)
	}
	return nil
}

// bytes is the bound of the encoder rho installed, 0 while none.
func (s *zstdSlot) bytes() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.set {
		return 0
	}
	return int64(s.encoders) * zstdEncoderBytesEach(s.level)
}

// ZSTDEncoderBytes is the bytes the encoder SetProcessZSTDEncoder installed
// can hold: its encoders times one encoder's bound, which each reaches once
// a block above 128 KiB needs it, not live heap. 0 until installed (badger's
// own encoder, if it built one, is not counted).
func ZSTDEncoderBytes() int64 { return processZSTD.bytes() }

// newZSTDEncoder is rho's encoder with concurrency encoders at a badger ZSTD
// level, mapped as badger maps it (y.ZSTDCompress).
func newZSTDEncoder(level, concurrency int) (*zstd.Encoder, error) {
	return zstd.NewWriter(nil,
		zstd.WithEncoderLevel(zstd.EncoderLevelFromZstd(level)),
		zstd.WithEncoderConcurrency(concurrency),
		zstd.WithWindowSize(zstdEncoderWindow),
		zstd.WithLowerEncoderMem(true))
}

// zstdEncoderBytesEach bounds one of rho's encoders at a badger ZSTD level
// once a block above 128 KiB made it allocate its history (window +
// 128 KiB); the match tables grow with the level. TestZSTDEncoderBytesBound
// measures each, beside badger's default encoder.
func zstdEncoderBytesEach(level int) int64 {
	const mib = 1 << 20
	return map[zstd.EncoderLevel]int64{
		zstd.SpeedFastest:           2 * mib,
		zstd.SpeedDefault:           3 * mib,
		zstd.SpeedBetterCompression: 6 * mib,
		zstd.SpeedBestCompression:   36 * mib,
	}[zstd.EncoderLevelFromZstd(level)]
}
