// Copyright 2022 - 2025 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package crt

import (
	"context"
	"errors"
	"io"

	"github.com/klauspost/compress/zstd"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

const (
	// Bounds the synchronous decoder's block buffers, entropy tables, and
	// fixed state, including temporary block buffer replacements.
	zstdLoadFixedBytes = 2 << 20
	zstdHistoryPage    = 8 << 10
)

// ZstdLoadReader owns a LOAD source and its one streaming decoder. Start
// validates and admits the first frame after the caller's statement checks.
type ZstdLoadReader struct {
	input         zstdLoadInput
	decoder       *zstd.Decoder
	started       bool
	interrupt     func()
	stopInterrupt func()
}

// NewZstdLoadReader takes ownership of source without reading from it.
// interrupt, if present, must be safe to call concurrently with a source read.
func NewZstdLoadReader(source io.ReadCloser, interrupt func()) *ZstdLoadReader {
	return &ZstdLoadReader{input: zstdLoadInput{source: source}, interrupt: interrupt}
}

// Start reads at most through the first data header. Empty and skippable-only
// streams need no decoder. Call Close on any return to release the source.
func (r *ZstdLoadReader) Start(proc *process.Process) (err error) {
	if r.started {
		return nil
	}
	in := &r.input
	in.ctx = proc.Ctx
	if err := in.ctx.Err(); err != nil {
		return err
	}
	defer func() {
		if err != nil {
			r.stopReading()
			r.closeDecoder()
		}
	}()
	if interrupt := r.interrupt; interrupt != nil {
		done := make(chan struct{})
		stop := context.AfterFunc(in.ctx, func() {
			defer close(done)
			interrupt()
		})
		r.stopInterrupt = func() {
			if !stop() {
				<-done
			}
		}
	}
	header, err := in.readDataHeader()
	if err == io.EOF {
		r.stopReading()
		r.started = true
		return in.ctx.Err()
	}
	if err != nil {
		return err
	}
	history, err := zstdHistoryCapacity(header)
	if err != nil {
		return err
	}
	in.admit, err = proc.GetExecutionTransientMemoryAdmission()
	if err != nil {
		return err
	}
	in.fixed, err = in.reserve(zstdLoadFixedBytes)
	if err != nil {
		return err
	}
	if err = in.admitFrame(header, history); err != nil {
		return err
	}
	r.decoder, err = zstd.NewReader(in, zstd.WithDecoderConcurrency(1),
		zstd.WithDecoderLowmem(true), zstd.WithDecodeBuffersBelow(0))
	if err != nil {
		return err
	}
	if err = in.ctx.Err(); err != nil {
		return err
	}
	r.started = true
	return nil
}

func (r *ZstdLoadReader) Read(p []byte) (int, error) {
	if r.input.source == nil {
		return 0, io.ErrClosedPipe
	}
	if !r.started {
		return 0, moerr.NewInternalErrorNoCtx("Zstd LOAD decoder has not started")
	}
	if err := r.input.ctx.Err(); err != nil {
		return 0, err
	}
	if r.decoder == nil {
		return 0, io.EOF
	}
	n, err := r.decoder.Read(p)
	if canceled := r.input.ctx.Err(); canceled != nil {
		return n, canceled
	}
	if err == io.EOF {
		r.stopReading()
	}
	return n, compressedReadError(err)
}

func (r *ZstdLoadReader) stopReading() {
	if r.stopInterrupt != nil {
		r.stopInterrupt()
		r.stopInterrupt = nil
	}
	r.interrupt = nil
}

func (r *ZstdLoadReader) closeDecoder() {
	if r.decoder != nil {
		r.decoder.Close()
		r.decoder = nil
	}
	in := &r.input
	in.previous.Release()
	in.history.Release()
	in.fixed.Release()
	in.previous, in.history, in.fixed = nil, nil, nil
	in.admit = nil
}

func (r *ZstdLoadReader) Close() error {
	src := r.input.source
	if src == nil {
		return nil
	}
	r.stopReading()
	r.closeDecoder()
	r.input = zstdLoadInput{}
	return src.Close()
}

type zstdLoadSection uint8

const (
	zstdLoadFrame zstdLoadSection = iota
	zstdLoadBlock
	zstdLoadChecksum
)

// zstdLoadInput tracks only outer frame and block boundaries. The codec
// validates blocks and decodes their contents directly from the input.
type zstdLoadInput struct {
	source       io.ReadCloser
	ctx          context.Context
	admit        func(uint64) (*process.ExecutionTransientMemoryReservation, error)
	fixed        *process.ExecutionTransientMemoryReservation
	history      *process.ExecutionTransientMemoryReservation
	previous     *process.ExecutionTransientMemoryReservation
	historyCap   uint64
	sourceErr    error
	header       [18]byte // 4 magic + 1 descriptor + 1 window + 4 dictionary + 8 content size
	pending      []byte
	remaining    int
	next         zstdLoadSection
	checksumSize int
}

func (in *zstdLoadInput) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	for {
		if err := in.ctx.Err(); err != nil {
			return 0, err
		}
		if len(in.pending) != 0 {
			n := copy(p, in.pending)
			in.pending = in.pending[n:]
			return n, nil
		}
		if in.remaining > 0 {
			n, err := in.readSource(p[:min(len(p), in.remaining)])
			in.remaining -= n
			return n, zstdLoadTruncation(err)
		}
		switch in.next {
		case zstdLoadFrame:
			// The synchronous codec has finished the prior frame and no
			// longer retains aliases to the replaced history.
			in.previous.Release()
			in.previous = nil
			header, err := in.readDataHeader()
			if err != nil {
				return 0, err
			}
			history, err := zstdHistoryCapacity(header)
			if err != nil {
				return 0, err
			}
			if err := in.admitFrame(header, history); err != nil {
				return 0, err
			}
		case zstdLoadBlock:
			if _, err := in.readExact(in.header[:3]); err != nil {
				return 0, zstdLoadTruncation(err)
			}
			word := int(in.header[0]) | int(in.header[1])<<8 | int(in.header[2])<<16
			in.remaining = word >> 3
			if (word>>1)&3 == 1 { // RLE carries one byte on the wire.
				in.remaining = 1
			}
			if word&1 != 0 {
				in.next = zstdLoadChecksum
			}
			in.pending = in.header[:3]
		case zstdLoadChecksum:
			in.remaining = in.checksumSize
			in.next = zstdLoadFrame
		}
	}
}

func (in *zstdLoadInput) readDataHeader() (header zstd.Header, err error) {
	var discard []byte
	for {
		n, err := in.readExact(in.header[:4])
		if err != nil {
			if n == 0 && err == io.EOF {
				return header, io.EOF
			}
			return header, zstdLoadTruncation(err)
		}
		for size := n; ; size++ {
			err = header.Decode(in.header[:size])
			if err != io.ErrUnexpectedEOF {
				break
			}
			if size == len(in.header) {
				return header, zstdLoadTruncation(err)
			}
			if _, err = in.readExact(in.header[size : size+1]); err != nil {
				return header, zstdLoadTruncation(err)
			}
		}
		// A terminal source error can arrive with the final header byte.
		// Surface it before reserving or decoding the frame.
		if in.sourceErr != nil && in.sourceErr != io.EOF {
			return header, compressedReadError(in.sourceErr)
		}
		if err != nil || !header.Skippable {
			return header, err
		}
		if header.SkippableSize > 0 && discard == nil {
			discard = make([]byte, 8<<10)
		}
		for remaining := int64(header.SkippableSize); remaining > 0; {
			n := min(int64(len(discard)), remaining)
			if _, err := in.readExact(discard[:n]); err != nil {
				return header, zstdLoadTruncation(err)
			}
			remaining -= n
		}
	}
}

// Save an error accompanying bytes until the next read. zstd uses io.ReadFull,
// which otherwise discards an error delivered with the last requested byte.
func (in *zstdLoadInput) readSource(p []byte) (int, error) {
	if err := in.ctx.Err(); err != nil {
		return 0, err
	}
	if in.sourceErr != nil {
		return 0, in.sourceErr
	}
	n, err := in.source.Read(p)
	if canceled := in.ctx.Err(); canceled != nil {
		return n, canceled
	}
	if err != nil {
		in.sourceErr = err
	}
	if n != 0 {
		return n, nil
	}
	return 0, err
}

func (in *zstdLoadInput) readExact(p []byte) (int, error) {
	total := 0
	for total < len(p) {
		n, err := in.readSource(p[total:])
		total += n
		if err != nil {
			return total, err
		}
	}
	return total, nil
}

func zstdLoadTruncation(err error) error {
	if err == io.EOF {
		err = io.ErrUnexpectedEOF
	}
	return compressedReadError(err)
}

func zstdHistoryCapacity(header zstd.Header) (uint64, error) {
	// Match klauspost/compress v1.19.0 framedec.reset, setDict, and nextBlockSync.
	// Reject unsupported inputs before doing capacity arithmetic.
	window := header.WindowSize
	if header.SingleSegment {
		window = max(header.FrameContentSize, zstd.MinWindowSize)
		if window > 64<<30 { // decoder's default max decoded size
			return 0, zstd.ErrDecoderSizeExceeded
		}
	} else if window > zstd.MaxWindowSize {
		return 0, zstd.ErrWindowSizeExceeded
	}
	if header.DictionaryID != 0 {
		return 0, zstd.ErrUnknownDictionary
	}
	if window > zstd.MaxWindowSize {
		return 0, zstd.ErrDecoderSizeExceeded
	}

	const maxBlockSize = (1 << 21) - 1
	if window < maxBlockSize {
		return 2 * window, nil
	}
	return window + maxBlockSize/2, nil
}

func (in *zstdLoadInput) admitFrame(header zstd.Header, history uint64) error {
	if history > in.historyCap {
		// ensureBlock allocates the full replacement while the old capacity
		// is still live. Compare raw capacities, even in the same page.
		charge := (history + zstdHistoryPage - 1) &^ (zstdHistoryPage - 1)
		reservation, err := in.reserve(charge)
		if err != nil {
			return err
		}
		in.previous, in.history = in.history, reservation
		in.historyCap = history
	}
	in.pending = in.header[:header.HeaderSize]
	in.next = zstdLoadBlock
	in.checksumSize = 0
	if header.HasCheckSum {
		in.checksumSize = 4
	}
	return nil
}

func (in *zstdLoadInput) reserve(bytes uint64) (*process.ExecutionTransientMemoryReservation, error) {
	if err := in.ctx.Err(); err != nil {
		return nil, err
	}
	reservation, err := in.admit(bytes)
	if canceled := in.ctx.Err(); canceled != nil {
		reservation.Release()
		return nil, canceled
	}
	var rejected *process.ExecutionResourceError
	if errors.As(err, &rejected) && rejected.Kind == process.ExecutionResourceErrorAdmission {
		return nil, moerr.NewResourceExhaustedf(in.ctx,
			"Zstd LOAD decoder memory budget exceeded (requested=%d used=%d cap=%d bytes)",
			rejected.Requested, rejected.Used, rejected.Cap)
	}
	return reservation, err
}
