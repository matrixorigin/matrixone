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
	"bytes"
	"context"
	"errors"
	"io"

	"github.com/klauspost/compress/zstd"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// ZstdLoadReader owns a LOAD source and one synchronous streaming decoder.
type ZstdLoadReader struct {
	input       zstdLoadInput
	decoder     *zstd.Decoder
	reservation *process.ExecutionTransientMemoryReservation
	window      uint64
	started     bool
}

// NewZstdLoadReader takes ownership of source without reading from it.
func NewZstdLoadReader(source io.ReadCloser) *ZstdLoadReader {
	return &ZstdLoadReader{input: zstdLoadInput{source: source}}
}

// Start admits the decoder after statement checks and before optional workers.
// Empty and skippable-only streams need no decoder.
func (r *ZstdLoadReader) Start(proc *process.Process) error {
	if r.started {
		return nil
	}
	in := &r.input
	in.ctx = proc.Ctx
	header, err := in.readDataHeader()
	if err == io.EOF {
		r.started = true
		return in.ctx.Err()
	}
	if err != nil {
		return err
	}
	window := header.WindowSize
	if header.SingleSegment {
		window = max(header.FrameContentSize, zstd.MinWindowSize)
		if window > zstd.MaxWindowSize {
			return zstd.ErrDecoderSizeExceeded
		}
	} else if window > zstd.MaxWindowSize {
		return zstd.ErrWindowSizeExceeded
	}
	if header.DictionaryID != 0 {
		return zstd.ErrUnknownDictionary
	}
	admit, err := proc.GetExecutionTransientMemoryAdmission()
	if err != nil {
		return err
	}

	// Window limits are not heap limits. Allow 2 MiB for block scratch and
	// tables, plus two page-rounded histories of at most twice the window.
	// A smaller window can still cause a replacement in low-memory mode.
	const page = 8 << 10
	history := (2*window + page - 1) &^ (page - 1)
	reservation, err := admit(2<<20 + 2*history)
	if canceled := in.ctx.Err(); canceled != nil {
		reservation.Release()
		return canceled
	}
	var rejected *process.ExecutionResourceError
	if errors.As(err, &rejected) && rejected.Kind == process.ExecutionResourceErrorAdmission {
		return moerr.NewResourceExhaustedf(in.ctx,
			"Zstd LOAD decoder memory budget exceeded (requested=%d used=%d cap=%d bytes)",
			rejected.Requested, rejected.Used, rejected.Cap)
	}
	if err != nil {
		return err
	}

	// Replay only the first data header. The decoder owns all subsequent
	// framing, including the content-size limit for single-segment frames.
	stream := io.MultiReader(bytes.NewReader(in.header[:header.HeaderSize]), in)
	decoder, err := zstd.NewReader(stream, zstd.WithDecoderConcurrency(1),
		zstd.WithDecoderLowmem(true), zstd.WithDecodeBuffersBelow(0),
		zstd.WithDecoderMaxWindow(window), zstd.WithDecoderMaxMemory(window))
	if err != nil {
		reservation.Release()
		return err
	}
	r.decoder, r.reservation, r.window, r.started = decoder, reservation, window, true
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
	if errors.Is(err, zstd.ErrWindowSizeExceeded) || errors.Is(err, zstd.ErrDecoderSizeExceeded) {
		return n, moerr.NewInvalidInputNoCtxf("Zstd LOAD frame exceeds the first frame's window limit of %d bytes", r.window)
	}
	return n, compressedReadError(err)
}

func (r *ZstdLoadReader) Close() error {
	src := r.input.source
	if src == nil {
		return nil
	}
	if r.decoder != nil {
		r.decoder.Close()
	}
	r.reservation.Release()
	*r = ZstdLoadReader{}
	return src.Close()
}

type zstdLoadInput struct {
	source    io.ReadCloser
	ctx       context.Context
	sourceErr error
	header    [18]byte // magic, descriptor, window, dictionary ID and content size
}

func (in *zstdLoadInput) readDataHeader() (header zstd.Header, err error) {
	for {
		n, err := io.ReadFull(in, in.header[:4])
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
			if _, err = io.ReadFull(in, in.header[size:size+1]); err != nil {
				return header, zstdLoadTruncation(err)
			}
		}
		// A terminal source error can arrive with the final header byte.
		// Surface it before reserving or decoding the frame.
		if in.sourceErr != nil && in.sourceErr != io.EOF {
			return header, in.sourceErr
		}
		if err != nil || !header.Skippable {
			return header, err
		}
		if _, err := io.CopyN(io.Discard, in, int64(header.SkippableSize)); err != nil {
			return header, zstdLoadTruncation(err)
		}
	}
}

// Save an error accompanying bytes until the next read. zstd uses io.ReadFull,
// which otherwise discards an error delivered with the last requested byte.
func (in *zstdLoadInput) Read(p []byte) (int, error) {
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
		in.sourceErr = compressedReadError(err)
	}
	if n != 0 {
		return n, nil
	}
	return 0, in.sourceErr
}

func zstdLoadTruncation(err error) error {
	if err == io.EOF {
		err = io.ErrUnexpectedEOF
	}
	return compressedReadError(err)
}
