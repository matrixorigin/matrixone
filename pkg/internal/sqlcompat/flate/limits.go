// Code generated from go1.26.4 src/compress/flate/inflate.go. DO NOT EDIT.

// Copyright 2009 The Go Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package flate

const maxNumLit = 286

// InternalError reports an encoder bug.
type InternalError string

func (e InternalError) Error() string { return "flate: internal error: " + string(e) }
