// Copyright 2021 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package tree

import (
	"strconv"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/defines"
)

type Family int32

const (
	UnknownFamily Family = iota
	IntFamily
	FloatFamily
	TimestampFamily
	DateFamily
	IntervalFamily
	TimeFamily
	StringFamily
	BitFamily
	BoolFamily
	JsonFamily
	EnumFamily
	SetFamily
	UuidFamily

	//test
	BlobFamily

	GeometryFamily

	ArrayFamily
)

type IntervalDurationField struct {
}

type GeoMetadata struct {
	SRID        uint32
	SRIDDefined bool
	// Subtype is the base geometry subtype name (POINT, LINESTRING, ...,
	// GEOMETRY for the generic/unconstrained form), normalized from the DDL
	// type keyword (e.g. POINT32 -> POINT, GEOGRAPHY -> GEOMETRY).
	Subtype string
	// Float32 is true for the GEOMETRY32 family of types (float32-coordinate
	// WKB); false for the float64 GEOMETRY family.
	Float32 bool
}

const defaultGeographySRID uint32 = 4326

// NewSpatialType builds a geometry column type from a DDL spatial type keyword,
// resolving the aliased forms:
//
//   - a trailing "32" (e.g. POINT32, GEOMETRY32) selects the float32 family;
//   - GEOGRAPHY[32] is the generic geometry with a default SRID of 4326.
//
// The base subtype is recorded in both FamilyString and GeoMetadata.Subtype.
func NewSpatialType(keyword string) *T {
	name := strings.ToUpper(strings.TrimSpace(keyword))
	isFloat32 := false
	if strings.HasSuffix(name, "32") {
		isFloat32 = true
		name = strings.TrimSuffix(name, "32")
	}
	srid := uint32(0)
	sridDefined := false
	if name == "GEOGRAPHY" {
		name = "GEOMETRY"
		srid = defaultGeographySRID
		sridDefined = true
	}
	locale := ""
	return &T{
		InternalType: InternalType{
			Family:       GeometryFamily,
			FamilyString: name,
			Locale:       &locale,
			Oid:          uint32(defines.MYSQL_TYPE_GEOMETRY),
			GeoMetadata: &GeoMetadata{
				SRID:        srid,
				SRIDDefined: sridDefined,
				Subtype:     name,
				Float32:     isFloat32,
			},
		},
	}
}

type PersistentUserDefinedTypeMetadata struct {
}

// for sql type
type InternalType struct {
	//the group of types that are compatible with each other
	Family       Family
	FamilyString string
	/*
		From: https://dev.mysql.com/doc/refman/8.0/en/numeric-type-syntax.html

		For integer data types, M indicates the maximum display width.
		The maximum display width is 255. Display width is unrelated to the range of values a type can store.
		For floating-point and fixed-point data types, M is the total number of digits that can be stored.

		M is the total number of digits (the width) and D is the number of digits after the decimal point (the scale).
	*/
	//the size or scale of the data type, such as number of bits or characters.
	Width int32

	/*
		From: https://dev.mysql.com/doc/refman/8.0/en/numeric-type-attributes.html
		display width
	*/
	//TODO: Fix Typo
	DisplayWith int32

	//the accuracy of the data type.
	Scale int32

	//Unsigned or not
	Unsigned bool

	//binary or not
	Binary bool

	Zerofill bool

	Locale *string

	//The slice containing the type of each tuple field.
	TupleContents []*T

	//the slice containing the labels of each tuple field.
	TupleLabels []string

	//type id
	Oid uint32

	// CastCharsetSpecified distinguishes an omitted CHARACTER SET clause from
	// an explicitly empty name on expression CHAR casts. CastCharsetName is
	// resolved through the same admission policy as CONVERT(... USING charset).
	CastCharsetSpecified bool
	CastCharsetName      string

	EnumValues []string

	//the type of array elements.
	ArrayContents *T

	//indicates whether the precision was explicitly set.
	//From https://dev.mysql.com/doc/refman/8.0/en/date-and-time-type-syntax.html
	//In mysql 8.0. Precision must be in the range 0 to 6.
	//A value of 0 signifies that there is no fractional part.
	//If omitted, the default precision is 0. (This differs from the standard SQL default of 6, for compatibility with previous MySQL versions.)
	// if Precision > 0, the precision
	// if TimePrecisionIsSet = true and precision = 0, then the precision = 0
	// if TimePrecisionIsSet = false and precision = 0, then the precision has not been indicated,
	//	so the default value is 0.
	TimePrecisionIsSet bool

	//interval type
	IntervalDurationField *IntervalDurationField

	//geospatial types.
	GeoMetadata *GeoMetadata

	//user defined types that are not arrays.
	UDTMetadata *PersistentUserDefinedTypeMetadata
}

func (node *InternalType) Format(ctx *FmtCtx) {
	fs := strings.ToLower(node.FamilyString)
	geo := node.GeoMetadata
	// GEOGRAPHY[32] carries the default SRID in syntax, including in CAST
	// targets where an appended SRID clause would be invalid.
	geography := ctx.preserveExecutableSyntax && fs == "geometry" &&
		geo != nil && geo.SRIDDefined && geo.SRID == defaultGeographySRID
	if geography {
		fs = "geography"
	}
	ctx.WriteString(fs)
	if ctx.preserveExecutableSyntax && geo != nil && geo.Float32 {
		ctx.WriteString("32")
	}

	switch fs {
	case "set", "enum":
		if len(node.EnumValues) > 0 {
			ctx.WriteByte('(')
			for i, enum := range node.EnumValues {
				if ctx.preserveExecutableSyntax {
					ctx.WriteStringQuote(enum)
				} else {
					ctx.WriteByte('"')
					ctx.WriteString(enum)
					ctx.WriteByte('"')
				}
				if i < len(node.EnumValues)-1 {
					ctx.WriteByte(',')
				}

			}
			ctx.WriteByte(')')
		}
	case "char":
		if node.DisplayWith >= 0 {
			ctx.WriteByte('(')
			ctx.WriteString(strconv.FormatInt(int64(node.DisplayWith), 10))
			ctx.WriteByte(')')
		}
	case "varchar":
		if node.DisplayWith >= 0 {
			ctx.WriteByte('(')
			ctx.WriteString(strconv.FormatInt(int64(node.DisplayWith), 10))
			ctx.WriteByte(')')
		}
	case "binary":
		if node.DisplayWith >= 0 {
			ctx.WriteByte('(')
			ctx.WriteString(strconv.FormatInt(int64(node.DisplayWith), 10))
			ctx.WriteByte(')')
		}
	case "varbinary":
		if node.DisplayWith >= 0 {
			ctx.WriteByte('(')
			ctx.WriteString(strconv.FormatInt(int64(node.DisplayWith), 10))
			ctx.WriteByte(')')
		}
	case "vecf32", "vecf64", "vecbf16", "vecf16", "vecint8", "vecuint8", "vecf8", "vecf4":
		if node.DisplayWith >= 0 {
			// Prints 'vecf32(4)'
			ctx.WriteByte('(')
			ctx.WriteString(strconv.FormatInt(int64(node.DisplayWith), 10))
			ctx.WriteByte(')')
		}
	case "array":
		if node.ArrayContents != nil {
			ctx.WriteByte('(')
			node.ArrayContents.InternalType.Format(ctx)
			ctx.WriteByte(')')
		}
	case "time", "timestamp", "datetime":
		if node.Scale > 0 {
			ctx.WriteByte('(')
			ctx.WriteString(strconv.FormatInt(int64(node.Scale), 10))
			ctx.WriteByte(')')
		}
	default:
		// FLOAT(p,0) and FLOAT(p) can select different widths. DOUBLE
		// and REAL also distinguish an explicit zero scale from omission.
		explicitZeroScale := ctx.preserveExecutableSyntax && node.Scale == 0 && node.DisplayWith > 0 &&
			(fs == "float" || fs == "double" || fs == "real")
		if node.Scale > 0 || explicitZeroScale {
			ctx.WriteByte('(')
			if node.DisplayWith == -1 {
				ctx.WriteString(strconv.FormatInt(int64(0), 10))
			} else {
				ctx.WriteString(strconv.FormatInt(int64(node.DisplayWith), 10))
			}
			ctx.WriteString(", ")
			ctx.WriteString(strconv.FormatInt(int64(node.Scale), 10))
			ctx.WriteByte(')')
		} else if node.DisplayWith > 0 || node.DisplayWith == -1 {
			ctx.WriteByte('(')
			if node.DisplayWith == -1 {
				ctx.WriteString(strconv.FormatInt(int64(0), 10))
			} else {
				ctx.WriteString(strconv.FormatInt(int64(node.DisplayWith), 10))
			}
			ctx.WriteByte(')')
		}
	}

	if node.Unsigned {
		if fs != "" {
			ctx.WriteByte(' ')
		}
		ctx.WriteString("unsigned")
	}
	if node.Zerofill {
		ctx.WriteString(" zerofill")
	}
	if geo != nil && geo.SRIDDefined && !geography {
		ctx.WriteString(" srid ")
		ctx.WriteString(strconv.FormatUint(uint64(geo.SRID), 10))
	}
}

func (node *InternalType) formatCastTarget(ctx *FmtCtx) {
	if !ctx.preserveExecutableSyntax {
		node.Format(ctx)
		return
	}
	name := strings.ToLower(node.FamilyString)
	if node.Oid == uint32(defines.MYSQL_TYPE_LONGLONG) && (name == "int" || name == "integer") {
		// The SIGNED/UNSIGNED prefix selects a 64-bit cast. An INT or
		// INTEGER followed by UNSIGNED is a 32-bit column type.
		if node.Unsigned {
			ctx.WriteString("unsigned ")
		} else {
			ctx.WriteString("signed ")
		}
		ctx.WriteString(name)
		return
	}
	node.Format(ctx)
}

// sql type
type T struct {
	InternalType InternalType
}

type LengthScaleOpt struct {
	DisplayWith int32
	Scale       int32
}

const (
	DefaultDisplayWidth   = -1
	NotDefineDisplayWidth = 0
	NotDefineDec          = -1
)

func GetDisplayWith(val int32) int32 {
	if val == 0 {
		return DefaultDisplayWidth
	}
	return val
}

////fractional seconds precision in TIME,DATETIME,TIMESTAMP
//Fsp int

var (
	emptyLocale = ""
)

var (
	TYPE_TINY = &T{InternalType: InternalType{
		Family: IntFamily,
		Width:  8,
		Locale: &emptyLocale,
		Oid:    uint32(defines.MYSQL_TYPE_TINY),
	}}

	TYPE_SHORT = &T{InternalType: InternalType{
		Family: IntFamily,
		Width:  16,
		Locale: &emptyLocale,
		Oid:    uint32(defines.MYSQL_TYPE_SHORT),
	}}

	TYPE_LONG = &T{InternalType: InternalType{
		Family: IntFamily,
		Width:  32,
		Locale: &emptyLocale,
		Oid:    uint32(defines.MYSQL_TYPE_LONG),
	}}

	TYPE_FLOAT = &T{InternalType: InternalType{
		Family: FloatFamily,
		Width:  32,
		Locale: &emptyLocale,
		Oid:    uint32(defines.MYSQL_TYPE_FLOAT),
	}}

	TYPE_DOUBLE = &T{InternalType: InternalType{
		Family: FloatFamily,
		Width:  64,
		Locale: &emptyLocale,
		Oid:    uint32(defines.MYSQL_TYPE_DOUBLE),
	}}

	TYPE_NULL = &T{InternalType: InternalType{
		Family: UnknownFamily,
		Locale: &emptyLocale,
		Oid:    uint32(defines.MYSQL_TYPE_NULL),
	}}

	TYPE_TIMESTAMP = &T{InternalType: InternalType{
		Family:             TimestampFamily,
		Scale:              0,
		TimePrecisionIsSet: false,
		Locale:             &emptyLocale,
		Oid:                uint32(defines.MYSQL_TYPE_TIMESTAMP),
	}}

	TYPE_LONGLONG = &T{InternalType: InternalType{
		Family: IntFamily,
		Width:  64,
		Locale: &emptyLocale,
		Oid:    uint32(defines.MYSQL_TYPE_LONGLONG),
	}}

	TYPE_INT24 = &T{InternalType: InternalType{
		Family: IntFamily,
		Width:  24,
		Locale: &emptyLocale,
		Oid:    uint32(defines.MYSQL_TYPE_INT24),
	}}

	TYPE_DATE = &T{InternalType: InternalType{
		Family: DateFamily,
		Locale: &emptyLocale,
		Oid:    uint32(defines.MYSQL_TYPE_DATE),
	}}

	TYPE_DURATION = &T{InternalType: InternalType{
		Family:                IntervalFamily,
		Scale:                 0,
		TimePrecisionIsSet:    false,
		Locale:                &emptyLocale,
		Oid:                   uint32(defines.MYSQL_TYPE_TIME),
		IntervalDurationField: &IntervalDurationField{},
	}}

	TYPE_TIME = &T{InternalType: InternalType{
		Family:             TimeFamily,
		Scale:              0,
		TimePrecisionIsSet: false,
		Locale:             &emptyLocale,
		Oid:                uint32(defines.MYSQL_TYPE_TIME),
	}}

	TYPE_DATETIME = &T{InternalType: InternalType{
		Family:             TimestampFamily,
		Scale:              0,
		TimePrecisionIsSet: false,
		Locale:             &emptyLocale,
		Oid:                uint32(defines.MYSQL_TYPE_DATETIME),
	}}

	TYPE_YEAR = &T{InternalType: InternalType{
		Family: IntFamily,
		Width:  16,
		Locale: &emptyLocale,
		Oid:    uint32(defines.MYSQL_TYPE_YEAR),
	}}

	TYPE_NEWDATE = &T{InternalType: InternalType{
		Family: DateFamily,
		Locale: &emptyLocale,
		Oid:    uint32(defines.MYSQL_TYPE_NEWDATE),
	}}

	TYPE_VARCHAR = &T{InternalType: InternalType{
		Family: StringFamily,
		Locale: &emptyLocale,
		Oid:    uint32(defines.MYSQL_TYPE_VARCHAR),
	}}

	TYPE_BINARY = &T{InternalType: InternalType{
		Family: StringFamily,
		Locale: &emptyLocale,
		Oid:    uint32(defines.MYSQL_TYPE_VARCHAR),
	}}

	TYPE_VARBINARY = &T{InternalType: InternalType{
		Family: StringFamily,
		Locale: &emptyLocale,
		Oid:    uint32(defines.MYSQL_TYPE_VARCHAR),
	}}

	TYPE_BIT = &T{InternalType: InternalType{
		Family: BitFamily,
		Locale: &emptyLocale,
		Oid:    uint32(defines.MYSQL_TYPE_BIT),
	}}

	TYPE_BOOL = &T{InternalType: InternalType{
		Family: BoolFamily,
		Locale: &emptyLocale,
		Oid:    uint32(defines.MYSQL_TYPE_BOOL),
	}}

	TYPE_JSON = &T{InternalType: InternalType{
		Family: JsonFamily,
		Locale: &emptyLocale,
		Oid:    uint32(defines.MYSQL_TYPE_JSON)}}

	TYPE_UUID = &T{InternalType: InternalType{
		Family: UuidFamily,
		Locale: &emptyLocale,
		Oid:    uint32(defines.MYSQL_TYPE_UUID)}}

	TYPE_ENUM = &T{InternalType: InternalType{
		Family: EnumFamily,
		Locale: &emptyLocale,
		Oid:    uint32(defines.MYSQL_TYPE_ENUM),
	}}

	TYPE_SET = &T{InternalType: InternalType{
		Family: SetFamily,
		Locale: &emptyLocale,
		Oid:    uint32(defines.MYSQL_TYPE_SET),
	}}

	TYPE_TINY_BLOB = &T{InternalType: InternalType{
		Family: BlobFamily,
		Locale: &emptyLocale,
		Oid:    uint32(defines.MYSQL_TYPE_TINY_BLOB)}}

	TYPE_MEDIUM_BLOB = &T{InternalType: InternalType{
		Family: BlobFamily,
		Locale: &emptyLocale,
		Oid:    uint32(defines.MYSQL_TYPE_MEDIUM_BLOB),
	}}

	TYPE_LONG_BLOB = &T{InternalType: InternalType{
		Family: BlobFamily,
		Locale: &emptyLocale,
		Oid:    uint32(defines.MYSQL_TYPE_LONG_BLOB),
	}}

	TYPE_BLOB = &T{InternalType: InternalType{
		Family: BlobFamily,
		Locale: &emptyLocale,
		Oid:    uint32(defines.MYSQL_TYPE_BLOB),
	}}

	TYPE_TEXT = &T{InternalType: InternalType{
		Family: BlobFamily,
		Locale: &emptyLocale,
		Oid:    uint32(defines.MYSQL_TYPE_TEXT),
	}}

	TYPE_VARSTRING = &T{InternalType: InternalType{
		Family: StringFamily,
		Locale: &emptyLocale,
		Oid:    uint32(defines.MYSQL_TYPE_VAR_STRING),
	}}

	TYPE_STRING = &T{InternalType: InternalType{
		Family: StringFamily,
		Locale: &emptyLocale,
		Oid:    uint32(defines.MYSQL_TYPE_STRING),
	}}

	TYPE_GEOMETRY = &T{InternalType: InternalType{
		Family: GeometryFamily,
		Locale: &emptyLocale,
		Oid:    uint32(defines.MYSQL_TYPE_GEOMETRY),
	}}
)
