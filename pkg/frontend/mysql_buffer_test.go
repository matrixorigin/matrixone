// Copyright 2021 - 2024 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package frontend

import (
	"bytes"
	cryptorand "crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/binary"
	"encoding/pem"
	"fmt"
	"io"
	"math/big"
	"math/rand"
	"net"
	"reflect"
	"testing"
	"testing/synctest"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/prashantv/gostub"
	"github.com/smartystreets/goconvey/convey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/config"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
)

func ReadPacketForTest(c *Conn) ([]byte, error) {
	// Requests > 16MB
	payloads := make([][]byte, 0)
	totalLength := 0
	var finalPayload []byte
	var payload []byte
	var err error
	defer func() {
		for i := range payloads {
			c.allocator.Free(payloads[i])
		}
	}()

	for {
		var packetLength int
		err = c.ReadNBytesIntoBuf(c.header[:], HeaderLengthOfTheProtocol)
		if err != nil {
			return nil, err
		}
		packetLength = int(uint32(c.header[0]) | uint32(c.header[1])<<8 | uint32(c.header[2])<<16)
		sequenceId := c.header[3]
		c.sequenceId = sequenceId + 1

		if packetLength == 0 {
			break
		}
		totalLength += packetLength
		err = c.CheckAllowedPacketSize(totalLength)
		if err != nil {
			return nil, err
		}

		if totalLength != int(MaxPayloadSize) && len(payloads) == 0 {
			signalPayload := make([]byte, totalLength)
			err = c.ReadNBytesIntoBuf(signalPayload, totalLength)
			if err != nil {
				return nil, err
			}
			return signalPayload, nil
		}

		payload, err = c.ReadOnePayload(packetLength)
		if err != nil {
			return nil, err
		}

		payloads = append(payloads, payload)

		if uint32(packetLength) != MaxPayloadSize {
			break
		}
	}

	if totalLength > 0 {
		finalPayload = make([]byte, totalLength)
	}

	copyIndex := 0
	for _, eachPayload := range payloads {
		copy(finalPayload[copyIndex:], eachPayload)
		copyIndex += len(eachPayload)
	}
	return finalPayload, nil
}

func stumblingToWrite(t *testing.T, conn net.Conn, packet []byte) {
	numParts := rand.Intn(3) + 2
	splitPacket := make([][]byte, numParts)
	currentIndex := 0
	for i := 0; i < numParts-1; i++ {
		remainingElements := len(packet) - currentIndex
		maxSize := remainingElements - (numParts - i - 1)
		partSize := rand.Intn(maxSize) + 1
		splitPacket[i] = packet[currentIndex : currentIndex+partSize]
		currentIndex += partSize
	}
	splitPacket[numParts-1] = packet[currentIndex:]
	for i := range splitPacket {
		_, err := conn.Write(splitPacket[i])
		assert.Nil(t, err)
	}
}

func hasData(conn net.Conn) (bool, error) {
	timeout := 1 * time.Second
	conn.SetReadDeadline(time.Now().Add(timeout))
	buf := make([]byte, 1)
	n, err := conn.Read(buf)
	conn.SetReadDeadline(time.Time{})

	if err != nil {
		if netErr, ok := err.(net.Error); ok && netErr.Timeout() {
			return false, nil
		}
		if err == io.EOF {
			return false, nil
		}
		return false, err
	}
	return n > 0, nil
}

func generateRandomBytes(n int) []byte {
	data := make([]byte, n)
	randomIndex := rand.Intn(len(data))
	data[randomIndex] = 1
	return data
}

func TestConnCountsCompletedOutputPackets(t *testing.T) {
	_, conn := newTestConn(t, NewLeakCheckAllocator())
	defer conn.Close()
	ses := &Session{}
	conn.SetSession(ses)

	for range 2 {
		assert.NoError(t, conn.BeginPacket())
		assert.NoError(t, conn.Append([]byte("x")...))
		assert.NoError(t, conn.FinishedPacket())
	}
	assert.NoError(t, conn.Flush())
	assert.Equal(t, int64(2), ses.GetFlushPacketCnt())

	assert.NoError(t, conn.Write([]byte{defines.OKHeader}))
	assert.Equal(t, int64(3), ses.GetFlushPacketCnt())
}

func TestLegacyPacketCounterAliases(t *testing.T) {
	ses := &Session{}
	ses.CountFlushPackage(2)
	ses.CountFlushPackage(3)
	assert.Equal(t, int64(5), ses.GetFlushPacketCnt())
	assert.Equal(t, int64(5), ses.GetFlushPacketCnt())
}

type partialWriteConn struct {
	testConn
	limit int
}

func (c *partialWriteConn) Write(buf []byte) (int, error) {
	n := min(c.limit, len(buf))
	c.data = append(c.data, buf[:n]...)
	return n, io.ErrUnexpectedEOF
}

func TestConnCountsPartialWriteFacts(t *testing.T) {
	underlying := &partialWriteConn{limit: 5}
	sv, err := getSystemVariables("test/system_vars_config.toml")
	assert.NoError(t, err)
	setSessionAlloc("", NewLeakCheckAllocator())
	conn, err := NewIOSession(underlying, config.NewParameterUnit(sv, nil, nil, nil), "")
	assert.NoError(t, err)
	defer conn.Close()
	ses := &Session{}
	conn.SetSession(ses)

	data := append(makePacket([]byte("a"), 0), makePacket([]byte("b"), 1)...)
	assert.ErrorIs(t, conn.WriteToConn(data), io.ErrUnexpectedEOF)
	assert.Equal(t, 5, ses.GetOutputBytes())
	assert.Equal(t, int64(1), ses.GetFlushPacketCnt())
}

// An in-memory write can finish within a single clock tick. Advance the
// synctest clock only while the underlying connection is writing.
type timedWriteConn struct{ net.Conn }

func (c timedWriteConn) Write(buf []byte) (int, error) {
	time.Sleep(time.Millisecond)
	return c.Conn.Write(buf)
}

func TestConnMeasuresOnlyPhysicalOutputWrite(t *testing.T) {
	underlying := &partialWriteConn{limit: 5}
	sv, err := getSystemVariables("test/system_vars_config.toml")
	assert.NoError(t, err)
	setSessionAlloc("", NewLeakCheckAllocator())
	conn, err := NewIOSession(underlying, config.NewParameterUnit(sv, nil, nil, nil), "")
	assert.NoError(t, err)
	defer conn.Close()

	synctest.Test(t, func(t *testing.T) {
		conn.conn = timedWriteConn{conn.conn}
		tracker := new(responseOutputWaitTracker)
		conn.setResponseOutputWaitTracker(tracker)
		counter := new(perfcounter.CounterSet)
		err := conn.withOutputCounter(counter, func() error {
			return conn.WriteToConn([]byte("physical-write"))
		})
		assert.ErrorIs(t, err, io.ErrUnexpectedEOF)
		assert.Equal(t, time.Millisecond.Nanoseconds(), counter.ProtocolOutputWaitNS.Load())
		assert.Equal(t, counter.ProtocolOutputWaitNS.Load(), tracker.totalNS.Load())
		assert.Equal(t, tracker.totalNS.Load(), tracker.operatorNS.Load())
		assert.Nil(t, conn.outputCounter.Load())
		assert.Same(t, tracker, conn.responseOutputWait.Load())
		conn.setResponseOutputWaitTracker(nil)
	})
}

func TestConnMeasuresDelayedBufferedFlush(t *testing.T) {
	underlying, conn := newTestConn(t, NewLeakCheckAllocator())
	defer conn.Close()

	synctest.Test(t, func(t *testing.T) {
		conn.conn = timedWriteConn{conn.conn}
		tracker := new(responseOutputWaitTracker)
		conn.setResponseOutputWaitTracker(tracker)
		assert.NoError(t, conn.BeginPacket())
		assert.NoError(t, conn.Append([]byte("buffered")...))
		assert.NoError(t, conn.FinishedPacket())
		assert.Empty(t, underlying.data)
		assert.Zero(t, tracker.totalNS.Load())

		assert.NoError(t, conn.Flush())
		assert.NotEmpty(t, underlying.data)
		assert.Equal(t, time.Millisecond.Nanoseconds(), tracker.totalNS.Load())
		assert.Zero(t, tracker.operatorNS.Load())
	})
}

func TestMySQLProtocolRead(t *testing.T) {
	var err error
	tConn := &testConn{}
	defer tConn.Close()

	sv, err := getSystemVariables("test/system_vars_config.toml")
	sv.SessionTimeout.Duration = 24 * time.Hour
	assert.Nil(t, err)
	pu := config.NewParameterUnit(sv, nil, nil, nil)
	setSessionAlloc("", NewLeakCheckAllocator())
	cm, err := NewIOSession(tConn, pu, "")
	assert.Nil(t, err)
	cm.allowedPacketSize.Store(int64(MaxPayloadSize) * 16)
	convey.Convey("read small packet < 1MB", t, func() {
		exceptPayload := make([][]byte, 0)
		actualPayload := make([][]byte, 0)
		repeat := 5
		packetSize := 1024 * 5 // 5KB
		{
			for i := 0; i < repeat; i++ {
				header := make([]byte, 4)
				binary.LittleEndian.PutUint32(header, uint32(packetSize))
				header[3] = byte(i)

				payload := generateRandomBytes(packetSize)
				exceptPayload = append(exceptPayload, payload)
				_, err := tConn.Write(append(header, payload...))
				assert.Nil(t, err)
			}
		}
		var data []byte
		for i := 0; i < repeat; i++ {
			data, err = cm.Read()
			assert.Nil(t, err)
			actualPayload = append(actualPayload, data)
		}
		convey.So(err, convey.ShouldBeNil)
		convey.So(reflect.DeepEqual(actualPayload, exceptPayload), convey.ShouldBeTrue)
	})

	convey.Convey("read small packet > 1MB", t, func() {
		exceptPayload := make([][]byte, 0)
		actualPayload := make([][]byte, 0)
		repeat := 5
		packetSize := 1024 * 1024 * 5 // 5MB
		{
			for i := 0; i < repeat; i++ {
				header := make([]byte, 4)
				binary.LittleEndian.PutUint32(header, uint32(packetSize))
				header[3] = byte(i)

				payload := generateRandomBytes(packetSize)
				exceptPayload = append(exceptPayload, payload)
				_, err := tConn.Write(append(header, payload...))
				assert.Nil(t, err)
			}
		}
		var data []byte
		for i := 0; i < repeat; i++ {
			data, err = cm.Read()
			assert.Nil(t, err)
			actualPayload = append(actualPayload, data)
		}
		convey.So(err, convey.ShouldBeNil)
		convey.So(reflect.DeepEqual(actualPayload, exceptPayload), convey.ShouldBeTrue)

	})

	convey.Convey("read big packet", t, func() {
		exceptPayload := make([]byte, 0)
		{
			packetSize := MaxPayloadSize // 16MB
			totalPackets := 3

			for i := 0; i < totalPackets; i++ {
				header := make([]byte, 4)
				if i == 2 {
					packetSize -= 1
				}
				binary.LittleEndian.PutUint32(header[:4], packetSize)
				header[3] = byte(i)

				payload := generateRandomBytes(int(packetSize))
				exceptPayload = append(exceptPayload, payload...)
				_, err := tConn.Write(append(header, payload...))
				assert.Nil(t, err)
			}
		}

		actualPayload, err := cm.Read()
		assert.Nil(t, err)
		convey.So(err, convey.ShouldBeNil)
		convey.So(reflect.DeepEqual(actualPayload, exceptPayload), convey.ShouldBeTrue)

	})

	convey.Convey("read big packet, the last package size is equal to 16MB", t, func() {
		exceptPayload := make([]byte, 0)
		{
			packetSize := MaxPayloadSize // 16MB
			totalPackets := 3

			for i := 0; i < totalPackets; i++ {
				header := make([]byte, 4)
				binary.LittleEndian.PutUint32(header[:4], packetSize)
				header[3] = byte(i)
				payload := generateRandomBytes(int(packetSize))
				exceptPayload = append(exceptPayload, payload...)
				_, err := tConn.Write(append(header, payload...))
				assert.Nil(t, err)
			}
			header := make([]byte, 4)
			binary.LittleEndian.PutUint32(header[:4], 0)
			header[3] = byte(totalPackets)
			_, err := tConn.Write(header)
			assert.Nil(t, err)
		}

		actualPayload, err := cm.Read()
		assert.Nil(t, err)
		convey.So(err, convey.ShouldBeNil)
		convey.So(reflect.DeepEqual(actualPayload, exceptPayload), convey.ShouldBeTrue)
	})
}

func TestMySQLProtocolReadInBadNetwork(t *testing.T) {
	var err error
	tConn := &testConn{}
	defer tConn.Close()

	sv, err := getSystemVariables("test/system_vars_config.toml")
	sv.SessionTimeout.Duration = 24 * time.Hour
	assert.Nil(t, err)
	pu := config.NewParameterUnit(sv, nil, nil, nil)
	setSessionAlloc("", NewLeakCheckAllocator())
	cm, err := NewIOSession(tConn, pu, "")
	assert.Nil(t, err)
	cm.allowedPacketSize.Store(int64(MaxPayloadSize) * 16)
	convey.Convey("Bad Network: read small packet < 1MB", t, func() {
		exceptPayload := make([][]byte, 0)
		actualPayload := make([][]byte, 0)
		repeat := 5
		packetSize := 1024 * 5 // 5KB
		{
			for i := 0; i < repeat; i++ {
				header := make([]byte, 4)
				binary.LittleEndian.PutUint32(header, uint32(packetSize))
				header[3] = byte(i)

				payload := generateRandomBytes(packetSize)
				exceptPayload = append(exceptPayload, payload)
				stumblingToWrite(t, tConn, append(header, payload...))
			}
		}
		var data []byte
		for i := 0; i < repeat; i++ {
			data, err = cm.Read()
			assert.Nil(t, err)
			actualPayload = append(actualPayload, data)
		}
		convey.So(err, convey.ShouldBeNil)
		convey.So(reflect.DeepEqual(actualPayload, exceptPayload), convey.ShouldBeTrue)
	})

	convey.Convey("Bad Network: read small packet > 1MB", t, func() {
		exceptPayload := make([][]byte, 0)
		actualPayload := make([][]byte, 0)
		repeat := 5
		packetSize := 1024 * 1024 * 5 // 5MB
		{
			for i := 0; i < repeat; i++ {
				header := make([]byte, 4)
				binary.LittleEndian.PutUint32(header, uint32(packetSize))
				header[3] = byte(i)

				payload := generateRandomBytes(packetSize)
				exceptPayload = append(exceptPayload, payload)
				stumblingToWrite(t, tConn, append(header, payload...))
			}
		}
		var data []byte
		for i := 0; i < repeat; i++ {
			data, err = cm.Read()
			assert.Nil(t, err)
			actualPayload = append(actualPayload, data)
		}
		convey.So(err, convey.ShouldBeNil)
		convey.So(reflect.DeepEqual(actualPayload, exceptPayload), convey.ShouldBeTrue)

	})

	convey.Convey("Bad Network: read big packet", t, func() {
		exceptPayload := make([]byte, 0)
		{
			packetSize := MaxPayloadSize // 16MB
			totalPackets := 3

			for i := 0; i < totalPackets; i++ {
				header := make([]byte, 4)
				if i == 2 {
					packetSize -= 1
				}
				binary.LittleEndian.PutUint32(header[:4], packetSize)
				header[3] = byte(i)

				payload := generateRandomBytes(int(packetSize))
				exceptPayload = append(exceptPayload, payload...)
				stumblingToWrite(t, tConn, append(header, payload...))
			}
		}

		actualPayload, err := cm.Read()
		assert.Nil(t, err)
		convey.So(err, convey.ShouldBeNil)
		convey.So(reflect.DeepEqual(actualPayload, exceptPayload), convey.ShouldBeTrue)

	})

	convey.Convey("Bad Network: read big packet, the last package size is equal to 16MB", t, func() {
		exceptPayload := make([]byte, 0)
		{
			packetSize := MaxPayloadSize // 16MB
			totalPackets := 3

			for i := 0; i < totalPackets; i++ {
				header := make([]byte, 4)
				binary.LittleEndian.PutUint32(header[:4], packetSize)
				header[3] = byte(i)
				payload := generateRandomBytes(int(packetSize))
				exceptPayload = append(exceptPayload, payload...)
				stumblingToWrite(t, tConn, append(header, payload...))
			}
			header := make([]byte, 4)
			binary.LittleEndian.PutUint32(header[:4], 0)
			header[3] = byte(totalPackets)
			_, err := tConn.Write(header)
			assert.Nil(t, err)
		}

		actualPayload, err := cm.Read()
		assert.Nil(t, err)
		convey.So(err, convey.ShouldBeNil)
		convey.So(reflect.DeepEqual(actualPayload, exceptPayload), convey.ShouldBeTrue)
	})
}

func TestMySQLProtocolWriteRows(t *testing.T) {
	var err error
	sv, err := getSystemVariables("test/system_vars_config.toml")
	sv.SessionTimeout.Duration = 5 * time.Minute
	assert.Nil(t, err)
	pu := config.NewParameterUnit(sv, nil, nil, nil)
	setSessionAlloc("", NewLeakCheckAllocator())
	convey.Convey("test write packet", t, func() {
		rows := 20
		tConn := &testConn{}
		defer tConn.Close()

		cWriter, err := NewIOSession(tConn, pu, "")
		assert.Nil(t, err)
		cReader, err := NewIOSession(tConn, pu, "")
		assert.Nil(t, err)
		cReader.allowedPacketSize.Store(int64(MaxPayloadSize) * 16)
		exceptPayload := make([][]byte, 0)
		actualPayload := make([][]byte, 0)
		columns := rand.Intn(20) + 1
		fieldSize := rand.Intn(20) + 1
		{
			var err error
			for i := 0; i < rows; i++ {
				exceptRow := make([]byte, 0)
				err = cWriter.BeginPacket()
				assert.Nil(t, err)
				for j := 0; j < columns; j++ {
					field := generateRandomBytes(fieldSize)
					exceptRow = append(exceptRow, field...)
					err = cWriter.Append(field...)
					assert.Nil(t, err)
				}
				exceptPayload = append(exceptPayload, exceptRow)
				err = cWriter.FinishedPacket()
				assert.Nil(t, err)
			}
			err = cWriter.Flush()
			assert.Nil(t, err)
		}

		var data []byte
		for i := 0; i < rows; i++ {
			data, err = ReadPacketForTest(cReader)
			assert.Nil(t, err)
			actualPayload = append(actualPayload, data)
		}
		remain, err := hasData(tConn)
		convey.So(err, convey.ShouldBeNil)
		convey.So(reflect.DeepEqual(actualPayload, exceptPayload), convey.ShouldBeTrue)
		convey.So(remain, convey.ShouldBeFalse)

	})

	convey.Convey("test write packet when row size > 1MB", t, func() {
		rows := 2
		convey.Convey("many columns", func() {
			tConn := &testConn{}
			defer tConn.Close()

			cWriter, err := NewIOSession(tConn, pu, "")
			assert.Nil(t, err)
			cReader, err := NewIOSession(tConn, pu, "")
			assert.Nil(t, err)
			cReader.allowedPacketSize.Store(int64(MaxPayloadSize) * 16)
			exceptPayload := make([][]byte, 0)
			actualPayload := make([][]byte, 0)
			columns := 1024
			fieldSize := 4 * 1024
			{
				var err error
				for i := 0; i < rows; i++ {
					exceptRow := make([]byte, 0)
					err = cWriter.BeginPacket()
					assert.Nil(t, err)
					for j := 0; j < columns; j++ {
						field := generateRandomBytes(fieldSize)
						exceptRow = append(exceptRow, field...)
						err = cWriter.Append(field...)
						assert.Nil(t, err)
					}
					exceptPayload = append(exceptPayload, exceptRow)
					err = cWriter.FinishedPacket()
					assert.Nil(t, err)
				}
				err = cWriter.Flush()
				assert.Nil(t, err)
			}
			var data []byte

			for i := 0; i < rows; i++ {
				data, err = ReadPacketForTest(cReader)
				assert.Nil(t, err)
				actualPayload = append(actualPayload, data)
			}
			remain, err := hasData(tConn)
			convey.So(err, convey.ShouldBeNil)
			convey.So(reflect.DeepEqual(actualPayload, exceptPayload), convey.ShouldBeTrue)
			convey.So(remain, convey.ShouldBeFalse)
		})
		convey.Convey("big field size", func() {
			tConn := &testConn{}
			defer tConn.Close()

			cWriter, err := NewIOSession(tConn, pu, "")
			assert.Nil(t, err)
			cReader, err := NewIOSession(tConn, pu, "")
			assert.Nil(t, err)
			cReader.allowedPacketSize.Store(int64(MaxPayloadSize) * 16)
			exceptPayload := make([][]byte, 0)
			actualPayload := make([][]byte, 0)
			columns := 2
			fieldSize := 1024 * 1024 * 2
			{
				var err error
				for i := 0; i < rows; i++ {
					exceptRow := make([]byte, 0)
					err = cWriter.BeginPacket()
					assert.Nil(t, err)
					for j := 0; j < columns; j++ {
						field := generateRandomBytes(fieldSize)
						exceptRow = append(exceptRow, field...)
						err = cWriter.Append(field...)
						assert.Nil(t, err)
					}
					exceptPayload = append(exceptPayload, exceptRow)
					err = cWriter.FinishedPacket()
					assert.Nil(t, err)

				}
				err = cWriter.Flush()
				assert.Nil(t, err)
			}
			var data []byte

			for i := 0; i < rows; i++ {
				data, err = ReadPacketForTest(cReader)
				assert.Nil(t, err)
				actualPayload = append(actualPayload, data)
			}
			remain, err := hasData(tConn)
			convey.So(err, convey.ShouldBeNil)
			convey.So(reflect.DeepEqual(actualPayload, exceptPayload), convey.ShouldBeTrue)
			convey.So(remain, convey.ShouldBeFalse)
		})
	})

	convey.Convey("test write packet when sometime buffer size >= 16MB", t, func() {
		rows := 1
		convey.Convey("big field size", func() {
			tConn := &testConn{}
			defer tConn.Close()

			cWriter, err := NewIOSession(tConn, pu, "")
			assert.Nil(t, err)
			cReader, err := NewIOSession(tConn, pu, "")
			assert.Nil(t, err)
			cReader.allowedPacketSize.Store(int64(MaxPayloadSize) * 16)
			exceptPayload := make([][]byte, 0)
			actualPayload := make([][]byte, 0)
			columns := 2
			fieldSize := 1024 * 1024 * 20
			{
				var err error
				for i := 0; i < rows; i++ {
					exceptRow := make([]byte, 0)
					err = cWriter.BeginPacket()
					assert.Nil(t, err)
					for j := 0; j < columns; j++ {
						field := generateRandomBytes(fieldSize)
						exceptRow = append(exceptRow, field...)
						err = cWriter.Append(field...)
						assert.Nil(t, err)
					}
					exceptPayload = append(exceptPayload, exceptRow)
					err = cWriter.FinishedPacket()
					assert.Nil(t, err)

				}
				err = cWriter.Flush()
				assert.Nil(t, err)
			}
			var data []byte

			for i := 0; i < rows; i++ {
				data, err = ReadPacketForTest(cReader)
				assert.Nil(t, err)
				actualPayload = append(actualPayload, data)
			}
			remain, err := hasData(tConn)
			convey.So(err, convey.ShouldBeNil)
			convey.So(reflect.DeepEqual(actualPayload, exceptPayload), convey.ShouldBeTrue)
			convey.So(remain, convey.ShouldBeFalse)
		})

		convey.Convey("big columns number", func() {
			tConn := &testConn{}
			defer tConn.Close()

			cWriter, err := NewIOSession(tConn, pu, "")
			assert.Nil(t, err)
			cReader, err := NewIOSession(tConn, pu, "")
			assert.Nil(t, err)
			cReader.allowedPacketSize.Store(int64(MaxPayloadSize) * 16)
			exceptPayload := make([][]byte, 0)
			actualPayload := make([][]byte, 0)
			columns := 1024
			fieldSize := 1024 * 20
			{
				var err error
				for i := 0; i < rows; i++ {
					exceptRow := make([]byte, 0)
					err = cWriter.BeginPacket()
					assert.Nil(t, err)
					for j := 0; j < columns; j++ {
						field := generateRandomBytes(fieldSize)
						exceptRow = append(exceptRow, field...)
						err = cWriter.Append(field...)
						assert.Nil(t, err)
					}
					exceptPayload = append(exceptPayload, exceptRow)
					err = cWriter.FinishedPacket()
					assert.Nil(t, err)
				}
				err = cWriter.Flush()
				assert.Nil(t, err)
			}
			var data []byte

			for i := 0; i < rows; i++ {
				data, err = ReadPacketForTest(cReader)
				assert.Nil(t, err)
				actualPayload = append(actualPayload, data)
			}
			remain, err := hasData(tConn)
			convey.So(err, convey.ShouldBeNil)
			convey.So(reflect.DeepEqual(actualPayload, exceptPayload), convey.ShouldBeTrue)
			convey.So(remain, convey.ShouldBeFalse)
		})

		convey.Convey("row size equal to 16MB", func() {
			tConn := &testConn{}
			defer tConn.Close()

			cWriter, err := NewIOSession(tConn, pu, "")
			assert.Nil(t, err)
			cReader, err := NewIOSession(tConn, pu, "")
			assert.Nil(t, err)
			cReader.allowedPacketSize.Store(int64(MaxPayloadSize) * 16)
			exceptPayload := make([][]byte, 0)
			actualPayload := make([][]byte, 0)
			columns := 2
			fieldSize := int(MaxPayloadSize / 2)
			{
				var err error
				for i := 0; i < rows; i++ {
					exceptRow := make([]byte, 0)
					err = cWriter.BeginPacket()
					assert.Nil(t, err)
					for j := 0; j < columns; j++ {
						field := generateRandomBytes(fieldSize)
						exceptRow = append(exceptRow, field...)
						err = cWriter.Append(field...)
						assert.Nil(t, err)
					}

					field := generateRandomBytes(1)
					exceptRow = append(exceptRow, field...)
					err = cWriter.Append(field...)
					assert.Nil(t, err)
					exceptPayload = append(exceptPayload, exceptRow)
					err = cWriter.FinishedPacket()
					assert.Nil(t, err)
				}
				err = cWriter.Flush()
				assert.Nil(t, err)
			}
			var data []byte

			for i := 0; i < rows; i++ {
				data, err = ReadPacketForTest(cReader)
				assert.Nil(t, err)
				actualPayload = append(actualPayload, data)
			}
			remain, err := hasData(tConn)
			convey.So(err, convey.ShouldBeNil)
			convey.So(reflect.DeepEqual(actualPayload, exceptPayload), convey.ShouldBeTrue)
			convey.So(remain, convey.ShouldBeFalse)
		})

		convey.Convey("field size equal to 16MB", func() {
			tConn := &testConn{}
			defer tConn.Close()

			cWriter, err := NewIOSession(tConn, pu, "")
			assert.Nil(t, err)
			cReader, err := NewIOSession(tConn, pu, "")
			assert.Nil(t, err)
			cReader.allowedPacketSize.Store(int64(MaxPayloadSize) * 16)
			exceptPayload := make([][]byte, 0)
			actualPayload := make([][]byte, 0)
			columns := 2
			fieldSize := int(MaxPayloadSize)
			{
				var err error
				for i := 0; i < rows; i++ {
					exceptRow := make([]byte, 0)
					err = cWriter.BeginPacket()
					assert.Nil(t, err)
					for j := 0; j < columns; j++ {
						field := generateRandomBytes(fieldSize)
						exceptRow = append(exceptRow, field...)
						err = cWriter.Append(field...)
						assert.Nil(t, err)
					}
					exceptPayload = append(exceptPayload, exceptRow)
					err = cWriter.FinishedPacket()
					assert.Nil(t, err)
				}
				err = cWriter.Flush()
				assert.Nil(t, err)
			}
			var data []byte

			for i := 0; i < rows; i++ {
				data, err = ReadPacketForTest(cReader)
				assert.Nil(t, err)
				actualPayload = append(actualPayload, data)
			}
			remain, err := hasData(tConn)
			convey.So(err, convey.ShouldBeNil)
			convey.So(reflect.DeepEqual(actualPayload, exceptPayload), convey.ShouldBeTrue)
			convey.So(remain, convey.ShouldBeFalse)
		})
	})

}

func TestMySQLBufferReadLoadLocal(t *testing.T) {
	var err error
	sv, err := getSystemVariables("test/system_vars_config.toml")
	sv.SessionTimeout.Duration = 5 * time.Minute
	assert.Nil(t, err)
	pu := config.NewParameterUnit(sv, nil, nil, nil)
	setSessionAlloc("", NewLeakCheckAllocator())
	convey.Convey("test read load local packet", t, func() {
		tConn := &testConn{}
		defer tConn.Close()

		cWriter, _ := NewIOSession(tConn, pu, "")
		assert.Nil(t, err)
		cReader, _ := NewIOSession(tConn, pu, "")
		assert.Nil(t, err)
		exceptPayload := make([][]byte, 0)
		actualPayload := make([][]byte, 0)
		{
			var err error
			fieldSizes := []int{1000, 2000, 1000}
			for i := 0; i < 3; i++ {
				exceptRow := make([]byte, 0)
				err = cWriter.BeginPacket()
				assert.Nil(t, err)
				field := generateRandomBytes(fieldSizes[i])
				exceptRow = append(exceptRow, field...)
				err = cWriter.Append(field...)
				assert.Nil(t, err)
				exceptPayload = append(exceptPayload, exceptRow)
				err = cWriter.FinishedPacket()
				assert.Nil(t, err)
			}
			err = cWriter.Flush()
			assert.Nil(t, err)
		}

		var err error
		var data []byte
		for i := 0; i < 3; i++ {
			data, err = cReader.ReadLoadLocalPacket()
			payload := make([]byte, len(data))
			copy(payload, data)
			assert.Nil(t, err)
			actualPayload = append(actualPayload, payload)
		}
		remain, err := hasData(tConn)
		convey.So(err, convey.ShouldBeNil)
		convey.So(reflect.DeepEqual(actualPayload, exceptPayload), convey.ShouldBeTrue)
		convey.So(remain, convey.ShouldBeFalse)

	})

}

func TestMySQLBufferMaxAllowedPacket(t *testing.T) {
	var err error
	var remain bool
	sv, err := getSystemVariables("test/system_vars_config.toml")
	sv.SessionTimeout.Duration = 5 * time.Minute
	assert.Nil(t, err)
	pu := config.NewParameterUnit(sv, nil, nil, nil)
	setSessionAlloc("", NewLeakCheckAllocator())
	convey.Convey("test read max allowed packet", t, func() {
		tConn := &testConn{}
		defer tConn.Close()
		cWriter, err := NewIOSession(tConn, pu, "")
		assert.Nil(t, err)
		cReader, err := NewIOSession(tConn, pu, "")
		assert.Nil(t, err)
		ses := &Session{}
		ses.respr = &MysqlResp{
			mysqlRrWr: &MysqlProtocolImpl{io: NewIOPackage(true), tcpConn: cReader},
		}
		cReader.SetSession(ses)
		exceptPayload := make([][]byte, 0)
		actualPayload := make([][]byte, 0)
		err = cWriter.BeginPacket()
		assert.Nil(t, err)
		exceptRow := generateRandomBytes(int(MaxPayloadSize) / 2)
		exceptPayload = append(exceptPayload, exceptRow)
		err = cWriter.Append(exceptRow...)
		assert.Nil(t, err)
		err = cWriter.FinishedPacket()
		assert.Nil(t, err)

		err = cWriter.BeginPacket()
		assert.Nil(t, err)
		exceptRow = generateRandomBytes(int(MaxPayloadSize) - 1)
		exceptPayload = append(exceptPayload, exceptRow)
		err = cWriter.Append(exceptRow...)
		assert.Nil(t, err)
		err = cWriter.FinishedPacket()
		assert.Nil(t, err)

		err = cWriter.BeginPacket()
		assert.Nil(t, err)
		exceptRow = generateRandomBytes(int(MaxPayloadSize) * 2)
		exceptPayload = append(exceptPayload, exceptRow)
		err = cWriter.Append(exceptRow...)
		assert.Nil(t, err)
		err = cWriter.FinishedPacket()
		assert.Nil(t, err)

		var data []byte
		data, err = ReadPacketForTest(cReader)
		convey.So(err, convey.ShouldBeNil)
		actualPayload = append(actualPayload, data)
		data, err = ReadPacketForTest(cReader)
		convey.So(err, convey.ShouldBeNil)
		actualPayload = append(actualPayload, data)
		_, err = ReadPacketForTest(cReader)
		convey.So(err, convey.ShouldNotBeNil)
		for remain, _ = hasData(tConn); remain; remain, _ = hasData(tConn) {
			_, _ = cReader.conn.Read(make([]byte, int(MaxPayloadSize)))
		}
		convey.So(reflect.DeepEqual(actualPayload, exceptPayload[:2]), convey.ShouldBeTrue)

	})
}

func Test_ListBlock(t *testing.T) {
	const n = 1024
	leakAlloc := NewLeakCheckAllocator()
	buf, err := leakAlloc.Alloc(n)
	assert.Nil(t, err)
	mem1 := MemBlock{
		data: buf,
	}
	assert.Equal(t, mem1.BufferLen(), n)
	mem1.ResetIndices()

	src1 := []byte("test mem block")
	mem1.CopyDataIn(src1)
	mem1.IncWriteIndex(len(src1))
	assert.False(t, mem1.IsFull())
	assert.Equal(t, mem1.AvailableDataLen(), len(src1))
	assert.Equal(t, mem1.AvailableData(), src1)
	assert.Equal(t, mem1.Head(), src1[:HeaderLengthOfTheProtocol])
	assert.Equal(t, mem1.AvailableDataAfterHead(), src1[HeaderLengthOfTheProtocol:])
	assert.Equal(t, mem1.AvailableSpaceLen(), n-mem1.AvailableDataLen())
	dst1 := make([]byte, n)
	mem1.CopyDataAfterHeadOutTo(dst1)
	assert.Equal(t, dst1[:len(src1)-HeaderLengthOfTheProtocol], src1[HeaderLengthOfTheProtocol:])
	mem1.IncReadIndex(HeaderLengthOfTheProtocol)
	mem1.Adjust()
	assert.Equal(t, mem1.AvailableDataLen(), len(src1)-HeaderLengthOfTheProtocol)
	assert.True(t, bytes.Equal(mem1.AvailableData(), src1[HeaderLengthOfTheProtocol:]))

	mem1.freeBuffUnsafe(leakAlloc)
	assert.Equal(t, mem1.BufferLen(), 0)
	assert.True(t, leakAlloc.CheckBalance())

	var mem2 *MemBlock
	mem2.freeBuffUnsafe(leakAlloc)
}

func Test_NewIOSessionFailed(t *testing.T) {
	var err error
	var conn *Conn
	tConn := &testConn{}
	defer tConn.Close()

	sv, err := getSystemVariables("test/system_vars_config.toml")
	sv.SessionTimeout.Duration = 5 * time.Minute
	assert.Nil(t, err)
	pu := config.NewParameterUnit(sv, nil, nil, nil)
	aAlloc := NewLeakCheckAllocator()
	aAlloc.mod = leakCheckAllocatorModeAllocReturnErr
	setSessionAlloc("", aAlloc)
	conn, err = NewIOSession(tConn, pu, "")
	assert.NotNil(t, err)
	assert.Nil(t, conn)
	assert.Zero(t, aAlloc.allocated)

	aAlloc.mod = 0
	conn, err = NewIOSession(tConn, pu, "")
	assert.Nil(t, err)
	assert.NotNil(t, conn)
	assert.NotNil(t, conn.fixBuf.data)
	assert.Equal(t, uint64(fixBufferSize), aAlloc.allocated)

	conn2 := conn.RawConn()
	conn.UseConn(conn2)
	conn.RawConn()
}

func TestNewIOSessionWithOptions(t *testing.T) {
	const bufferSize = 16

	sv, err := getSystemVariables("test/system_vars_config.toml")
	require.NoError(t, err)
	pu := config.NewParameterUnit(sv, nil, nil, nil)

	t.Run("invalid buffer size", func(t *testing.T) {
		conn, err := NewIOSessionWithOptions(
			&testConn{},
			pu,
			"",
			WithIOSessionBufferSize(HeaderLengthOfTheProtocol-1),
		)
		assert.Error(t, err)
		assert.Nil(t, conn)
	})

	t.Run("invalid allowed packet size", func(t *testing.T) {
		conn, err := NewIOSessionWithOptions(
			&testConn{},
			pu,
			"",
			WithIOSessionAllowedPacketSize(0),
		)
		assert.Error(t, err)
		assert.Nil(t, conn)
	})

	t.Run("default is backward compatible", func(t *testing.T) {
		allocator := NewLeakCheckAllocator()
		conn, err := NewIOSessionWithOptions(
			&testConn{},
			pu,
			"",
			WithIOSessionAllocator(allocator),
		)
		require.NoError(t, err)
		assert.Equal(t, fixBufferSize, conn.fixBuf.BufferLen())
		assert.Equal(t, uint64(fixBufferSize), allocator.allocated)
		assert.NoError(t, conn.Close())
		assert.True(t, allocator.CheckBalance())
	})

	t.Run("small buffer reads exact and larger packets", func(t *testing.T) {
		for _, payloadSize := range []int{bufferSize - HeaderLengthOfTheProtocol, 3 * bufferSize} {
			t.Run(fmt.Sprintf("payload-%d", payloadSize), func(t *testing.T) {
				allocator := NewLeakCheckAllocator()
				payload := bytes.Repeat([]byte{byte(payloadSize)}, payloadSize)
				rawConn := &testConn{data: makePacket(payload, 0)}
				conn, err := NewIOSessionWithOptions(
					rawConn,
					pu,
					"",
					WithIOSessionBufferSize(bufferSize),
					WithIOSessionAllocator(allocator),
				)
				require.NoError(t, err)
				actual, err := conn.Read()
				assert.NoError(t, err)
				assert.Equal(t, payload, actual)
				assert.Equal(t, bufferSize, conn.fixBuf.BufferLen())
				assert.Equal(t, uint64(bufferSize), allocator.allocated)
				assert.NoError(t, conn.Close())
				assert.True(t, allocator.CheckBalance())
			})
		}
	})

	t.Run("dynamic write buffer is released on reset", func(t *testing.T) {
		allocator := NewLeakCheckAllocator()
		conn, err := NewIOSessionWithOptions(
			&testConn{},
			pu,
			"",
			WithIOSessionBufferSize(bufferSize),
			WithIOSessionAllocator(allocator),
		)
		require.NoError(t, err)
		assert.NoError(t, conn.BeginPacket())
		assert.NoError(t, conn.Append(bytes.Repeat([]byte{1}, 3*bufferSize)...))
		assert.Greater(t, allocator.allocated-allocator.freed, uint64(bufferSize))

		conn.Reset()
		assert.Equal(t, uint64(bufferSize), allocator.allocated-allocator.freed)
		assert.NoError(t, conn.Close())
		assert.True(t, allocator.CheckBalance())
	})

	t.Run("oversized packet is rejected without dynamic retention", func(t *testing.T) {
		allocator := NewLeakCheckAllocator()
		payload := bytes.Repeat([]byte{1}, bufferSize+1)
		conn, err := NewIOSessionWithOptions(
			&testConn{data: makePacket(payload, 0)},
			pu,
			"",
			WithIOSessionBufferSize(bufferSize),
			WithIOSessionAllowedPacketSize(bufferSize),
			WithIOSessionAllocator(allocator),
		)
		require.NoError(t, err)
		actual, err := conn.Read()
		assert.Error(t, err)
		assert.Nil(t, actual)
		assert.Equal(t, uint64(bufferSize), allocator.allocated-allocator.freed)
		assert.NoError(t, conn.Close())
		assert.True(t, allocator.CheckBalance())
	})

	t.Run("load local packet limit is enforced before payload allocation", func(t *testing.T) {
		for _, payloadSize := range []int{bufferSize, bufferSize + 1} {
			t.Run(fmt.Sprintf("payload-%d", payloadSize), func(t *testing.T) {
				allocator := NewLeakCheckAllocator()
				payload := bytes.Repeat([]byte{1}, payloadSize)
				rawConn := &testConn{data: makePacket(payload, 0)}
				conn, err := NewIOSessionWithOptions(
					rawConn,
					pu,
					"",
					WithIOSessionBufferSize(bufferSize),
					WithIOSessionAllowedPacketSize(bufferSize),
					WithIOSessionAllocator(allocator),
				)
				require.NoError(t, err)

				actual, err := conn.ReadLoadLocalPacket()
				if payloadSize == bufferSize {
					assert.NoError(t, err)
					assert.Equal(t, payload, actual)
					assert.Empty(t, rawConn.data)
					assert.Equal(t, uint64(2*bufferSize), allocator.allocated-allocator.freed)
				} else {
					assert.Error(t, err)
					assert.Nil(t, actual)
					assert.Equal(t, payload, rawConn.data)
					assert.Equal(t, uint64(bufferSize), allocator.allocated-allocator.freed)
				}
				assert.NoError(t, conn.Close())
				assert.True(t, allocator.CheckBalance())
			})
		}
	})

	t.Run("oversized load local packet releases the reusable buffer", func(t *testing.T) {
		allocator := NewLeakCheckAllocator()
		allowedPayload := bytes.Repeat([]byte{1}, bufferSize)
		oversizedPayload := bytes.Repeat([]byte{2}, bufferSize+1)
		rawConn := &testConn{data: append(
			makePacket(allowedPayload, 0),
			makePacket(oversizedPayload, 1)...,
		)}
		conn, err := NewIOSessionWithOptions(
			rawConn,
			pu,
			"",
			WithIOSessionBufferSize(bufferSize),
			WithIOSessionAllowedPacketSize(bufferSize),
			WithIOSessionAllocator(allocator),
		)
		require.NoError(t, err)

		actual, err := conn.ReadLoadLocalPacket()
		require.NoError(t, err)
		assert.Equal(t, allowedPayload, actual)
		assert.Equal(t, uint64(2*bufferSize), allocator.allocated-allocator.freed)

		actual, err = conn.ReadLoadLocalPacket()
		assert.Error(t, err)
		assert.Nil(t, actual)
		assert.Nil(t, conn.loadLocalBuf.data)
		assert.Equal(t, oversizedPayload, rawConn.data)
		assert.Equal(t, uint64(bufferSize), allocator.allocated-allocator.freed)
		assert.NoError(t, conn.Close())
		assert.True(t, allocator.CheckBalance())
	})

	t.Run("shared allocator bounds aggregate session buffers", func(t *testing.T) {
		allocator := NewSessionAllocator(&config.ParameterUnit{
			SV: &config.FrontendParameters{GuestMmuLimitation: 2 * bufferSize},
		})
		newSession := func() (*Conn, error) {
			return NewIOSessionWithOptions(
				&testConn{},
				pu,
				"",
				WithIOSessionBufferSize(bufferSize),
				WithIOSessionAllocator(allocator),
			)
		}

		first, err := newSession()
		require.NoError(t, err)
		second, err := newSession()
		require.NoError(t, err)
		third, err := newSession()
		assert.Error(t, err)
		assert.Nil(t, third)

		require.NoError(t, first.Close())
		third, err = newSession()
		require.NoError(t, err)
		require.NotNil(t, third)
		require.NoError(t, second.Close())
		require.NoError(t, third.Close())
	})
}

func TestConnForTLSPreservesBufferedBytes(t *testing.T) {
	rawConn, conn := newTestConn(t, NewLeakCheckAllocator())
	defer conn.Close()

	clientHello := []byte("coalesced client hello")
	rawConn.data = append(makePacket([]byte("ssl request"), 1), clientHello...)
	payload, err := conn.Read()
	require.NoError(t, err)
	require.Equal(t, []byte("ssl request"), payload)

	tlsConn := conn.connForTLS()
	require.NotSame(t, rawConn, tlsConn)
	require.Empty(t, conn.fixBuf.AvailableData())

	got := make([]byte, len(clientHello))
	_, err = io.ReadFull(tlsConn, got)
	require.NoError(t, err)
	require.Equal(t, clientHello, got)

	nextPacket := []byte("next encrypted packet")
	rawConn.data = append(rawConn.data, nextPacket...)
	got = make([]byte, len(nextPacket))
	_, err = io.ReadFull(tlsConn, got)
	require.NoError(t, err)
	require.Equal(t, nextPacket, got)
}

func TestConnForTLSWithoutBufferedBytesUsesRawConnection(t *testing.T) {
	rawConn, conn := newTestConn(t, NewLeakCheckAllocator())
	defer conn.Close()

	require.Same(t, rawConn, conn.connForTLS())
}

func TestConnForTLSCoalescedClientHello(t *testing.T) {
	serverConn, clientConn := net.Pipe()
	t.Cleanup(func() {
		_ = serverConn.Close()
		_ = clientConn.Close()
	})

	sv, err := getSystemVariables("test/system_vars_config.toml")
	require.NoError(t, err)
	pu := config.NewParameterUnit(sv, nil, nil, nil)
	allocator := NewLeakCheckAllocator()
	conn, err := NewIOSessionWithOptions(
		serverConn,
		pu,
		"",
		WithIOSessionAllocator(allocator),
	)
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = conn.Close()
		require.True(t, allocator.CheckBalance())
	})

	certificate := newTestTLSCertificate(t)
	clientTLS := tls.Client(&prefixWriteConn{
		Conn:   clientConn,
		prefix: makePacket(bytes.Repeat([]byte{0x01}, 32), 1),
	}, &tls.Config{
		InsecureSkipVerify: true, // test certificate is intentionally self-signed
		MinVersion:         tls.VersionTLS12,
	})

	serverConn.SetDeadline(time.Now().Add(5 * time.Second))
	clientConn.SetDeadline(time.Now().Add(5 * time.Second))
	clientHandshake := make(chan error, 1)
	go func() {
		clientHandshake <- clientTLS.Handshake()
	}()

	payload, err := conn.Read()
	require.NoError(t, err)
	require.Equal(t, bytes.Repeat([]byte{0x01}, 32), payload)

	serverTLS := tls.Server(conn.connForTLS(), &tls.Config{
		Certificates: []tls.Certificate{certificate},
		MinVersion:   tls.VersionTLS12,
	})
	require.NoError(t, serverTLS.Handshake())
	require.NoError(t, <-clientHandshake)

	want := []byte("post-handshake packet")
	clientWrite := make(chan error, 1)
	go func() {
		_, writeErr := clientTLS.Write(want)
		clientWrite <- writeErr
	}()
	got := make([]byte, len(want))
	_, err = io.ReadFull(serverTLS, got)
	require.NoError(t, err)
	require.Equal(t, want, got)
	require.NoError(t, <-clientWrite)
}

type prefixWriteConn struct {
	net.Conn
	prefix      []byte
	prefixWrote bool
}

func (c *prefixWriteConn) Write(p []byte) (int, error) {
	if c.prefixWrote || len(c.prefix) == 0 {
		return c.Conn.Write(p)
	}
	c.prefixWrote = true
	combined := make([]byte, 0, len(c.prefix)+len(p))
	combined = append(combined, c.prefix...)
	combined = append(combined, p...)
	n, err := c.Conn.Write(combined)
	if err != nil {
		return 0, err
	}
	if n != len(combined) {
		return 0, io.ErrShortWrite
	}
	return len(p), nil
}

func newTestTLSCertificate(t *testing.T) tls.Certificate {
	t.Helper()
	key, err := rsa.GenerateKey(cryptorand.Reader, 2048)
	require.NoError(t, err)
	serial, err := cryptorand.Int(cryptorand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	require.NoError(t, err)
	template := &x509.Certificate{
		SerialNumber: serial,
		Subject:      pkix.Name{CommonName: "localhost"},
		NotBefore:    time.Now().Add(-time.Minute),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageKeyEncipherment | x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		DNSNames:     []string{"localhost"},
	}
	der, err := x509.CreateCertificate(cryptorand.Reader, template, template, &key.PublicKey, key)
	require.NoError(t, err)
	certificate, err := tls.X509KeyPair(
		pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)}),
	)
	require.NoError(t, err)
	return certificate
}

func testDefer1(t *testing.T) {
	var err error
	a := 5
	defer func(inputErr error) {
		assert.Nil(t, inputErr)
	}(err)

	defer func() {
		assert.NotNil(t, err)
	}()

	defer func(inputA int) {
		assert.Equal(t, 5, inputA)
	}(a)

	a = 10

	err = moerr.NewInternalErrorNoCtx("err is not nil")

	fmt.Println(a)
}

func Test_defer(t *testing.T) {
	testDefer1(t)
}

func Test_ConnClose(t *testing.T) {
	tConn := &testConn{
		mod: 1,
	}
	conn := &Conn{
		conn: tConn,
	}
	err := conn.Close()
	assert.NotNil(t, err)
}

type errCaptureMysqlWriter struct {
	*testMysqlWriter
	errCode  uint16
	errState string
	errMsg   string
}

func (w *errCaptureMysqlWriter) WriteERR(code uint16, state, msg string) error {
	w.errCode = code
	w.errState = state
	w.errMsg = msg
	return nil
}

func TestConn_CheckAllowedPacketSize(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ses := newTestSession(t, ctrl)
	defer ses.Close()

	writer := &errCaptureMysqlWriter{
		testMysqlWriter: &testMysqlWriter{mod: 1},
	}
	ses.respr = &MysqlResp{
		mysqlRrWr: writer,
	}

	conn := &Conn{}
	conn.SetSession(ses)
	err := conn.CheckAllowedPacketSize(5)
	require.Error(t, err)
	expected := moerr.MysqlErrorMsgRefer[moerr.ER_NET_PACKET_TOO_LARGE]
	require.Equal(t, expected.ErrorCode, writer.errCode)
	require.Equal(t, expected.SqlStates[0], writer.errState)
	require.Equal(t, expected.ErrorMsgOrFormat, writer.errMsg)
}

func makeHead(dlen int, seq uint8) []byte {
	var head [4]byte
	binary.LittleEndian.PutUint32(head[:], uint32(dlen))
	head[3] = seq
	return head[:]
}

func makePacket(data []byte, seq uint8) []byte {
	return append(makeHead(len(data), seq), data...)
}

func newTestConn(t *testing.T, leakAlloc *LeakCheckAllocator) (*testConn, *Conn) {
	var conn *Conn
	tConn := &testConn{}
	sv, err := getSystemVariables("test/system_vars_config.toml")
	sv.SessionTimeout.Duration = 5 * time.Minute
	assert.Nil(t, err)
	pu := config.NewParameterUnit(sv, nil, nil, nil)
	setSessionAlloc("", leakAlloc)
	conn, err = NewIOSession(tConn, pu, "")
	assert.Nil(t, err)
	assert.NotNil(t, conn)
	return tConn, conn
}

func TestConn_ReadLoadLocalPacketErr(t *testing.T) {
	leakAlloc := NewLeakCheckAllocator()
	var err error
	var conn *Conn
	var read []byte
	var tConn *testConn
	payload1Len := 10

	payload1 := make([]byte, payload1Len)
	for i := 0; i < payload1Len; i++ {
		payload1[i] = byte(i)
	}

	payload2Len := 20
	payload2 := make([]byte, payload2Len)
	for i := 0; i < payload2Len; i++ {
		payload2[i] = byte(1)
	}

	tConn, conn = newTestConn(t, leakAlloc)

	resetFunc := func() {
		leakAlloc.mod = 0
		tConn.mod = 0
		tConn.data = nil
	}

	for loop := 0; loop < 2; loop++ {
		{
			resetFunc()
			tConn.mod = testConnModSetReadDeadlineReturnErr
			conn.loadLocalReadTimeout = time.Second * 2
			_, _ = tConn.Write(makePacket(payload1, 1))
			read, err = conn.ReadLoadLocalPacket()
			assert.NotNil(t, err)
			assert.Nil(t, read)
			assert.True(t, !leakAlloc.CheckBalance())
			conn.freeNoFixBuffUnsafe()
			assert.True(t, !leakAlloc.CheckBalance())
		}

		{
			//allocate mem first failed
			resetFunc()
			leakAlloc.mod = leakCheckAllocatorModeAllocReturnErr
			_, _ = tConn.Write(makePacket(payload1, 1))
			read, err = conn.ReadLoadLocalPacket()
			assert.NotNil(t, err)
			assert.Nil(t, read)
			conn.freeNoFixBuffUnsafe()
			assert.True(t, !leakAlloc.CheckBalance())
		}

		{
			//allocate mem first success, second failed.
			resetFunc()
			_, _ = tConn.Write(makePacket(payload1, 2))
			_, _ = tConn.Write(makePacket(payload2, 3))

			for i := 0; i < 2; i++ {
				if i == 1 {
					leakAlloc.mod = leakCheckAllocatorModeAllocReturnErr
				}
				read, err = conn.ReadLoadLocalPacket()
				if i == 0 {
					assert.Nil(t, err)
					assert.True(t, bytes.Equal(read, payload1))
				} else if i == 1 {
					assert.NotNil(t, err)
					assert.Nil(t, read)
					assert.Nil(t, conn.loadLocalBuf.data)
				}

			}
			conn.freeNoFixBuffUnsafe()
			assert.True(t, !leakAlloc.CheckBalance())
		}

		{
			//allocate mem first success, second failed.
			resetFunc()
			_, _ = tConn.Write(makePacket(payload1, 2))

			_, _ = tConn.Write(makePacket(payload2, 3))

			for i := 0; i < 2; i++ {
				if i == 1 {
					tConn.mod = testConnModReadReturnErr
				}
				read, err = conn.ReadLoadLocalPacket()
				if i == 0 {
					assert.Nil(t, err)
					assert.True(t, bytes.Equal(read, payload1))
				} else if i == 1 {
					assert.NotNil(t, err)
					assert.Nil(t, read)
					assert.Nil(t, conn.loadLocalBuf.data)
				}

			}

			conn.freeNoFixBuffUnsafe()
			assert.True(t, !leakAlloc.CheckBalance())
		}

		{
			//panic recover release memory
			//first allocate mem panic
			resetFunc()
			_, _ = tConn.Write(makePacket(payload1, 2))

			_, _ = tConn.Write(makePacket(payload2, 3))

			for i := 0; i < 2; i++ {
				if i == 0 {
					leakAlloc.mod = leakCheckAllocatorModeAllocPanic
				} else {
					leakAlloc.mod = 0
				}
				read, err = conn.ReadLoadLocalPacket()
				if i == 0 {
					assert.NotNil(t, err)
					assert.Nil(t, read)
					assert.Nil(t, conn.loadLocalBuf.data)
					//skip payload1 data
					buf := make([]byte, payload1Len)
					_, _ = tConn.Read(buf)
				} else if i == 1 {
					assert.Nil(t, err)
					assert.True(t, bytes.Equal(payload2, read))
					assert.NotNil(t, conn.loadLocalBuf.data)
				}

			}
			conn.freeNoFixBuffUnsafe()
			assert.True(t, !leakAlloc.CheckBalance())
		}

		{
			//panic recover release memory
			//second allocate mem panic
			resetFunc()
			_, _ = tConn.Write(makePacket(payload1, 2))

			_, _ = tConn.Write(makePacket(payload2, 3))

			for i := 0; i < 2; i++ {
				if i == 1 {
					leakAlloc.mod = leakCheckAllocatorModeAllocPanic
				}
				read, err = conn.ReadLoadLocalPacket()
				if i == 0 {
					assert.Nil(t, err)
					assert.True(t, bytes.Equal(payload1, read))
					assert.NotNil(t, conn.loadLocalBuf.data)
				} else if i == 1 {
					assert.NotNil(t, err)
					assert.Nil(t, read)
					assert.Nil(t, conn.loadLocalBuf.data)
				}

			}
			conn.freeNoFixBuffUnsafe()
			assert.True(t, !leakAlloc.CheckBalance())
		}

		{
			//panic recover release memory
			//read second packet panic
			resetFunc()
			_, _ = tConn.Write(makePacket(payload1, 2))

			_, _ = tConn.Write(makePacket(payload2, 3))

			for i := 0; i < 2; i++ {
				if i == 1 {
					tConn.mod = testConnModReadPanic
				}
				read, err = conn.ReadLoadLocalPacket()
				if i == 0 {
					assert.Nil(t, err)
					assert.True(t, bytes.Equal(payload1, read))
					assert.NotNil(t, conn.loadLocalBuf.data)
				} else if i == 1 {
					assert.NotNil(t, err)
					assert.Nil(t, read)
					assert.Nil(t, conn.loadLocalBuf.data)
				}

			}
			conn.freeNoFixBuffUnsafe()
			assert.True(t, !leakAlloc.CheckBalance())
		}

		{
			//allocate mem both success
			resetFunc()

			_, _ = tConn.Write(makePacket(payload1, 2))
			_, _ = tConn.Write(makePacket(payload2, 3))

			for i := 0; i < 2; i++ {
				read, err = conn.ReadLoadLocalPacket()

				if i == 0 {
					assert.Nil(t, err)
					assert.True(t, bytes.Equal(read, payload1))
				} else if i == 1 {
					assert.Nil(t, err)
					assert.True(t, bytes.Equal(read, payload2))
				}

			}
			conn.freeNoFixBuffUnsafe()
			assert.True(t, !leakAlloc.CheckBalance())
		}
	}

	_ = conn.Close()
	assert.True(t, leakAlloc.CheckBalance())
}

func TestConn_ReadErr(t *testing.T) {
	leakAlloc := NewLeakCheckAllocator()
	var err error
	var conn *Conn
	var tConn *testConn
	var read []byte
	payload1Len := 10

	payload1 := make([]byte, payload1Len)
	for i := 0; i < payload1Len; i++ {
		payload1[i] = byte(i)
	}

	payload2Len := 20
	payload2 := make([]byte, payload2Len)
	for i := 0; i < payload2Len; i++ {
		payload2[i] = byte(1)
	}

	payload3Len := 2 * 1024 * 1024
	payload3 := make([]byte, payload3Len)
	xVal := uint8(0)
	for i := 0; i < payload3Len; i++ {
		payload3[i] = xVal
		xVal++
	}

	payload4Len := int(MaxPayloadSize)
	payload4 := make([]byte, payload4Len)
	xVal = 0
	for i := 0; i < payload4Len; i++ {
		payload4[i] = xVal
		xVal++
	}

	tConn, conn = newTestConn(t, leakAlloc)

	resetFunc := func() {
		leakAlloc.mod = 0
		tConn.mod = 0
		tConn.data = nil
	}
	runCaseFunc := func() {
		{
			resetFunc()
			conn.Reset()

			//success
			_, _ = tConn.Write(makePacket(payload1, 1))
			_, _ = tConn.Write(makePacket(payload2, 2))
			read, err = conn.Read()
			assert.Nil(t, err)
			assert.True(t, bytes.Equal(payload1, read))
			assert.NotNil(t, conn.fixBuf.data)
			assert.Zero(t, conn.dynamicWrBuf.Len())

			conn.freeNoFixBuffUnsafe()
			assert.True(t, !leakAlloc.CheckBalance())
		}

		{
			resetFunc()
			conn.Reset()
			//success
			_, _ = tConn.Write(makePacket(payload1, 1))
			_, _ = tConn.Write(makePacket(payload2, 2))
			_, _ = tConn.Write(makePacket(payload3, 3))
			read, err = conn.Read()
			assert.Nil(t, err)
			assert.True(t, bytes.Equal(payload1, read))
			assert.NotNil(t, conn.fixBuf.data)
			assert.Zero(t, conn.dynamicWrBuf.Len())

			read, err = conn.Read()
			assert.Nil(t, err)
			assert.True(t, bytes.Equal(payload2, read))
			assert.NotNil(t, conn.fixBuf.data)
			assert.Zero(t, conn.dynamicWrBuf.Len())

			read, err = conn.Read()
			assert.Nil(t, err)
			assert.True(t, bytes.Equal(payload3, read))
			assert.NotNil(t, conn.fixBuf.data)
			assert.Zero(t, conn.dynamicWrBuf.Len())

			conn.freeNoFixBuffUnsafe()
			assert.True(t, !leakAlloc.CheckBalance())
		}

		{
			//success
			//test cases:
			//just 16MB
			//more than 16MB but less than 64MB
			//more than 64MB
			resetFunc()
			conn.Reset()

			//16MB
			_, _ = tConn.Write(makePacket(payload4, 4))
			_, _ = tConn.Write(makePacket([]byte{}, 5))
			read, err = conn.Read()
			assert.Nil(t, err)
			assert.True(t, bytes.Equal(payload4, read))

			assert.NotNil(t, conn.fixBuf.data)
			assert.Zero(t, conn.dynamicWrBuf.Len())

			conn.freeNoFixBuffUnsafe()
			assert.True(t, !leakAlloc.CheckBalance())
		}

		{
			//success
			//test cases:
			//more than 16MB but less than 64MB
			//more than 64MB
			resetFunc()
			conn.Reset()

			conn.allowedPacketSize.Store(int64(MaxPayloadSize) * 2)

			//32MB
			_, _ = tConn.Write(makePacket(payload4, 4))
			_, _ = tConn.Write(makePacket(payload4, 5))
			_, _ = tConn.Write(makePacket([]byte{}, 6))
			read, err = conn.Read()
			assert.Nil(t, err)
			assert.True(t, bytes.Equal(payload4, read[:MaxPayloadSize]))
			assert.True(t, bytes.Equal(payload4, read[MaxPayloadSize:]))

			assert.NotNil(t, conn.fixBuf.data)
			assert.Zero(t, conn.dynamicWrBuf.Len())

			conn.freeNoFixBuffUnsafe()
			assert.True(t, !leakAlloc.CheckBalance())
		}

		{
			//success
			//test cases:
			//just 16MB
			//more than 16MB but less than 64MB
			//more than 64MB
			resetFunc()
			conn.Reset()

			conn.allowedPacketSize.Store(int64(MaxPayloadSize) * 3)

			readCnt := 0
			stub1 := gostub.Stub(&ReadOnePayload,
				func(c *Conn, payloadLength int) ([]byte, error) {
					if readCnt == 1 {
						return nil, moerr.NewInternalErrorNoCtx("ReadNBytesIntoBuf returns err")
					}
					readCnt++
					return c.ReadOnePayload(payloadLength)
				})
			defer stub1.Reset()

			//32MB second read returns error
			_, _ = tConn.Write(makePacket(payload4, 4))
			_, _ = tConn.Write(makePacket(payload4, 5))
			_, _ = tConn.Write(makePacket(payload4, 6))
			_, _ = tConn.Write(makePacket([]byte{}, 7))
			read, err = conn.Read()
			assert.NotNil(t, err)
			assert.Nil(t, read)

			assert.NotNil(t, conn.fixBuf.data)
			assert.Zero(t, conn.dynamicWrBuf.Len())
		}

		{
			//success
			//test cases:
			//just 16MB
			//more than 16MB but less than 64MB
			resetFunc()
			conn.Reset()

			conn.allowedPacketSize.Store(int64(MaxPayloadSize) * 3)

			readCnt := 0

			stub1 := gostub.Stub(&ReadOnePayload,
				func(c *Conn, payloadLength int) ([]byte, error) {
					if readCnt == 1 {
						panic("ReadNBytesIntoBuf panics")
					}
					readCnt++
					return c.ReadOnePayload(payloadLength)
				})
			defer stub1.Reset()

			//32MB second read panic
			_, _ = tConn.Write(makePacket(payload4, 4))
			_, _ = tConn.Write(makePacket(payload4, 5))
			_, _ = tConn.Write(makePacket(payload4, 6))
			_, _ = tConn.Write(makePacket([]byte{}, 7))
			read, err = conn.Read()
			assert.NotNil(t, err)
			assert.Nil(t, read)

			assert.NotNil(t, conn.fixBuf.data)
			assert.Zero(t, conn.dynamicWrBuf.Len())
		}
	}
	for loop := 0; loop < 2; loop++ {
		runCaseFunc()
	}
	_ = conn.Close()
	assert.True(t, leakAlloc.CheckBalance())
}

func TestConn_ReadOnePayload(t *testing.T) {
	leakAlloc := NewLeakCheckAllocator()
	var err error
	var conn *Conn
	var tConn *testConn
	var read []byte
	payload1Len := 10

	payload1 := make([]byte, payload1Len)
	for i := 0; i < payload1Len; i++ {
		payload1[i] = byte(i)
	}

	payload2Len := 20
	payload2 := make([]byte, payload2Len)
	for i := 0; i < payload2Len; i++ {
		payload2[i] = byte(1)
	}

	payload3Len := 2 * 1024 * 1024
	payload3 := make([]byte, payload3Len)
	xVal := uint8(0)
	for i := 0; i < payload3Len; i++ {
		payload3[i] = xVal
		xVal++
	}

	payload4Len := int(MaxPayloadSize)
	payload4 := make([]byte, payload4Len)
	xVal = 0
	for i := 0; i < payload4Len; i++ {
		payload4[i] = xVal
		xVal++
	}

	tConn, conn = newTestConn(t, leakAlloc)

	resetFunc := func() {
		leakAlloc.mod = 0
		tConn.mod = 0
		tConn.data = nil
	}

	runCaseFunc := func() {
		{
			resetFunc()
			conn.Reset()

			//success
			_, _ = tConn.Write(payload1)
			_, _ = tConn.Write(payload2)
			_, _ = tConn.Write([]byte{})
			read, err = conn.ReadOnePayload(payload1Len)
			assert.Nil(t, err)
			assert.True(t, bytes.Equal(payload1, read))
			leakAlloc.Free(read)

			read, err = conn.ReadOnePayload(payload2Len)
			assert.Nil(t, err)
			assert.True(t, bytes.Equal(payload2, read))
			leakAlloc.Free(read)

			read, err = conn.ReadOnePayload(0)
			assert.Nil(t, err)
			assert.Nil(t, read)
			leakAlloc.Free(read)

			assert.NotNil(t, conn.fixBuf.data)
			assert.Zero(t, conn.dynamicWrBuf.Len())

			conn.freeNoFixBuffUnsafe()
			assert.True(t, !leakAlloc.CheckBalance())
		}

		{
			resetFunc()
			conn.Reset()

			readCnt := 0
			stub1 := gostub.Stub(&ReadNBytesIntoBuf,
				func(c *Conn, buf []byte, n int) error {
					if readCnt == 1 {
						return moerr.NewInternalErrorNoCtx("ReadNBytesIntoBuf returns err")
					}
					readCnt++
					return c.ReadNBytesIntoBuf(buf, n)
				})
			defer stub1.Reset()

			_, _ = tConn.Write(payload1)
			_, _ = tConn.Write(payload2)
			read, err = conn.ReadOnePayload(payload1Len)
			assert.Nil(t, err)
			assert.True(t, bytes.Equal(payload1, read))
			leakAlloc.Free(read)

			read, err = conn.ReadOnePayload(payload2Len)
			assert.NotNil(t, err)
			assert.Nil(t, read)
			leakAlloc.Free(read)

			assert.NotNil(t, conn.fixBuf.data)
			assert.Zero(t, conn.dynamicWrBuf.Len())
		}

		{
			resetFunc()
			conn.Reset()

			readCnt := 0

			stub1 := gostub.Stub(&ReadNBytesIntoBuf,
				func(c *Conn, buf []byte, n int) error {
					if readCnt == 1 {
						panic("ReadNBytesIntoBuf panics")
					}
					readCnt++
					return c.ReadNBytesIntoBuf(buf, n)
				})
			defer stub1.Reset()

			_, _ = tConn.Write(payload1)
			_, _ = tConn.Write(payload2)
			read, err = conn.ReadOnePayload(payload1Len)
			assert.Nil(t, err)
			assert.True(t, bytes.Equal(payload1, read))
			leakAlloc.Free(read)

			read, err = conn.ReadOnePayload(payload2Len)
			assert.NotNil(t, err)
			assert.Nil(t, read)
			leakAlloc.Free(read)

			assert.NotNil(t, conn.fixBuf.data)
			assert.Zero(t, conn.dynamicWrBuf.Len())
		}
	}
	for loop := 0; loop < 2; loop++ {
		runCaseFunc()
	}
	_ = conn.Close()
	assert.True(t, leakAlloc.CheckBalance())
}

func TestConn_AllocNewBlock(t *testing.T) {
	leakAlloc := NewLeakCheckAllocator()
	var err error
	var conn *Conn

	_, conn = newTestConn(t, leakAlloc)

	{
		err = conn.AllocNewBlock(10)
		assert.Nil(t, err)
		assert.Equal(t, conn.dynamicWrBuf.Len(), 1)
		conn.freeNoFixBuffUnsafe()
		assert.True(t, !leakAlloc.CheckBalance())
	}

	{
		leakAlloc.mod = leakCheckAllocatorModeAllocReturnErr
		err = conn.AllocNewBlock(10)
		assert.NotNil(t, err)
		assert.Equal(t, conn.dynamicWrBuf.Len(), 0)
		conn.freeNoFixBuffUnsafe()
		assert.True(t, !leakAlloc.CheckBalance())
	}

	{
		leakAlloc.mod = 0
		conn.dynamicWrBuf = nil
		err = conn.AllocNewBlock(10)
		assert.NotNil(t, err)
		assert.Nil(t, conn.dynamicWrBuf)
		conn.freeNoFixBuffUnsafe()
		assert.True(t, !leakAlloc.CheckBalance())
	}

	_ = conn.Close()
	assert.True(t, leakAlloc.CheckBalance())
}

func Test_AppendPart(t *testing.T) {
	leakAlloc := NewLeakCheckAllocator()
	var err error
	var conn *Conn

	payload3Len := 2 * 1024 * 1024
	payload3 := make([]byte, payload3Len)
	xVal := uint8(0)
	for i := 0; i < payload3Len; i++ {
		payload3[i] = xVal
		xVal++
	}

	_, conn = newTestConn(t, leakAlloc)

	{
		err = conn.AppendPart(payload3)
		assert.Nil(t, err)
		assert.Equal(t, conn.dynamicWrBuf.Len(), 1)
		assert.Equal(t, conn.packetLength, payload3Len)

		conn.freeNoFixBuffUnsafe()
		assert.True(t, !leakAlloc.CheckBalance())
	}

	{
		stub1 := gostub.Stub(&AllocNewBlock,
			func(c *Conn, _ int) error {
				return moerr.NewInternalErrorNoCtx("AllocNewBlock returns err")
			})

		oldPacketLen := conn.packetLength
		err = conn.AppendPart(payload3)
		assert.NotNil(t, err)
		assert.Equal(t, conn.dynamicWrBuf.Len(), 0)
		assert.Equal(t, conn.packetLength, oldPacketLen)

		conn.freeNoFixBuffUnsafe()
		assert.True(t, !leakAlloc.CheckBalance())

		stub1.Reset()
	}

	_ = conn.Close()
	assert.True(t, leakAlloc.CheckBalance())
}

func Test_Append(t *testing.T) {
	leakAlloc := NewLeakCheckAllocator()
	var err error
	var conn *Conn

	payload1Len := 10

	payload1 := make([]byte, payload1Len)
	for i := 0; i < payload1Len; i++ {
		payload1[i] = byte(i)
	}
	_, conn = newTestConn(t, leakAlloc)

	resetFunc := func() {
		leakAlloc.mod = 0
	}

	{
		resetFunc()
		conn.Reset()

		err = conn.Append(payload1...)
		assert.Nil(t, err)
		assert.Equal(t, conn.dynamicWrBuf.Len(), 0)
		assert.Equal(t, conn.packetLength, payload1Len)

		conn.freeNoFixBuffUnsafe()
		assert.True(t, !leakAlloc.CheckBalance())
	}

	{
		resetFunc()
		conn.Reset()

		stub1 := gostub.Stub(&AppendPart,
			func(c *Conn, elems []byte) error {
				return moerr.NewInternalErrorNoCtx("AppendPart returns err")
			})

		err = conn.Append(payload1...)
		assert.NotNil(t, err)

		conn.freeNoFixBuffUnsafe()
		assert.True(t, !leakAlloc.CheckBalance())

		stub1.Reset()
	}

	{
		resetFunc()
		conn.Reset()

		conn.packetLength = int(MaxPayloadSize) - payload1Len

		stub1 := gostub.Stub(&FinishedPacket,
			func(c *Conn) error {
				return moerr.NewInternalErrorNoCtx("FinishedPacket returns err")
			})

		err = conn.Append(payload1...)
		assert.NotNil(t, err)

		conn.freeNoFixBuffUnsafe()
		assert.True(t, !leakAlloc.CheckBalance())

		stub1.Reset()
	}

	{
		resetFunc()
		conn.Reset()

		conn.packetLength = int(MaxPayloadSize) - payload1Len

		stub1 := gostub.Stub(&BeginPacket,
			func(c *Conn) error {
				return moerr.NewInternalErrorNoCtx("BeginPacket returns err")
			})

		err = conn.Append(payload1...)
		assert.NotNil(t, err)

		conn.freeNoFixBuffUnsafe()
		assert.True(t, !leakAlloc.CheckBalance())

		stub1.Reset()
	}
	_ = conn.Close()
	assert.True(t, leakAlloc.CheckBalance())
}

func Test_BeginPacket(t *testing.T) {
	leakAlloc := NewLeakCheckAllocator()
	var err error
	var conn *Conn

	payload1Len := 10

	payload1 := make([]byte, payload1Len)
	for i := 0; i < payload1Len; i++ {
		payload1[i] = byte(i)
	}
	_, conn = newTestConn(t, leakAlloc)

	resetFunc := func() {
		leakAlloc.mod = 0
	}

	{
		resetFunc()
		conn.Reset()

		err = conn.BeginPacket()
		assert.Nil(t, err)
		assert.Equal(t, conn.dynamicWrBuf.Len(), 0)
		assert.Equal(t, conn.bufferLength, 4)

		conn.freeNoFixBuffUnsafe()
		assert.True(t, !leakAlloc.CheckBalance())
	}

	{
		resetFunc()
		conn.Reset()

		stub1 := gostub.Stub(&AllocNewBlock,
			func(c *Conn, _ int) error {
				return moerr.NewInternalErrorNoCtx("AllocNewBlock returns err")
			})

		conn.curBuf.writeIndex = int(fixBufferSize) - 3

		err = conn.BeginPacket()
		assert.NotNil(t, err)
		assert.Equal(t, conn.dynamicWrBuf.Len(), 0)
		assert.Equal(t, conn.bufferLength, 0)

		conn.freeNoFixBuffUnsafe()
		assert.True(t, !leakAlloc.CheckBalance())

		stub1.Reset()
	}

	_ = conn.Close()
	assert.True(t, leakAlloc.CheckBalance())
}

// timeoutConn is a test connection that simulates read timeout
type timeoutConn struct {
	testConn
	readTimeout time.Duration
	closed      bool
}

func (tc *timeoutConn) Read(b []byte) (n int, err error) {
	if tc.readTimeout > 0 {
		// Simulate timeout by returning a timeout error
		return 0, &timeoutError{msg: "read timeout"}
	}
	return tc.testConn.Read(b)
}

func (tc *timeoutConn) Close() error {
	tc.closed = true
	return nil
}

func (tc *timeoutConn) SetReadDeadline(t time.Time) error {
	return nil
}

// timeoutError implements net.Error interface for timeout
type timeoutError struct {
	msg string
}

func (e *timeoutError) Error() string   { return e.msg }
func (e *timeoutError) Timeout() bool   { return true }
func (e *timeoutError) Temporary() bool { return true }

func TestConn_ReadFromConn_Timeout(t *testing.T) {
	leakAlloc := NewLeakCheckAllocator()
	setSessionAlloc("", leakAlloc)

	// Create a timeout connection
	tConn := &timeoutConn{
		readTimeout: 1 * time.Second,
	}

	sv, err := getSystemVariables("test/system_vars_config.toml")
	assert.Nil(t, err)
	sv.NetReadTimeout.Duration = 1 * time.Second
	pu := config.NewParameterUnit(sv, nil, nil, nil)

	conn, err := NewIOSession(tConn, pu, "")
	assert.Nil(t, err)
	assert.NotNil(t, conn)

	// Test ReadFromConn with timeout
	buf := make([]byte, 100)
	n, err := conn.ReadFromConn(buf)

	// Should return timeout error
	assert.NotNil(t, err)
	assert.Equal(t, 0, n)

	// Check if it's a timeout error
	netErr, ok := err.(net.Error)
	assert.True(t, ok)
	assert.True(t, netErr.Timeout())

	_ = conn.Close()
}

func TestConn_ReadFromConn_NoTimeout(t *testing.T) {
	leakAlloc := NewLeakCheckAllocator()
	setSessionAlloc("", leakAlloc)

	// Create a normal connection with data
	tConn := &testConn{}
	testData := []byte("hello world")
	tConn.data = testData

	sv, err := getSystemVariables("test/system_vars_config.toml")
	assert.Nil(t, err)
	sv.NetReadTimeout.Duration = 0 // No timeout
	pu := config.NewParameterUnit(sv, nil, nil, nil)

	conn, err := NewIOSession(tConn, pu, "")
	assert.Nil(t, err)
	assert.NotNil(t, conn)

	// Test ReadFromConn without timeout
	buf := make([]byte, 100)
	n, err := conn.ReadFromConn(buf)

	// Should succeed
	assert.Nil(t, err)
	assert.Equal(t, len(testData), n)
	assert.Equal(t, testData, buf[:n])

	_ = conn.Close()
}
