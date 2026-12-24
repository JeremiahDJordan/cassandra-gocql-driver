/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
/*
 * Content before git sha 34fdeebefcbf183ed7f916f931aa0586fdaa1b40
 * Copyright (c) 2016, The Gocql authors,
 * provided under the BSD-3-Clause License.
 * See the NOTICE file distributed with this work for additional information.
 */

package gocql

import (
	"bufio"
	"compress/gzip"
	"context"
	"fmt"
	"io/ioutil"
	"net"
	"os"
	"testing"
	"time"

	"github.com/apache/cassandra-gocql-driver/v2/internal/streams"
	"github.com/apache/cassandra-gocql-driver/v2/lz4"
)

func readGzipData(path string) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	r, err := gzip.NewReader(f)
	if err != nil {
		return nil, err
	}
	defer r.Close()

	return ioutil.ReadAll(r)
}

func BenchmarkParseRowsFrame(b *testing.B) {
	data, err := readGzipData("testdata/frames/bench_parse_result.gz")
	if err != nil {
		b.Fatal(err)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		framer := &framer{
			header: &frameHeader{
				version: protoVersion4 | 0x80,
				op:      opResult,
				length:  len(data),
			},
			buf: data,
		}

		_, err = framer.parseFrame()
		if err != nil {
			b.Fatal(err)
		}
	}
}

// repeatConn replays data cyclically on Read.
type repeatConn struct {
	net.Conn
	data []byte
	off  int
}

func (c *repeatConn) Read(p []byte) (int, error) {
	n := copy(p, c.data[c.off:])
	c.off = (c.off + n) % len(c.data)
	return n, nil
}

func (c *repeatConn) SetReadDeadline(time.Time) error {
	return nil
}

func BenchmarkConnRecv(b *testing.B) {
	for _, tc := range []struct {
		name       string
		proto      byte
		compressor Compressor
	}{
		{"v4", protoVersion4, nil},
		{"v5", protoVersion5, nil},
		{"v5-lz4", protoVersion5, lz4.LZ4Compressor{}},
	} {
		for _, bodySize := range []int{4, 200, 50000, 500000} {
			b.Run(fmt.Sprintf("%s/body=%d", tc.name, bodySize), func(b *testing.B) {
				response := newFramer(nil, tc.proto, GlobalTypes)
				response.writeHeader(0, opResult, 1)
				response.buf[0] |= protoDirectionMask
				for i := 0; i < bodySize; i++ {
					response.writeByte(byte(i * i >> 8))
				}
				if err := response.finish(); err != nil {
					b.Fatal(err)
				}
				if tc.proto == protoVersion5 {
					response.compres = tc.compressor
					if err := response.prepareModernLayout(); err != nil {
						b.Fatal(err)
					}
				}

				conn := &repeatConn{data: response.buf}
				c := &Conn{
					r:          &connReader{conn: conn, r: bufio.NewReader(conn)},
					calls:      make(map[int]*callReq),
					version:    tc.proto,
					compressor: tc.compressor,
					streams:    streams.New(int(tc.proto)),
					session:    &Session{types: GlobalTypes},
				}
				call := &callReq{streamID: 1, resp: make(chan callResp, 1)}

				b.SetBytes(int64(bodySize))
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					c.calls[1] = call
					if err := c.recv(context.Background(), true); err != nil {
						b.Fatal(err)
					}
					if resp := <-call.resp; resp.err != nil || len(resp.framer.buf) != bodySize {
						b.Fatalf("got %v, error %v", resp.framer, resp.err)
					}
				}
			})
		}
	}
}

func BenchmarkPrepareModernLayout(b *testing.B) {
	for _, tc := range []struct {
		name       string
		compressor Compressor
	}{
		{"plain", nil},
		{"lz4", lz4.LZ4Compressor{}},
	} {
		for _, size := range []int{150, 4096, 500000} {
			b.Run(fmt.Sprintf("%s/size=%d", tc.name, size), func(b *testing.B) {
				buf := make([]byte, size)
				for i := range buf {
					buf[i] = byte(i * i >> 8)
				}
				b.SetBytes(int64(size))
				b.ReportAllocs()
				for i := 0; i < b.N; i++ {
					f := framer{proto: protoVersion5, compres: tc.compressor, buf: buf}
					if err := f.prepareModernLayout(); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}
