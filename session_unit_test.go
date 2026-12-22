//go:build all || unit
// +build all unit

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
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestAsyncSessionInit(t *testing.T) {
	// Build a 3 node cluster to test host metric mapping
	var addresses = []string{
		"127.0.0.1",
		"127.0.0.2",
		"127.0.0.3",
	}
	// only build 1 of the servers so that we can test not connecting to the last
	// one
	srv := NewTestServerWithAddress(addresses[0]+":0", t, defaultProto, context.Background())
	defer srv.Stop()

	// just choose any port
	cluster := testCluster(defaultProto, srv.Address, addresses[1]+":9999", addresses[2]+":9999")
	cluster.PoolConfig.HostSelectionPolicy = SingleHostReadyPolicy(RoundRobinHostPolicy())
	db, err := cluster.CreateSession()
	if err != nil {
		t.Fatalf("NewCluster: %v", err)
	}
	defer db.Close()

	// make sure the session works
	if err := db.Query("void").Exec(); err != nil {
		t.Fatalf("unexpected error from void")
	}
}

// newRowsIter returns an Iter over numRows rows of (int, text) columns encoded in buf.
func newRowsIter(numRows int, buf []byte) *Iter {
	return &Iter{
		meta: resultMetadata{
			columns: []ColumnInfo{
				{Name: "id", TypeInfo: intTypeInfo{}},
				{Name: "value", TypeInfo: varcharLikeTypeInfo{typ: TypeVarchar}},
			},
			actualColCount: 2,
		},
		numRows: numRows,
		framer:  &framer{buf: buf},
	}
}

func TestIterRows(t *testing.T) {
	texts := []string{"one", "two", "three"}
	var buf []byte
	for i, text := range texts {
		buf = appendBytes(buf, []byte{0, 0, 0, byte(i + 1)})
		buf = appendBytes(buf, []byte(text))
	}
	// The last value is truncated.
	buf = buf[:len(buf)-1]
	const expectedErr = "not enough bytes in buffer to read bytes require 5 got: 4"

	var id int
	var value string

	t.Run("Scan", func(t *testing.T) {
		iter := newRowsIter(3, buf)
		for i, text := range texts[:2] {
			require.True(t, iter.Scan(&id, &value))
			require.Equal(t, []interface{}{i + 1, text}, []interface{}{id, value})
		}
		require.False(t, iter.Scan(&id, &value))
		require.EqualError(t, iter.Close(), expectedErr)
	})

	t.Run("Scanner", func(t *testing.T) {
		scanner := newRowsIter(3, buf).Scanner()
		for i, text := range texts[:2] {
			require.True(t, scanner.Next())
			require.NoError(t, scanner.Scan(&id, &value))
			require.Equal(t, []interface{}{i + 1, text}, []interface{}{id, value})
		}
		require.False(t, scanner.Next())
		require.EqualError(t, scanner.Err(), expectedErr)
	})
}

func TestIterScanColumnAfterTuple(t *testing.T) {
	newIter := func() *Iter {
		var buf []byte
		for i, text := range []string{"one", "two"} {
			tuple := appendBytes(nil, []byte{0, 0, 0, byte(i + 1)})
			buf = appendBytes(buf, appendBytes(tuple, []byte(text)))
		}
		iter := newRowsIter(1, appendBytes(buf, []byte("last")))
		tuple := TupleTypeInfo{Elems: []TypeInfo{intTypeInfo{}, varcharLikeTypeInfo{typ: TypeVarchar}}}
		iter.meta.columns = []ColumnInfo{{TypeInfo: tuple}, {TypeInfo: tuple}, {TypeInfo: tuple.Elems[1]}}
		iter.meta.actualColCount = 5
		return iter
	}

	var id1, id2 int
	var value1, value2, last string
	for _, tc := range []struct {
		name     string
		dest     []interface{}
		expected []interface{}
	}{
		{"all", []interface{}{&id1, &value1, &id2, &value2, &last}, []interface{}{1, "one", 2, "two", "last"}},
		{"skip first tuple", []interface{}{nil, nil, &id2, &value2, &last}, []interface{}{0, "", 2, "two", "last"}},
		{"skip an element of each tuple", []interface{}{nil, &value1, &id2, nil, &last}, []interface{}{0, "one", 2, "", "last"}},
		{"skip second tuple", []interface{}{&id1, &value1, nil, nil, &last}, []interface{}{1, "one", 0, "", "last"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			id1, value1, id2, value2, last = 0, "", 0, "", ""
			iter := newIter()
			require.True(t, iter.Scan(tc.dest...))
			require.NoError(t, iter.Close())
			require.Equal(t, tc.expected, []interface{}{id1, value1, id2, value2, last})

			id1, value1, id2, value2, last = 0, "", 0, "", ""
			scanner := newIter().Scanner()
			require.True(t, scanner.Next())
			require.NoError(t, scanner.Scan(tc.dest...))
			require.NoError(t, scanner.Err())
			require.Equal(t, tc.expected, []interface{}{id1, value1, id2, value2, last})
		})
	}
}

func TestIterMapScanSkip(t *testing.T) {
	newIter := func() *Iter {
		pair := appendBytes(appendBytes(nil, []byte{0, 0, 0, 1}), []byte("one"))
		iter := newRowsIter(1, appendBytes(appendBytes(nil, pair), []byte("last")))
		tuple := TupleTypeInfo{Elems: []TypeInfo{intTypeInfo{}, varcharLikeTypeInfo{typ: TypeVarchar}}}
		iter.meta.columns = []ColumnInfo{{Name: "pair", TypeInfo: tuple}, {Name: "last", TypeInfo: tuple.Elems[1]}}
		iter.meta.actualColCount = 3
		return iter
	}

	for _, skipped := range []string{"pair[0]", "pair[1]", "last"} {
		t.Run(skipped, func(t *testing.T) {
			expected := map[string]interface{}{"pair[0]": 1, "pair[1]": "one", "last": "last"}
			expected[skipped] = nil

			iter := newIter()
			m := map[string]interface{}{skipped: nil}
			require.True(t, iter.MapScan(m))
			require.NoError(t, iter.Close())
			require.Equal(t, expected, m)
		})
	}
}

func TestIterScanAllocations(t *testing.T) {
	const numRows = 100
	var buf []byte
	for i := 0; i < numRows; i++ {
		buf = appendBytes(buf, []byte{0, 0, 0, byte(i)})
		buf = appendBytes(buf, []byte("value"))
	}

	var id int
	value := make([]byte, 0, 16)
	allocs := testing.AllocsPerRun(10, func() {
		iter := newRowsIter(numRows, buf)
		for iter.Scan(&id, &value) {
		}
		if err := iter.Close(); err != nil {
			t.Error(err)
		}
	})
	require.Less(t, allocs, float64(numRows), "Scan allocates for each row")
}

func BenchmarkIterScan(b *testing.B) {
	const numRows = 1000
	var buf []byte
	for i := 0; i < numRows; i++ {
		buf = appendBytes(buf, []byte{0, 0, byte(i >> 8), byte(i)})
		buf = appendBytes(buf, []byte("a value of a text column"))
	}

	var id int
	var value []byte
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		iter := newRowsIter(numRows, buf)
		for iter.Scan(&id, &value) {
		}
		if err := iter.Close(); err != nil {
			b.Fatal(err)
		}
	}
}
