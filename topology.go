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
	"fmt"
	"sort"
	"strconv"
	"strings"
)

type hostTokens struct {
	// token is end (inclusive) of token range these hosts belong to
	token token
	hosts []*HostInfo
}

// tokenRingReplicas maps token ranges to list of replicas.
// The elements in tokenRingReplicas are sorted by token ascending.
// The range for a given item in tokenRingReplicas starts after preceding range and ends with the token specified in
// token. The end token is part of the range.
// The lowest (i.e. index 0) range wraps around the ring (its preceding range is the one with largest index).
type tokenRingReplicas []hostTokens

func (h tokenRingReplicas) Less(i, j int) bool { return h[i].token.Less(h[j].token) }
func (h tokenRingReplicas) Len() int           { return len(h) }
func (h tokenRingReplicas) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }

func (h tokenRingReplicas) replicasFor(t token) *hostTokens {
	if len(h) == 0 {
		return nil
	}

	p := sort.Search(len(h), func(i int) bool {
		return !h[i].token.Less(t)
	})

	if p >= len(h) {
		// rollover
		p = 0
	}

	return &h[p]
}

type placementStrategy interface {
	replicaMap(tokenRing *tokenRing, logger StructuredLogger) tokenRingReplicas
	replicationFactor(dc string) int
	// strategyKey returns a unique identifier string for this strategy instance.
	// Two strategy instances with identical configuration should return the same key.
	strategyKey() string
}

func getReplicationFactorFromOpts(val interface{}) (int, error) {
	switch v := val.(type) {
	case int:
		if v < 0 {
			return 0, fmt.Errorf("invalid replication_factor %d", v)
		}
		return v, nil
	case string:
		n, err := strconv.Atoi(v)
		if err != nil {
			return 0, fmt.Errorf("invalid replication_factor %q: %v", v, err)
		} else if n < 0 {
			return 0, fmt.Errorf("invalid replication_factor %d", n)
		}
		return n, nil
	default:
		return 0, fmt.Errorf("unknown replication_factor type %T", v)
	}
}

func getStrategy(ks *KeyspaceMetadata, logger StructuredLogger) placementStrategy {
	switch {
	case strings.Contains(ks.StrategyClass, simpleStrategyClass):
		rf, err := getReplicationFactorFromOpts(ks.StrategyOptions["replication_factor"])
		if err != nil {
			logger.Warning("Failed to parse replication factor of keyspace configured with SimpleStrategy.",
				NewLogFieldString("keyspace", ks.Name), NewLogFieldError("err", err))
			return nil
		}
		return newSimpleStrategy(rf)
	case strings.Contains(ks.StrategyClass, networkTopologyStrategyClass):
		dcs := make(map[string]int)
		for dc, rf := range ks.StrategyOptions {
			if dc == "class" {
				continue
			}

			rf, err := getReplicationFactorFromOpts(rf)
			if err != nil {
				logger.Warning("Failed to parse replication factors of keyspace configured with NetworkTopologyStrategy.",
					NewLogFieldString("keyspace", ks.Name), NewLogFieldString("dc", dc), NewLogFieldError("err", err))
				// skip DC if the rf is invalid/unsupported, so that we can at least work with other working DCs.
				continue
			}

			dcs[dc] = rf
		}
		return newNetworkTopology(dcs)
	case strings.Contains(ks.StrategyClass, "LocalStrategy"):
		return nil
	default:
		logger.Warning("Failed to parse replication factor of keyspace due to unknown strategy class.",
			NewLogFieldString("keyspace", ks.Name), NewLogFieldString("strategy_class", ks.StrategyClass))
		return nil
	}
}

const (
	simpleStrategyClass          string = "SimpleStrategy"
	networkTopologyStrategyClass string = "NetworkTopologyStrategy"
)

type simpleStrategy struct {
	rf  int
	key string
}

// newSimpleStrategy creates a new SimpleStrategy with pre-computed strategy key.
// Format: {Strategy}|rf:{RF}
// Example: SimpleStrategy|rf:3
func newSimpleStrategy(rf int) *simpleStrategy {
	return &simpleStrategy{
		rf:  rf,
		key: fmt.Sprintf("%s|rf:%d", simpleStrategyClass, rf),
	}
}

func (s *simpleStrategy) strategyClass() string {
	return simpleStrategyClass
}

func (s *simpleStrategy) strategyKey() string {
	return s.key
}

func (s *simpleStrategy) replicationFactor(dc string) int {
	return s.rf
}

func (s *simpleStrategy) replicaMap(tokenRing *tokenRing, _ StructuredLogger) tokenRingReplicas {
	tokens := tokenRing.tokens
	ring := make(tokenRingReplicas, len(tokens))

	for i, th := range tokens {
		replicas := make([]*HostInfo, 0, s.rf)
		seen := make(map[*HostInfo]bool)

		for j := 0; j < len(tokens) && len(replicas) < s.rf; j++ {
			h := tokens[(i+j)%len(tokens)]
			if !seen[h.host] {
				replicas = append(replicas, h.host)
				seen[h.host] = true
			}
		}

		ring[i] = hostTokens{th.token, replicas}
	}

	sort.Sort(ring)

	return ring
}

type networkTopology struct {
	dcs map[string]int
	key string
}

// newNetworkTopology creates a new NetworkTopologyStrategy with pre-computed strategy key.
func newNetworkTopology(dcs map[string]int) *networkTopology {
	return &networkTopology{
		dcs: dcs,
		key: buildNetworkTopologyKey(dcs),
	}
}

func (n *networkTopology) strategyClass() string {
	return networkTopologyStrategyClass
}

func (n *networkTopology) strategyKey() string {
	return n.key
}

// buildNetworkTopologyKey creates a deterministic strategy key from datacenter replication factors.
// It sorts the datacenters alphabetically to ensure consistent key generation.
//
// Format: {Strategy}|{LenDC}:{DC}:{RF}|{LenDC}:{DC}:{RF}|...
// Example: NetworkTopologyStrategy|3:dc1:3|3:dc2:1
//
// This format prevents collisions even if datacenter names contain special characters,
// by prepending the length of each datacenter name.
func buildNetworkTopologyKey(dcs map[string]int) string {
	dcNames := make([]string, 0, len(dcs))
	for dc := range dcs {
		dcNames = append(dcNames, dc)
	}
	sort.Strings(dcNames)

	// Build key with length-prefixed dc names to prevent ambiguity
	var b strings.Builder
	b.Grow(64)
	b.WriteString(networkTopologyStrategyClass)
	for _, dc := range dcNames {
		b.WriteString("|")
		b.WriteString(strconv.Itoa(len(dc)))
		b.WriteString(":")
		b.WriteString(dc)
		b.WriteString(":")
		b.WriteString(strconv.Itoa(dcs[dc]))
	}
	return b.String()
}

func (n *networkTopology) replicationFactor(dc string) int {
	return n.dcs[dc]
}

func containsHost(hosts []*HostInfo, host *HostInfo) bool {
	for _, h := range hosts {
		if h == host {
			return true
		}
	}
	return false
}

func (n *networkTopology) replicaMap(tokenRing *tokenRing, logger StructuredLogger) tokenRingReplicas {
	// dc -> racks
	dcRacks := make(map[string]map[string]struct{}, len(n.dcs))
	hostsInDC := make(map[string]int, len(n.dcs))

	for _, h := range tokenRing.hosts {
		dc := h.DataCenter()
		rack := h.Rack()

		racks, ok := dcRacks[dc]
		if !ok {
			racks = make(map[string]struct{})
			dcRacks[dc] = racks
		}
		racks[rack] = struct{}{}
		hostsInDC[dc]++
	}

	type dcReplicas struct {
		seenRacks   map[string]struct{}
		missing     int
		rackRepeats int // extra replicas allowed in already-seen racks
	}
	dcs := make(map[string]*dcReplicas, len(n.dcs))

	var totalRF int
	for dc, rf := range n.dcs {
		totalRF += rf
		if rf > 0 && hostsInDC[dc] > 0 {
			racks := len(dcRacks[dc])
			if rf < racks {
				racks = rf
			}
			dcs[dc] = &dcReplicas{seenRacks: make(map[string]struct{}, racks)}
		}
	}

	tokens := tokenRing.tokens
	replicaRing := make(tokenRingReplicas, 0, len(tokens))

	for i, th := range tokenRing.tokens {
		if rf := n.dcs[th.host.DataCenter()]; rf == 0 {
			// skip this token since no replica in this datacenter.
			continue
		}

		for dc, d := range dcs {
			rf := n.dcs[dc]
			for rack := range d.seenRacks {
				delete(d.seenRacks, rack)
			}
			d.rackRepeats = rf - len(dcRacks[dc])
			d.missing = rf
			if hostsInDC[dc] < rf {
				d.missing = hostsInDC[dc]
			}
		}

		// Match Cassandra's NetworkTopologyStrategy host selection and ordering.
		replicas := make([]*HostInfo, 0, totalRF)
		dcsToFill := len(dcs)
		for j := 0; j < len(tokens) && dcsToFill > 0; j++ {
			h := tokens[(i+j)%len(tokens)].host
			d := dcs[h.DataCenter()]
			if d == nil || d.missing == 0 || containsHost(replicas, h) {
				continue
			}

			rack := h.Rack()
			if _, ok := d.seenRacks[rack]; !ok {
				d.seenRacks[rack] = struct{}{}
			} else if d.rackRepeats > 0 {
				d.rackRepeats--
			} else {
				continue
			}

			replicas = append(replicas, h)
			d.missing--
			if d.missing == 0 {
				dcsToFill--
			}
		}

		if len(replicas) == 0 {
			logger.Warning("No replicas for token. Returning empty map.",
				NewLogFieldString("token", th.token.String()))
			return tokenRingReplicas{}
		} else if !replicas[0].Equal(th.host) {
			logger.Warning("First replica is not the primary replica for the token. Returning empty map.",
				NewLogFieldString("token", th.token.String()),
				NewLogFieldIP("expected", replicas[0].ConnectAddress()),
				NewLogFieldIP("got", th.host.ConnectAddress()))
			return tokenRingReplicas{}
		}

		replicaRing = append(replicaRing, hostTokens{th.token, replicas})
	}

	dcsWithReplicas := 0
	for dc, rf := range n.dcs {
		// We should count only DCs that driver is aware of and have a replication factor > 0
		if _, knownDc := dcRacks[dc]; knownDc && rf > 0 {
			dcsWithReplicas++
		}
	}

	if dcsWithReplicas == len(dcRacks) && len(replicaRing) != len(tokens) {
		logger.Warning("Unexpected state while building replica map. Returning empty map.",
			NewLogFieldString("strategy_key", n.strategyKey()),
			NewLogFieldInt("dcs_with_replicas", dcsWithReplicas),
			NewLogFieldInt("dcs_in_ring", len(dcRacks)),
			NewLogFieldInt("token_ring_size", len(tokens)),
			NewLogFieldInt("replica_ring_size", len(replicaRing)))
		return tokenRingReplicas{}
	}

	return replicaRing
}
