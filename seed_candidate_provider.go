// Copyright 2014-2026 Aerospike, Inc.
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

package aerospike

import (
	"io"
	"reflect"

	"github.com/aerospike/aerospike-client-go/v8/types"
)

// SeedCandidateContext describes one seed refresh call to a
// SeedCandidateProvider.
type SeedCandidateContext struct {
	// ClusterName is the configured ClientPolicy.ClusterName.
	ClusterName string

	// ConfiguredSeeds are the seed hosts the client was constructed with.
	// The slice and its hosts are read-only.
	ConfiguredSeeds []*Host

	// TendIteration counts refresh calls to this provider: the cluster tend
	// iteration in tend mode, the refresh loop iteration in thread mode.
	// It is zero on the first call during client initialization. Gate one-time
	// setup on provider state, not on this value.
	TendIteration int64
}

// SeedCandidateProvider supplies bootstrap and re-seed hosts. It does not
// define cluster membership. Nodes come from the server's peers lists.
//
// A provider embeds SeedCandidateProviderDefaults by value, not as a pointer,
// and overrides only the optional methods it needs.
type SeedCandidateProvider interface {
	// RefreshSeedCandidates returns seed candidates in preference order.
	// An empty list is valid, not an error. A nil host, an empty name or a
	// port outside 1-65535 fails the whole refresh, unless the host matches
	// a configured seed.
	RefreshSeedCandidates(seedContext *SeedCandidateContext) ([]*Host, error)

	// NeedsPeriodicRefresh is true when candidates can change over time.
	// False means the provider is called once at client initialization.
	NeedsPeriodicRefresh() bool

	// SupportsDeadline is true when RefreshSeedCandidates bounds its own run
	// time to ClientPolicy.DiscoveryTendRefreshDeadline. Required for
	// DiscoveryExecutionTend. Optional; the default is false.
	SupportsDeadline() bool

	// Close is optional. The client calls it once, after its last call to the
	// provider: on client close, on a failed client creation, or when it
	// rejects the configuration file naming the provider, which then was
	// never used. Errors and panics are logged.
	io.Closer

	mustEmbedSeedCandidateProviderDefaults()
}

// SeedCandidateProviderDefaults supplies the optional SeedCandidateProvider
// methods.
type SeedCandidateProviderDefaults struct{}

// SupportsDeadline returns false.
func (SeedCandidateProviderDefaults) SupportsDeadline() bool { return false }

// Close does nothing.
func (SeedCandidateProviderDefaults) Close() error { return nil }

func (SeedCandidateProviderDefaults) mustEmbedSeedCandidateProviderDefaults() {}

// requireSeedProviderDefaultsEmbeddedByValue rejects a seed provider that is a nil pointer or embeds SeedCandidateProviderDefaults as a nil pointer.
func requireSeedProviderDefaultsEmbeddedByValue(provider SeedCandidateProvider) Error {
	if provider == nil {
		return nil
	}
	if value := reflect.ValueOf(provider); value.Kind() == reflect.Pointer && value.IsNil() {
		return newError(types.PARAMETER_ERROR, "Seed candidate provider "+seedProviderDisplayName(provider)+" is a nil pointer")
	}
	if defaultsReachable(provider.mustEmbedSeedCandidateProviderDefaults) {
		return nil
	}
	return newError(types.PARAMETER_ERROR, "Seed candidate provider "+seedProviderDisplayName(provider)+" embeds SeedCandidateProviderDefaults as a nil pointer, embed it by value")
}
