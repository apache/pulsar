//
// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.
//

package conf

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// GetConf parses the command line and the configuration it points to once per process and copies
// the cached configuration into the receiver, so concurrent callers do not race on the flag
// state. The default config is conf/conf.yaml, which init makes reachable by changing directory.
func TestGetConf_parsesOnceAndCopiesTheCache(t *testing.T) {
	first := (&Conf{}).GetConf()
	require.NotNil(t, first, "conf/conf.yaml must be loadable from the package directory")
	assert.Equal(t, "pulsar://localhost:6650", first.PulsarServiceURL)
	assert.Equal(t, 101, first.InstanceID)
	assert.Equal(t, "go-function", first.Name)

	// The flag targets are package globals; restore them so this test stays order-independent.
	originalConfContent, originalConfFilePath := confContent, confFilePath
	t.Cleanup(func() {
		confContent, confFilePath = originalConfContent, originalConfFilePath
	})

	// A second parse would pick the changed flags up, so the cached values prove it is not parsed
	// again.
	confContent = `{"pulsarServiceURL":"pulsar://changed:6650","instanceID":999,"name":"changed"}`
	confFilePath = "conf-file-that-does-not-exist.yaml"

	second := (&Conf{}).GetConf()
	require.NotNil(t, second)
	// GetConf copies the cache into the receiver rather than handing out the cache itself.
	assert.NotSame(t, first, second)
	assert.Equal(t, *first, *second)
	assert.Equal(t, "pulsar://localhost:6650", second.PulsarServiceURL)
	assert.Equal(t, 101, second.InstanceID)
	assert.Equal(t, "go-function", second.Name)

	// SourceInputSpecs is copied, so a caller that puts a sentinel into the map it got does not
	// change what the cache and later callers see.
	if first.SourceInputSpecs == nil {
		first.SourceInputSpecs = make(map[string]string)
	}
	first.SourceInputSpecs["sentinel-topic"] = "sentinel-spec"

	third := (&Conf{}).GetConf()
	require.NotNil(t, third)
	_, leaked := third.SourceInputSpecs["sentinel-topic"]
	assert.False(t, leaked, "a change to the returned SourceInputSpecs must not leak into the cache")
}
