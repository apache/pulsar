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

// GetConf decodes the configuration into the receiver: values the configuration omits keep what
// the caller already set, and values it sets override them. The default config is conf/conf.yaml,
// which init makes reachable by changing directory.
func TestGetConf_preservesCallerDefaults(t *testing.T) {
	c := &Conf{
		PulsarWebServiceURL: "http://localhost:8080",
		InstanceID:          7,
		Name:                "caller-name",
	}

	got := c.GetConf()
	require.NotNil(t, got, "conf/conf.yaml must be loadable from the package directory")

	// conf/conf.yaml does not set the web service URL, so the caller default survives
	assert.Equal(t, "http://localhost:8080", got.PulsarWebServiceURL)
	// the configuration sets these, so they override the caller defaults
	assert.Equal(t, 101, got.InstanceID)
	assert.Equal(t, "go-function", got.Name)
	assert.Equal(t, "pulsar://localhost:6650", got.PulsarServiceURL)

	// the configuration is decoded into the receiver, not into a copy
	assert.Same(t, c, got)
}

// An explicit configuration value overrides the default the caller set on the receiver.
func TestGetConf_explicitConfigOverridesCallerDefault(t *testing.T) {
	c := &Conf{PulsarServiceURL: "http://caller-default"}

	got := c.GetConf()
	require.NotNil(t, got)
	assert.Equal(t, "pulsar://localhost:6650", got.PulsarServiceURL)
}

// The configuration content is decoded into the receiver too, so a field it omits keeps the caller
// default.
func TestGetConf_confContentPreservesOmittedFields(t *testing.T) {
	originalConfContent, originalConfFilePath := confContent, confFilePath
	t.Cleanup(func() {
		confContent, confFilePath = originalConfContent, originalConfFilePath
	})
	confContent = `{"instanceID":999}`
	confFilePath = ""

	c := &Conf{Name: "caller-name", PulsarWebServiceURL: "http://caller-web"}
	got := c.GetConf()
	require.NotNil(t, got)

	assert.Equal(t, 999, got.InstanceID)
	// the content omits these, so the caller defaults survive
	assert.Equal(t, "caller-name", got.Name)
	assert.Equal(t, "http://caller-web", got.PulsarWebServiceURL)
}
