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

package pf

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/apache/pulsar-client-go/pulsar"
	"github.com/prometheus/client_golang/prometheus"
)

// FunctionContext provides contextual information to the executing function.
// Features like which message id we are handling, whats the topic name of the
// message, what are our operating constraints, etc can be accessed by the
// executing function
type FunctionContext struct {
	instanceConf           *instanceConf
	userConfigs            map[string]interface{}
	secrets                *functionSecrets
	logAppender            *LogAppender
	outputMessage          func(topic string) pulsar.Producer
	outputMessageWithError func(topic string) (pulsar.Producer, error)
	userMetrics            sync.Map
	record                 pulsar.Message
}

// processSecrets is shared by every function context of the process, so that the secrets map is
// parsed once however many contexts are created.
var (
	processSecretsOnce     sync.Once
	processSecrets         *functionSecrets
	processSecretsPanicked bool
	processSecretsPanic    interface{}
)

// NewFuncContext returns a new Function context
func NewFuncContext() *FunctionContext {
	fc := newFuncContextWithConf(newInstanceConf())
	fc.secrets = getProcessSecrets(func() *functionSecrets { return fc.secrets })
	return fc
}

// getProcessSecrets returns processSecrets, set to what newSecrets returns on the first call. If
// newSecrets panics, that call and every later call panic with the same value, so that a recovered
// panic does not leave the process without secrets that then read as ErrSecretNotFound.
func getProcessSecrets(newSecrets func() *functionSecrets) *functionSecrets {
	processSecretsOnce.Do(func() {
		panicked := true
		defer func() {
			if panicked {
				processSecretsPanicked = true
				processSecretsPanic = recover()
			}
		}()
		processSecrets = newSecrets()
		panicked = false
	})
	if processSecretsPanicked {
		panic(processSecretsPanic)
	}
	return processSecrets
}

func newFuncContextWithConf(instanceConf *instanceConf) *FunctionContext {
	userConfigs := buildUserConfig(instanceConf.funcDetails.GetUserConfig())

	fc := &FunctionContext{
		instanceConf: instanceConf,
		userConfigs:  userConfigs,
		secrets:      newFunctionSecrets(instanceConf),
	}
	return fc
}

// GetInstanceID returns the id of the instance that invokes the running pulsar
// function.
func (c *FunctionContext) GetInstanceID() int {
	return c.instanceConf.instanceID
}

// GetInputTopics returns a list of all input topics the pulsar function has been
// invoked on
func (c *FunctionContext) GetInputTopics() []string {
	inputMap := c.instanceConf.funcDetails.GetSource().InputSpecs
	inputTopics := make([]string, len(inputMap))
	i := 0
	for k := range inputMap {
		inputTopics[i] = k
		i++
	}
	return inputTopics
}

// GetOutputTopic returns the output topic the pulsar function was invoked on
func (c *FunctionContext) GetOutputTopic() string {
	return c.instanceConf.funcDetails.GetSink().Topic
}

// GetTenantAndNamespace returns the tenant and namespace the pulsar function
// belongs to in the format of `<tenant>/<namespace>`
func (c *FunctionContext) GetTenantAndNamespace() string {
	return c.GetFuncTenant() + "/" + c.GetFuncNamespace()
}

// GetTenantAndNamespaceAndName returns the full name of the pulsar function in
// the format of `<tenant>/<namespace>/<function name>`
func (c *FunctionContext) GetTenantAndNamespaceAndName() string {
	return c.GetFuncTenant() + "/" + c.GetFuncNamespace() + "/" + c.GetFuncName()
}

// GetFuncTenant returns the tenant the pulsar function belongs to
func (c *FunctionContext) GetFuncTenant() string {
	return c.instanceConf.funcDetails.Tenant
}

// GetFuncName returns the name given to the pulsar function
func (c *FunctionContext) GetFuncName() string {
	return c.instanceConf.funcDetails.Name
}

// GetFuncNamespace returns the namespace the pulsar function belongs to
func (c *FunctionContext) GetFuncNamespace() string {
	return c.instanceConf.funcDetails.Namespace
}

// GetFuncID returns the id of the pulsar function
func (c *FunctionContext) GetFuncID() string {
	return c.instanceConf.funcID
}

// GetPort returns the port the pulsar function communicates on
func (c *FunctionContext) GetPort() int {
	return c.instanceConf.port
}

// GetClusterName returns the name of the cluster the pulsar function is running
// in
func (c *FunctionContext) GetClusterName() string {
	return c.instanceConf.clusterName
}

// GetExpectedHealthCheckInterval returns the expected time between health checks
// in seconds
func (c *FunctionContext) GetExpectedHealthCheckInterval() int32 {
	return c.instanceConf.expectedHealthCheckInterval
}

// GetExpectedHealthCheckIntervalAsDuration returns the expected time between
// health checks in seconds as a time.Duration
func (c *FunctionContext) GetExpectedHealthCheckIntervalAsDuration() time.Duration {
	return time.Duration(c.instanceConf.expectedHealthCheckInterval)
}

// GetMaxIdleTime returns the amount of time the pulsar function has to respond
// to the most recent health check before it is considered to be failing.
func (c *FunctionContext) GetMaxIdleTime() int64 {
	return int64(c.GetExpectedHealthCheckIntervalAsDuration() * 3 * time.Second)
}

// GetFuncVersion returns the version of the pulsar function
func (c *FunctionContext) GetFuncVersion() string {
	return c.instanceConf.funcVersion
}

// GetUserConfValue returns the value of a key from the pulsar function's user
// configuration map
func (c *FunctionContext) GetUserConfValue(key string) interface{} {
	return c.userConfigs[key]
}

// GetUserConfMap returns the pulsar function's user configuration map
func (c *FunctionContext) GetUserConfMap() map[string]interface{} {
	return c.userConfigs
}

// GetSecret returns the secret the pulsar function was given under secretName,
// for example with the --secrets option of pulsar-admin. The secret is resolved
// by the secrets provider that the function worker selected for the function:
// the clear text provider returns the value in the secrets map of the function,
// and the environment based provider, which the Kubernetes runtime selects,
// returns the environment variable named secretName. No provider name ("")
// means clear text, which is what the process runtime of an older function
// worker expects.
//
// The error wraps ErrSecretNotFound when the function has no secret of that
// name or the secrets provider has none for it. It wraps
// ErrUnsupportedSecretsProvider when the function worker selected a secrets
// provider that the Go instance does not implement, or when the clear text
// provider is selected and the declared secret is a JSON object or array, the
// shape of a secret reference such as the Kubernetes {"path": ..., "key": ...},
// rather than a value. Both are reported only for a secret that the function
// declares, and do not affect startup.
//
// Upgrade the function workers before deploying functions built with this
// version of the SDK. A function worker that predates secrets support in Go
// sends no provider name, so on Kubernetes the function reads the secrets map
// as clear text: a secret reference that is a JSON object or array fails with
// ErrUnsupportedSecretsProvider, and one that is a string is returned as the
// secret.
func (c *FunctionContext) GetSecret(ctx context.Context, secretName string) (string, error) {
	return getSecret(ctx, c.secrets, secretName)
}

func getSecret(ctx context.Context, secrets *functionSecrets, secretName string) (string, error) {
	secret, err := secrets.get(ctx, secretName)
	if err != nil {
		return "", fmt.Errorf("secret %q: %w", secretName, err)
	}
	return secret, nil
}

// NewOutputMessage send message to the topic @param topicName: The name of the
// topic for output message
func (c *FunctionContext) NewOutputMessage(topicName string) pulsar.Producer {
	return c.outputMessage(topicName)
}

// NewOutputMessageWithError send message to the topic and returns a potential error
// @param topicName: The name of the topic for output message
// @return A Pulsar producer for the given topic and an error, if any.
func (c *FunctionContext) NewOutputMessageWithError(topicName string) (pulsar.Producer, error) {
	return c.outputMessageWithError(topicName)
}

// SetCurrentRecord sets the current message into the function context called
// for each message before executing a handler function
func (c *FunctionContext) SetCurrentRecord(record pulsar.Message) {
	c.record = record
}

// GetCurrentRecord gets the current message from the function context
func (c *FunctionContext) GetCurrentRecord() pulsar.Message {
	return c.record
}

// GetMetricsPort returns the port the pulsar function metrics listen on
func (c *FunctionContext) GetMetricsPort() int {
	return c.instanceConf.metricsPort
}

// RecordMetric records an observation to the user_metric summary with the provided value
func (c *FunctionContext) RecordMetric(metricName string, metricValue float64) {
	v, ok := c.userMetrics.Load(metricName)
	if !ok {
		v, _ = c.userMetrics.LoadOrStore(metricName, userMetricSummary.WithLabelValues(
			c.GetFuncTenant(),
			c.GetTenantAndNamespace(),
			c.GetFuncName(),
			c.GetFuncID(),
			c.GetClusterName(),
			c.GetTenantAndNamespaceAndName(),
			metricName,
		))
	}
	v.(prometheus.Observer).Observe(metricValue)
}

// GetMetricsRegistry returns the Prometheus registry that backs the function's
// metrics endpoint, so a function can register additional collectors (counters,
// gauges, histograms, ...) that are then exposed on the same endpoint alongside
// the SDK's own metrics.
//
// Every metric registered through it carries the same tenant, namespace, name,
// instance_id, cluster and fqfn labels as the SDK's metrics, so the series of
// different function instances stay distinct when a worker aggregates their
// endpoints. Collectors must not define labels with those names themselves.
//
// The registry is shared by the whole process, so register each collector once
// (e.g. with sync.Once) rather than on every invocation: registering it again
// returns a prometheus.AlreadyRegisteredError. Metric names prefixed with
// "pulsar_function_" are reserved for SDK metrics. A collector whose
// fully-qualified name collides with an already-registered metric fails to
// register: Register returns an error, while MustRegister panics.
func (c *FunctionContext) GetMetricsRegistry() prometheus.Registerer {
	return prometheus.WrapRegistererWith(prometheus.Labels{
		"tenant":      c.GetFuncTenant(),
		"namespace":   c.GetTenantAndNamespace(),
		"name":        c.GetFuncName(),
		"instance_id": c.GetFuncID(),
		"cluster":     c.GetClusterName(),
		"fqfn":        c.GetTenantAndNamespaceAndName(),
	}, reg)
}

// An unexported type to be used as the key for types in this package. This
// prevents collisions with keys defined in other packages.
type key struct{}

// contextKey is the key for FunctionContext values in context.Context. It is
// unexported; clients should use FunctionContext.NewContext and
// FunctionContext.FromContext instead of using this key directly.
var contextKey = &key{}

// NewContext returns a new Context that carries value u.
func NewContext(parent context.Context, fc *FunctionContext) context.Context {
	return context.WithValue(parent, contextKey, fc)
}

// FromContext returns the User value stored in ctx, if any.
func FromContext(ctx context.Context) (*FunctionContext, bool) {
	fc, ok := ctx.Value(contextKey).(*FunctionContext)
	return fc, ok
}

func buildUserConfig(data string) map[string]interface{} {
	m := make(map[string]interface{})

	json.Unmarshal([]byte(data), &m)

	return m
}
