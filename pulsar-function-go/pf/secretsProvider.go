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
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sync"

	log "github.com/apache/pulsar/pulsar-function-go/logutil"
)

// ErrSecretNotFound is returned by FunctionContext.GetSecret when the function has no secret of
// the given name, or when its secrets provider has none for it.
var ErrSecretNotFound = errors.New("secret not found")

// ErrUnsupportedSecretsProvider is returned by FunctionContext.GetSecret when the function worker
// selected a secrets provider that the Go instance does not implement, or when the clear text
// provider is selected and a declared secret is a JSON object or array, the shape of a secret
// reference, rather than a value. Startup is not affected.
var ErrUnsupportedSecretsProvider = errors.New("unsupported secrets provider")

// secretsProvider resolves a secret that is in the secrets map of the function. pathToSecret is
// what the map holds for secretName: the string itself, the JSON text of a value that is not a
// string, or "" for null. What it means is up to the provider.
type secretsProvider interface {
	provideSecret(ctx context.Context, secretName, pathToSecret string) (string, error)
}

// clearTextSecretsProvider treats the value in the secrets map as the secret itself.
type clearTextSecretsProvider struct{}

func (clearTextSecretsProvider) provideSecret(_ context.Context, _, pathToSecret string) (string, error) {
	return pathToSecret, nil
}

// environmentBasedSecretsProvider reads the secret from the environment variable named after it.
// That is where the Kubernetes runtime puts the secrets of a function.
type environmentBasedSecretsProvider struct{}

func (environmentBasedSecretsProvider) provideSecret(_ context.Context, secretName, _ string) (string, error) {
	secret, ok := os.LookupEnv(secretName)
	if !ok {
		return "", ErrSecretNotFound
	}
	return secret, nil
}

// newSecretsProvider returns the secrets provider that the function worker selected.
//
// The instance is compiled into the function binary, so it has to work with any worker. A worker
// that predates secrets support in Go sends no class name, which selects clear text, as the
// process runtime of such a worker expects. A worker with a custom SecretsProviderConfigurator can
// send every runtime the same class name, which is then the name of a Java or Python class. The
// Java and Python names of the two providers are therefore accepted. Any other name fails closed
// on lookup, not at startup: the error wraps ErrUnsupportedSecretsProvider and names the class,
// and the function gets no secret rather than take a secret reference for the secret.
func newSecretsProvider(className string) (secretsProvider, error) {
	switch className {
	case "EnvironmentBasedSecretsProvider",
		"secretsprovider.EnvironmentBasedSecretsProvider",
		"org.apache.pulsar.functions.secretsprovider.EnvironmentBasedSecretsProvider":
		return environmentBasedSecretsProvider{}, nil
	case "",
		"ClearTextSecretsProvider",
		"secretsprovider.ClearTextSecretsProvider",
		"org.apache.pulsar.functions.secretsprovider.ClearTextSecretsProvider":
		return clearTextSecretsProvider{}, nil
	default:
		log.Warnf("unknown secrets provider %q, the function cannot read its secrets", className)
		return nil, fmt.Errorf("%w %q", ErrUnsupportedSecretsProvider, className)
	}
}

// functionSecrets reads the secrets of a function through the secrets provider that the function
// worker selected. Neither the secrets map nor the provider is looked at before a secret is read,
// so a function that reads none is not affected by a malformed map or an unsupported provider.
// The provider is resolved only for a secret that is in the map.
type functionSecrets struct {
	className  string // the class name of the secrets provider that the function worker selected
	secretsMap string // the secrets map of the function, a JSON object, or ""

	load    sync.Once
	secrets map[string]json.RawMessage
	err     error

	providerOnce sync.Once
	provider     secretsProvider
	providerErr  error
}

func newFunctionSecrets(instanceConf *instanceConf) *functionSecrets {
	return &functionSecrets{
		className:  instanceConf.secretsProviderClassName,
		secretsMap: instanceConf.funcDetails.GetSecretsMap(),
	}
}

func (s *functionSecrets) get(ctx context.Context, secretName string) (string, error) {
	if s == nil {
		return "", ErrSecretNotFound
	}
	s.load.Do(func() {
		if s.secretsMap == "" {
			return
		}
		if err := json.Unmarshal([]byte(s.secretsMap), &s.secrets); err != nil {
			// The error does not repeat the secrets map: under the clear text provider it is
			// the secrets.
			s.err = errors.New("the secrets map of the function is not a JSON object")
		}
	})
	if s.err != nil {
		return "", s.err
	}
	value, ok := s.secrets[secretName]
	if !ok {
		return "", ErrSecretNotFound
	}
	var pathToSecret string
	isString := json.Unmarshal(value, &pathToSecret) == nil
	if !isString {
		// not a string: the provider gets the JSON text, which keeps a number as it was written
		pathToSecret = string(value)
	}
	s.providerOnce.Do(func() {
		s.provider, s.providerErr = newSecretsProvider(s.className)
	})
	if s.providerErr != nil {
		return "", s.providerErr
	}
	if _, clearText := s.provider.(clearTextSecretsProvider); clearText && !isString && isJSONObjectOrArray(value) {
		// The error does not repeat the value: it may be the secret.
		return "", fmt.Errorf("%w: the clear text secrets provider is selected and the value is "+
			"a secret reference, not a value; upgrade the function worker",
			ErrUnsupportedSecretsProvider)
	}
	return s.provider.provideSecret(ctx, secretName, pathToSecret)
}

// isJSONObjectOrArray reports whether value is a JSON object or array.
func isJSONObjectOrArray(value json.RawMessage) bool {
	trimmed := bytes.TrimSpace(value)
	return len(trimmed) > 0 && (trimmed[0] == '{' || trimmed[0] == '[')
}
