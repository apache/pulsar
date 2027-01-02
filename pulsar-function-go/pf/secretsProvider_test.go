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
	_ "embed"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"

	cfg "github.com/apache/pulsar/pulsar-function-go/conf"
	log "github.com/apache/pulsar/pulsar-function-go/logutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// workerInstanceConf is the config that the function worker passes to a Go function with secrets
// on Kubernetes: RuntimeUtilsTest.goInstanceConfIsTheOneTheGoInstanceIsTestedWith, on the Java
// side, checks that the worker builds exactly this file.
//
//go:embed testdata/go-instance-conf.json
var workerInstanceConf []byte

// unknownProviderConf selects the provider of a class that the instance does not implement, with
// one secret declared in its secrets map. The provider is resolved lazily, on the first read of a
// declared secret.
const unknownProviderConf = `{
	"autoAck": true,
	"userConfig": "{\"key\": \"value\"}",
	"secretsProviderClassName": "com.example.VaultSecretsProvider",
	"secretsMap": "{\"DB_PASSWORD\": \"db@DB_PASSWORD\"}"
}`

// unknownProviderWarning is the warning the instance logs, once, when it resolves a provider that
// it does not implement.
const unknownProviderWarning = `unknown secrets provider "com.example.VaultSecretsProvider", ` +
	`the function cannot read its secrets`

// newFuncContextFromWorkerConf builds the function context from the JSON the function worker
// passes in -instance-conf, as conf.GetConf does.
func newFuncContextFromWorkerConf(t *testing.T, instanceConfJSON string) *FunctionContext {
	conf := &cfg.Conf{}
	require.NoError(t, json.Unmarshal([]byte(instanceConfJSON), conf))
	return newFuncContextWithConf(newInstanceConfWithConf(conf))
}

// drainedLogs is the log entries captured since the previous call, as one string.
func drainedLogs() string {
	return strings.Join(log.DrainEntries(), "\n")
}

// The instance is compiled into the function binary and reads its config from the JSON that the
// worker builds, so the two sides are tested against one file. A change to one side that the other
// does not follow fails this test or the Java one.
func TestInstanceUnderstandsTheConfOfTheWorker(t *testing.T) {
	t.Setenv("DB_PASSWORD", "password-from-env")
	t.Setenv("DB_USER", "user-from-env")
	fc := newFuncContextFromWorkerConf(t, string(workerInstanceConf))

	assert.Equal(t, "public/default/go-secrets", fc.GetTenantAndNamespaceAndName())
	assert.Equal(t, []string{"persistent://public/default/go-secrets-in"}, fc.GetInputTopics())
	assert.Equal(t, "persistent://public/default/go-secrets-out", fc.GetOutputTopic())
	assert.Equal(t, "value", fc.GetUserConfValue("key"))

	assert.Equal(t, "go-instance-conf-function-id", fc.GetFuncID())
	assert.Equal(t, "go-instance-conf-function-version", fc.GetFuncVersion())
	assert.Equal(t, 9093, fc.GetPort())
	assert.Equal(t, 9094, fc.GetMetricsPort())
	assert.Equal(t, "standalone", fc.GetClusterName())
	assert.Equal(t, "org.apache.pulsar.client.impl.auth.AuthenticationToken", fc.instanceConf.authPlugin)
	assert.Equal(t, "file:///etc/auth/token", fc.instanceConf.authParams)
	// there is no getter for the service URL of the instance
	assert.Equal(t, "pulsar://localhost:6650", fc.instanceConf.pulsarServiceURL)

	// the worker selected the environment based provider, so the secrets come from the environment
	for secretName, expected := range map[string]string{
		"DB_PASSWORD": "password-from-env",
		"DB_USER":     "user-from-env",
	} {
		secret, err := fc.GetSecret(context.Background(), secretName)
		assert.NoError(t, err)
		assert.Equal(t, expected, secret)
	}
}

func TestGetSecret_providerOfTheWorker(t *testing.T) {
	t.Setenv("PF_TEST_SECRET", "from-env")
	testCases := []struct {
		className string
		expected  string
	}{
		// a worker that predates secrets support in Go sends no name
		{"", "clear"},
		{"ClearTextSecretsProvider", "clear"},
		{"EnvironmentBasedSecretsProvider", "from-env"},
		// a custom SecretsProviderConfigurator can send every runtime the name of the Python or Java class
		{"secretsprovider.ClearTextSecretsProvider", "clear"},
		{"secretsprovider.EnvironmentBasedSecretsProvider", "from-env"},
		{"org.apache.pulsar.functions.secretsprovider.ClearTextSecretsProvider", "clear"},
		{"org.apache.pulsar.functions.secretsprovider.EnvironmentBasedSecretsProvider", "from-env"},
	}

	for _, testCase := range testCases {
		t.Run(testCase.className, func(t *testing.T) {
			conf := &cfg.Conf{
				AutoACK:                  true,
				SecretsProviderClassName: testCase.className,
				SecretsMap:               `{"PF_TEST_SECRET": "clear"}`,
			}
			fc := newFuncContextWithConf(newInstanceConfWithConf(conf))
			log.DrainEntries()

			secret, err := fc.GetSecret(context.Background(), "PF_TEST_SECRET")
			assert.NoError(t, err)
			assert.Equal(t, testCase.expected, secret)
			assert.NotContains(t, drainedLogs(), "unknown secrets provider")
		})
	}
}

// An unknown provider is resolved lazily, on the first read of a secret that is in the secrets map
// of the function: building the context must not resolve it, and a name that is not declared must
// not resolve it either. Only a declared secret reaches the provider and gets, once, the warning
// that the function cannot read its secrets.
func TestGetSecret_unknownProviderIsResolvedLazily(t *testing.T) {
	log.DrainEntries()

	// an unknown provider must not stop the function from starting
	var fc *FunctionContext
	require.NotPanics(t, func() {
		fc = newFuncContextFromWorkerConf(t, unknownProviderConf)
	})
	require.NotNil(t, fc)
	// nothing is looked at before a secret is read
	assert.Equal(t, "value", fc.GetUserConfValue("key"))
	assert.NotContains(t, drainedLogs(), "unknown secrets provider")

	// a name that is not in the secrets map is not found, before the provider is resolved
	_, err := fc.GetSecret(context.Background(), "NOT_DECLARED")
	assert.ErrorIs(t, err, ErrSecretNotFound)
	assert.NotErrorIs(t, err, ErrUnsupportedSecretsProvider)
	assert.NotContains(t, drainedLogs(), "unknown secrets provider")

	// a declared secret resolves the provider, which is unknown: the function gets an error, not
	// the reference of the secret, and says so once
	log.DrainEntries()
	secret, err := fc.GetSecret(context.Background(), "DB_PASSWORD")
	assert.ErrorIs(t, err, ErrUnsupportedSecretsProvider)
	// it is not "secret not found": the provider is unknown, not the secret
	assert.NotErrorIs(t, err, ErrSecretNotFound)
	assert.Empty(t, secret)
	assert.NotEqual(t, "db@DB_PASSWORD", secret)
	assert.Equal(t, 1, strings.Count(drainedLogs(), unknownProviderWarning))
}

// An unknown provider must not fall back to clear text, which would hand out the reference of the
// secret in the secrets map as if it were the secret.
func TestGetSecret_unknownProviderDoesNotFallBackToClearText(t *testing.T) {
	fc := newFuncContextFromWorkerConf(t, unknownProviderConf)

	secret, err := fc.GetSecret(context.Background(), "DB_PASSWORD")
	assert.ErrorIs(t, err, ErrUnsupportedSecretsProvider)
	// it is not "secret not found": the provider is unknown, not the secret
	assert.NotErrorIs(t, err, ErrSecretNotFound)
	assert.NotEqual(t, "db@DB_PASSWORD", secret)
	assert.Empty(t, secret)
}

// The provider is resolved once, so concurrent reads of a declared secret all fail with the same
// error and the function logs the warning only once. Run with -race.
func TestGetSecret_unknownProvider_concurrentReadsWarnOnce(t *testing.T) {
	fc := newFuncContextFromWorkerConf(t, unknownProviderConf)
	log.DrainEntries()

	const readers = 20
	var wg sync.WaitGroup
	secrets := make([]string, readers)
	errs := make([]error, readers)
	for i := range errs {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			secrets[i], errs[i] = fc.GetSecret(context.Background(), "DB_PASSWORD")
		}(i)
	}
	wg.Wait()

	for i, err := range errs {
		require.Error(t, err, "goroutine %d", i)
		assert.ErrorIs(t, err, ErrUnsupportedSecretsProvider, "goroutine %d", i)
		// the reference is not a secret, so it must never be handed out
		assert.Empty(t, secrets[i], "goroutine %d", i)
		assert.NotEqual(t, "db@DB_PASSWORD", secrets[i], "goroutine %d", i)
	}
	assert.Equal(t, 1, strings.Count(drainedLogs(), unknownProviderWarning))
}

// The Go runtime of a function worker that predates secrets support in Go sends no provider name,
// which means clear text. A declared secret whose value is a JSON object or array is then the
// shape of a secret reference, not a value, so the instance fails closed instead of handing the
// reference out as the secret.
func TestGetSecret_noProviderReferenceFails(t *testing.T) {
	fc := newFuncContextFromWorkerConf(t, `{
		"autoAck": true,
		"secretsMap": "{\"DB_PASSWORD\": {\"path\": \"db\", \"key\": \"password\"}, `+
		`\"DB_CERTIFICATE\": [\"a\", \"b\"], \"PLAIN\": \"cake is a lie\"}"
	}`)

	// a name that is not declared is still not found, before any provider question
	_, err := fc.GetSecret(context.Background(), "NOT_DECLARED")
	assert.ErrorIs(t, err, ErrSecretNotFound)

	for _, reference := range []string{"DB_PASSWORD", "DB_CERTIFICATE"} {
		secret, err := fc.GetSecret(context.Background(), reference)
		// a reference object or array is refused by every clear text provider, no provider included
		assert.ErrorIs(t, err, ErrUnsupportedSecretsProvider, reference)
		// it is not "secret not found": the name is declared
		assert.NotErrorIs(t, err, ErrSecretNotFound, reference)
		assert.Empty(t, secret, reference)
		// the reference is not a secret and must never be repeated or handed out
		assert.NotContains(t, err.Error(), `"path": "db"`, reference)
	}

	// a declared value that is a string is still the secret
	secret, err := fc.GetSecret(context.Background(), "PLAIN")
	assert.NoError(t, err)
	assert.Equal(t, "cake is a lie", secret)
}

// With no provider, only the reference shape fails closed: numbers, booleans and null keep the
// clear text behavior of an older worker, so the guard pins the reference shape alone.
func TestGetSecret_noProviderScalarsRemainClearText(t *testing.T) {
	fc := newFuncContextFromWorkerConf(t, `{
		"autoAck": true,
		"secretsMap": "{\"pin\": 12345678901234567890, \"flag\": true, \"nothing\": null}"
	}`)

	for secretName, expected := range map[string]string{
		// a number is the secret as it was written, not a float
		"pin":     "12345678901234567890",
		"flag":    "true",
		"nothing": "",
	} {
		secret, err := fc.GetSecret(context.Background(), secretName)
		assert.NoError(t, err, secretName)
		assert.Equal(t, expected, secret, secretName)
	}
}

// Every clear text provider refuses the reference shape: the explicit Go name and the Java name a
// custom SecretsProviderConfigurator can send. Scalars and strings stay clear text.
func TestGetSecret_clearTextProvidersRefuseReferences(t *testing.T) {
	testCases := []string{
		"ClearTextSecretsProvider",
		"secretsprovider.ClearTextSecretsProvider",
		"org.apache.pulsar.functions.secretsprovider.ClearTextSecretsProvider",
	}

	for _, className := range testCases {
		t.Run(className, func(t *testing.T) {
			fc := newFuncContextFromWorkerConf(t, `{
				"autoAck": true,
				"secretsProviderClassName": "`+className+`",
				"secretsMap": "{\"object\": {\"path\": \"db\", \"key\": \"password\"}, `+
				`\"array\": [\"a\", \"b\"], \"text\": \"cake is a lie\", \"pin\": 42, \"flag\": true}"
			}`)

			for _, reference := range []string{"object", "array"} {
				secret, err := fc.GetSecret(context.Background(), reference)
				assert.ErrorIs(t, err, ErrUnsupportedSecretsProvider, reference)
				// it is not "secret not found": the name is declared
				assert.NotErrorIs(t, err, ErrSecretNotFound, reference)
				assert.Empty(t, secret, reference)
				// the reference is not a secret and must never be handed out
				assert.NotContains(t, err.Error(), `"path": "db"`, reference)
			}

			// scalars and strings are still the clear text secret
			for secretName, expected := range map[string]string{
				"text": "cake is a lie",
				"pin":  "42",
				"flag": "true",
			} {
				secret, err := fc.GetSecret(context.Background(), secretName)
				assert.NoError(t, err, secretName)
				assert.Equal(t, expected, secret, secretName)
			}
		})
	}
}

func TestGetSecret_clearText(t *testing.T) {
	fc := newFuncContextFromWorkerConf(t, `{
		"autoAck": true,
		"secretsProviderClassName": "ClearTextSecretsProvider",
		"secretsMap": "{\"text\": \"cake is a lie\", \"empty\": \"\", \"pin\": 12345678901234567890,`+
		` \"ratio\": 1.10, \"flag\": true, \"ref\": {\"path\": \"db\", \"key\": \"password\"}, \"null\": null}"
	}`)

	for secretName, expected := range map[string]string{
		"text":  "cake is a lie",
		"empty": "",
		// a number is the secret as it was written, not a float
		"pin":   "12345678901234567890",
		"ratio": "1.10",
		"flag":  "true",
		"null":  "",
	} {
		secret, err := fc.GetSecret(context.Background(), secretName)
		assert.NoError(t, err, secretName)
		assert.Equal(t, expected, secret, secretName)
	}

	// an object is a reference, not a value, under an explicit clear text provider too
	_, err := fc.GetSecret(context.Background(), "ref")
	assert.ErrorIs(t, err, ErrUnsupportedSecretsProvider)
	assert.NotErrorIs(t, err, ErrSecretNotFound)

	_, err = fc.GetSecret(context.Background(), "not-a-secret")
	assert.ErrorIs(t, err, ErrSecretNotFound)
}

func TestGetSecret_environmentBased(t *testing.T) {
	fc := newFuncContextFromWorkerConf(t, `{
		"autoAck": true,
		"secretsProviderClassName": "EnvironmentBasedSecretsProvider",
		"secretsMap": "{\"PF_TEST_SECRET\": {\"path\": \"db\", \"key\": \"password\"},`+
		` \"PF_TEST_EMPTY_SECRET\": {\"path\": \"db\", \"key\": \"empty\"},`+
		` \"PF_TEST_SECRET_THAT_IS_NOT_SET\": {\"path\": \"db\", \"key\": \"user\"}}"
	}`)
	t.Setenv("PF_TEST_SECRET", "from-env")
	t.Setenv("PF_TEST_EMPTY_SECRET", "")
	t.Setenv("PF_TEST_NOT_A_SECRET", "must not be readable")

	secret, err := fc.GetSecret(context.Background(), "PF_TEST_SECRET")
	assert.NoError(t, err)
	assert.Equal(t, "from-env", secret)

	secret, err = fc.GetSecret(context.Background(), "PF_TEST_EMPTY_SECRET")
	assert.NoError(t, err)
	assert.Equal(t, "", secret)

	_, err = fc.GetSecret(context.Background(), "PF_TEST_SECRET_THAT_IS_NOT_SET")
	assert.ErrorIs(t, err, ErrSecretNotFound)

	// only the secrets the function was given are served, not the whole environment
	_, err = fc.GetSecret(context.Background(), "PF_TEST_NOT_A_SECRET")
	assert.ErrorIs(t, err, ErrSecretNotFound)
}

func TestGetSecret_secretsMapFromFunctionDetails(t *testing.T) {
	fc := newFuncContextFromWorkerConf(t, `{
		"secretsProviderClassName": "ClearTextSecretsProvider",
		"functionDetails": "{\"autoAck\": true, \"secretsMap\": \"{\\\"password\\\": \\\"cake is a lie\\\"}\"}"
	}`)

	secret, err := fc.GetSecret(context.Background(), "password")
	assert.NoError(t, err)
	assert.Equal(t, "cake is a lie", secret)
}

func TestGetSecret_withoutSecrets(t *testing.T) {
	fc := newFuncContextFromWorkerConf(t, `{"autoAck": true}`)

	_, err := fc.GetSecret(context.Background(), "password")
	assert.ErrorIs(t, err, ErrSecretNotFound)

	// a context that was not built from the config of an instance has no secrets either
	_, err = (&FunctionContext{}).GetSecret(context.Background(), "password")
	assert.ErrorIs(t, err, ErrSecretNotFound)
}

func TestGetSecret_secretsMapIsNotAnObject(t *testing.T) {
	fc := newFuncContextFromWorkerConf(t, `{"autoAck": true, "secretsMap": "password=cake"}`)

	_, err := fc.GetSecret(context.Background(), "password")
	assert.ErrorContains(t, err, "the secrets map of the function is not a JSON object")
	// it must not look as if the function had no such secret, nor repeat the secrets map
	assert.NotErrorIs(t, err, ErrSecretNotFound)
	assert.NotContains(t, err.Error(), "cake")
}

func TestNewFuncContext_contextsShareTheSecrets(t *testing.T) {
	assert.Same(t, NewFuncContext().secrets, NewFuncContext().secrets)
}

// coldStartHelperEnv marks the subprocess that TestNewFuncContextAndGetSecret_concurrent spawns, so
// the parent does not recurse.
const coldStartHelperEnv = "PF_SECRETS_CONCURRENCY_HELPER"

// NewFuncContext and the package level GetSecret share state that is built on first use, and both
// pull in conf.GetConf, which parses the command line once per process. Only a cold process can
// exercise the very first, concurrent use of that state, so the parent runs this test again as a
// subprocess and asserts that it exits 0 under -race. The child re-enters the test with
// coldStartHelperEnv set and runs the goroutines below.
func TestNewFuncContextAndGetSecret_concurrent(t *testing.T) {
	if os.Getenv(coldStartHelperEnv) == "" {
		// The child must start from this package's directory, as `go test` runs a binary: conf.init
		// changes directory once to reach conf/conf.yaml, so starting from the already-changed
		// directory would change it a second time and not find the config.
		_, thisFile, _, ok := runtime.Caller(0)
		require.True(t, ok, "runtime.Caller must locate the test source file")
		cmd := exec.Command(os.Args[0], "-test.run=^TestNewFuncContextAndGetSecret_concurrent$")
		cmd.Dir = filepath.Dir(thisFile)
		cmd.Env = append(os.Environ(), coldStartHelperEnv+"=1")
		out, err := cmd.CombinedOutput()
		require.NoErrorf(t, err, "cold-start subprocess failed:\n%s", out)
		return
	}

	const goroutines = 20
	var readers sync.WaitGroup
	contextErrs := make([]error, goroutines)
	packageErrs := make([]error, goroutines)
	for i := 0; i < goroutines; i++ {
		readers.Add(1)
		go func(i int) {
			defer readers.Done()
			// both calls must happen on every goroutine.
			_, contextErrs[i] = NewFuncContext().GetSecret(context.Background(), "not-a-secret")
			_, packageErrs[i] = GetSecret(context.Background(), "not-a-secret")
		}(i)
	}
	readers.Wait()

	for i := 0; i < goroutines; i++ {
		require.Error(t, contextErrs[i], "NewFuncContext().GetSecret, goroutine %d", i)
		assert.ErrorIs(t, contextErrs[i], ErrSecretNotFound)
		require.Error(t, packageErrs[i], "package GetSecret, goroutine %d", i)
		assert.ErrorIs(t, packageErrs[i], ErrSecretNotFound)
	}
}

// getProcessSecrets remembers a panic of the first newSecrets and re-panics on every later call, so
// that a recovered panic does not leave the process with secrets that then read as not found.
func TestGetProcessSecrets_repanics(t *testing.T) {
	t.Cleanup(func() {
		processSecretsOnce = sync.Once{}
		processSecrets = nil
		processSecretsPanicked = false
		processSecretsPanic = nil
	})
	processSecretsOnce = sync.Once{}
	processSecrets = nil
	processSecretsPanicked = false
	processSecretsPanic = nil

	require.PanicsWithValue(t, "boom", func() {
		getProcessSecrets(func() *functionSecrets { panic("boom") })
	})

	// the panic is remembered: a later call panics with the same value without calling newSecrets
	called := false
	require.PanicsWithValue(t, "boom", func() {
		getProcessSecrets(func() *functionSecrets {
			called = true
			return &functionSecrets{}
		})
	})
	assert.False(t, called, "the cached panic must be re-raised without calling newSecrets")
}
