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
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	cfg "github.com/apache/pulsar/pulsar-function-go/conf"
	log "github.com/apache/pulsar/pulsar-function-go/logutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var testProviderSeq atomic.Uint64

func uniqueProviderClassName(t *testing.T) string {
	t.Helper()
	return fmt.Sprintf("com.example.%s.%d", t.Name(), testProviderSeq.Add(1))
}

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
	// the config of the secrets provider is carried over with the class name
	assert.Equal(t, `{"address":"http://vault:8200"}`, fc.secrets.config)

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
				// a config is passed with every provider; the built-in ones must accept and ignore it
				SecretsProviderConfig: "{\"ignored\":\"by the built-in providers\"}",
				SecretsMap:            `{"PF_TEST_SECRET": "clear"}`,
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

// providedSecret is one ProvideSecret call: the secret name the function asked for and the value
// the secrets map held for it.
type providedSecret struct {
	name         string
	pathToSecret string
}

// recordingSecretsProvider is a SecretsProvider that records how the instance drove it, so the
// tests can check the factory, the Init config and the resolved secrets.
//
// It is safe to use from several goroutines, because ProvideSecret may be called concurrently.
type recordingSecretsProvider struct {
	mu          sync.Mutex
	initConfigs []map[string]string
	initFn      func(ctx context.Context, config map[string]string) error
	initErr     error
	provided    []providedSecret
	provideFn   func(ctx context.Context, secretName, pathToSecret string) (string, error)
}

func (p *recordingSecretsProvider) Init(ctx context.Context, config map[string]string) error {
	p.mu.Lock()
	p.initConfigs = append(p.initConfigs, config)
	initFn := p.initFn
	initErr := p.initErr
	p.mu.Unlock()
	if initFn != nil {
		return initFn(ctx, config)
	}
	return initErr
}

func (p *recordingSecretsProvider) ProvideSecret(ctx context.Context, secretName, pathToSecret string) (string, error) {
	p.mu.Lock()
	p.provided = append(p.provided, providedSecret{name: secretName, pathToSecret: pathToSecret})
	provideFn := p.provideFn
	p.mu.Unlock()
	if provideFn == nil {
		return pathToSecret, nil
	}
	return provideFn(ctx, secretName, pathToSecret)
}

func (p *recordingSecretsProvider) counts() (initCalls, provideCalls int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.initConfigs), len(p.provided)
}

func (p *recordingSecretsProvider) firstInitConfig() map[string]string {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.initConfigs) == 0 {
		return nil
	}
	return p.initConfigs[0]
}

// workerConfWithOneSecret is the -instance-conf JSON a worker sends for a function that has one
// secret, uses className as its secrets provider and passes config to it.
func workerConfWithOneSecret(className, config string) string {
	return fmt.Sprintf(`{
		"autoAck": true,
		"secretsProviderClassName": %q,
		"secretsProviderConfig": %q,
		"secretsMap": "{\"password\": \"path/to/password\"}"
	}`, className, config)
}

// A provider registered with RegisterSecretsProvider must be selected by the class name the worker
// sends, be created once, be initialized once with the parsed config map, and receive each secret
// name together with the value the secrets map holds for it.
func TestGetSecret_customRegisteredProvider(t *testing.T) {
	className := uniqueProviderClassName(t)
	provider := &recordingSecretsProvider{
		provideFn: func(_ context.Context, secretName, pathToSecret string) (string, error) {
			return "resolved:" + secretName + "@" + pathToSecret, nil
		},
	}
	factoryCalls := 0
	RegisterSecretsProvider(className, func() SecretsProvider {
		factoryCalls++
		return provider
	})

	fc := newFuncContextFromWorkerConf(t, workerConfWithOneSecret(className,
		`{"address":"http://vault:8200","token":"s3cr3t"}`))

	secret, err := fc.GetSecret(context.Background(), "password")
	require.NoError(t, err)
	assert.Equal(t, "resolved:password@path/to/password", secret)

	// the factory was invoked once and Init got the parsed config exactly once
	assert.Equal(t, 1, factoryCalls)
	initCalls, provideCalls := provider.counts()
	assert.Equal(t, 1, initCalls)
	assert.Equal(t, 1, provideCalls)
	assert.Equal(t, map[string]string{"address": "http://vault:8200", "token": "s3cr3t"},
		provider.firstInitConfig())

	// a later read neither creates nor initializes the provider again
	secret, err = fc.GetSecret(context.Background(), "password")
	require.NoError(t, err)
	assert.Equal(t, "resolved:password@path/to/password", secret)
	initCalls, provideCalls = provider.counts()
	assert.Equal(t, 1, initCalls)
	assert.Equal(t, 1, factoryCalls)
	assert.Equal(t, 2, provideCalls)
}

// The clear text reference guard is for the clear text provider only: a registered provider gets
// the JSON text of an object or array as its pathToSecret, because a reference is what it resolves.
func TestGetSecret_customProviderGetsReferences(t *testing.T) {
	className := uniqueProviderClassName(t)
	provider := &recordingSecretsProvider{
		provideFn: func(_ context.Context, _, pathToSecret string) (string, error) {
			return "resolved:" + pathToSecret, nil
		},
	}
	RegisterSecretsProvider(className, func() SecretsProvider { return provider })

	fc := newFuncContextFromWorkerConf(t, fmt.Sprintf(`{
		"autoAck": true,
		"secretsProviderClassName": %q,
		"secretsMap": "{\"object\": {\"path\":\"db\"}, \"array\": [\"a\",\"b\"]}"
	}`, className))

	for secretName, expected := range map[string]string{
		"object": `resolved:{"path":"db"}`,
		"array":  `resolved:["a","b"]`,
	} {
		secret, err := fc.GetSecret(context.Background(), secretName)
		require.NoError(t, err, secretName)
		assert.Equal(t, expected, secret, secretName)
	}
	initCalls, provideCalls := provider.counts()
	assert.Equal(t, 1, initCalls)
	assert.Equal(t, 2, provideCalls)
}

// An unknown class name is reported as such even when its config is malformed: the registry is
// consulted before the config, and the error is cached like every other provider error.
func TestGetSecret_unknownProviderWithBadConfig(t *testing.T) {
	fc := newFuncContextFromWorkerConf(t, workerConfWithOneSecret(uniqueProviderClassName(t), "{not json"))

	_, err := fc.GetSecret(context.Background(), "password")
	assert.True(t, errors.Is(err, ErrUnsupportedSecretsProvider), "got %v", err)
	assert.NotErrorIs(t, err, ErrSecretNotFound)
	assert.NotContains(t, err.Error(), "not a JSON object")

	_, errAgain := fc.GetSecret(context.Background(), "password")
	assert.ErrorIs(t, errAgain, ErrUnsupportedSecretsProvider)
	assert.Equal(t, err.Error(), errAgain.Error())
}

// RegisterSecretsProvider must refuse the names that would make the registry ambiguous or leave it
// without a factory, instead of silently ignoring the call.
func TestRegisterSecretsProvider_panics(t *testing.T) {
	t.Run("empty class name", func(t *testing.T) {
		assert.PanicsWithValue(t, "pf: RegisterSecretsProvider with an empty class name", func() {
			RegisterSecretsProvider("", func() SecretsProvider { return clearTextSecretsProvider{} })
		})
	})
	t.Run("nil factory", func(t *testing.T) {
		className := uniqueProviderClassName(t)
		assert.PanicsWithValue(t,
			fmt.Sprintf("pf: RegisterSecretsProvider of %q with a nil factory", className), func() {
				RegisterSecretsProvider(className, nil)
			})
	})
	t.Run("built-in class name", func(t *testing.T) {
		assert.Panics(t, func() {
			RegisterSecretsProvider("ClearTextSecretsProvider",
				func() SecretsProvider { return clearTextSecretsProvider{} })
		})
	})
	t.Run("duplicate registration", func(t *testing.T) {
		className := uniqueProviderClassName(t)
		RegisterSecretsProvider(className, func() SecretsProvider { return clearTextSecretsProvider{} })
		assert.PanicsWithValue(t, fmt.Sprintf("pf: RegisterSecretsProvider called twice for %q", className),
			func() {
				RegisterSecretsProvider(className, func() SecretsProvider { return clearTextSecretsProvider{} })
			})
	})
}

func TestParseSecretsProviderConfig(t *testing.T) {
	t.Run("empty is no config", func(t *testing.T) {
		config, err := parseSecretsProviderConfig("")
		require.NoError(t, err)
		assert.Nil(t, config)
	})
	t.Run("null is no config", func(t *testing.T) {
		config, err := parseSecretsProviderConfig("null")
		require.NoError(t, err)
		assert.Nil(t, config)
	})
	t.Run("empty object", func(t *testing.T) {
		config, err := parseSecretsProviderConfig("{}")
		require.NoError(t, err)
		assert.NotNil(t, config)
		assert.Empty(t, config)
	})
	t.Run("object of strings", func(t *testing.T) {
		config, err := parseSecretsProviderConfig(`{"address":"http://vault","token":"s3cr3t"}`)
		require.NoError(t, err)
		assert.Equal(t, map[string]string{"address": "http://vault", "token": "s3cr3t"}, config)
	})
	t.Run("not a json object", func(t *testing.T) {
		for _, config := range []string{"not json", "[1,2]", "42"} {
			_, err := parseSecretsProviderConfig(config)
			require.Error(t, err, config)
			assert.EqualError(t, err, "the secrets provider config is not a JSON object", config)
		}
	})
	t.Run("value that is not a string", func(t *testing.T) {
		_, err := parseSecretsProviderConfig(`{"port":5432}`)
		require.Error(t, err)
		assert.EqualError(t, err, `the value of "port" in the secrets provider config is not a string`)
		// the error must not repeat the config, which can hold credentials
		assert.NotContains(t, err.Error(), "5432")
	})
}

// A config the instance cannot parse must fail the read, and the failure must not look as if the
// function had no such secret.
func TestGetSecret_configErrors(t *testing.T) {
	t.Run("invalid json", func(t *testing.T) {
		fc := newFuncContextFromWorkerConf(t, `{"autoAck":true,`+
			`"secretsProviderClassName":"ClearTextSecretsProvider",`+
			`"secretsProviderConfig":"{not json",`+
			`"secretsMap":"{\"password\":\"x\"}"}`)

		_, err := fc.GetSecret(context.Background(), "password")
		assert.ErrorContains(t, err, "the secrets provider config is not a JSON object")
		assert.NotErrorIs(t, err, ErrSecretNotFound)
	})
	t.Run("value that is not a string", func(t *testing.T) {
		fc := newFuncContextFromWorkerConf(t, `{"autoAck":true,`+
			`"secretsProviderClassName":"ClearTextSecretsProvider",`+
			`"secretsProviderConfig":"{\"port\":5432}",`+
			`"secretsMap":"{\"password\":\"x\"}"}`)

		_, err := fc.GetSecret(context.Background(), "password")
		assert.ErrorContains(t, err, `the value of "port" in the secrets provider config is not a string`)
		assert.NotErrorIs(t, err, ErrSecretNotFound)
	})
}

// Whatever the worker sent as the config must reach Init as a map, once: nil for none or null, an
// empty map for "{}", and the parsed keys and values otherwise.
func TestGetSecret_configReachesInit(t *testing.T) {
	testCases := []struct {
		name     string
		config   string
		expected map[string]string
	}{
		{"none", "", nil},
		{"null", "null", nil},
		{"empty object", "{}", map[string]string{}},
		{"object", `{"address":"http://vault"}`, map[string]string{"address": "http://vault"}},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			className := uniqueProviderClassName(t)
			provider := &recordingSecretsProvider{}
			RegisterSecretsProvider(className, func() SecretsProvider { return provider })

			fc := newFuncContextFromWorkerConf(t, workerConfWithOneSecret(className, testCase.config))
			_, err := fc.GetSecret(context.Background(), "password")
			require.NoError(t, err)

			initCalls, _ := provider.counts()
			require.Equal(t, 1, initCalls)
			assert.Equal(t, testCase.expected, provider.firstInitConfig())
		})
	}
}

// An Init error must be returned by the read that first resolved the provider and by every later
// read, without creating the provider or calling Init again.
func TestGetSecret_initErrorIsCached(t *testing.T) {
	className := uniqueProviderClassName(t)
	provider := &recordingSecretsProvider{initErr: errors.New("vault unreachable")}
	factoryCalls := 0
	RegisterSecretsProvider(className, func() SecretsProvider {
		factoryCalls++
		return provider
	})

	fc := newFuncContextFromWorkerConf(t, workerConfWithOneSecret(className, ""))

	_, err := fc.GetSecret(context.Background(), "password")
	require.Error(t, err)
	assert.ErrorContains(t, err, "failed to initialize secrets provider")
	assert.ErrorContains(t, err, "vault unreachable")
	assert.NotErrorIs(t, err, ErrSecretNotFound)

	_, errAgain := fc.GetSecret(context.Background(), "password")
	require.Error(t, errAgain)
	assert.Equal(t, err.Error(), errAgain.Error())

	initCalls, provideCalls := provider.counts()
	assert.Equal(t, 1, initCalls)
	assert.Equal(t, 0, provideCalls)
	assert.Equal(t, 1, factoryCalls)
}

// A panic in the factory must become a cached init error and never leave a lock held or deadlock
// subsequent GetSecret calls.
func TestGetSecret_factoryPanicReturnsCachedError(t *testing.T) {
	className := uniqueProviderClassName(t)
	var factoryCalls atomic.Int32
	RegisterSecretsProvider(className, func() SecretsProvider {
		factoryCalls.Add(1)
		panic("factory boom")
	})

	fc := newFuncContextFromWorkerConf(t, workerConfWithOneSecret(className, ""))

	_, err := fc.GetSecret(context.Background(), "password")
	require.Error(t, err)
	assert.ErrorContains(t, err, "failed to initialize secrets provider")
	assert.ErrorContains(t, err, "factory boom")
	assert.NotErrorIs(t, err, ErrSecretNotFound)

	// subsequent calls return the same cached error without deadlocking or re-invoking the factory
	_, errAgain := fc.GetSecret(context.Background(), "password")
	require.Error(t, errAgain)
	assert.Equal(t, err.Error(), errAgain.Error())
	assert.Equal(t, int32(1), factoryCalls.Load())
}

// A panic in Init must become a cached init error and never leave a lock held or deadlock
// subsequent GetSecret calls.
func TestGetSecret_initPanicReturnsCachedError(t *testing.T) {
	className := uniqueProviderClassName(t)
	provider := &recordingSecretsProvider{
		initFn: func(context.Context, map[string]string) error {
			panic("init boom")
		},
	}
	var factoryCalls atomic.Int32
	RegisterSecretsProvider(className, func() SecretsProvider {
		factoryCalls.Add(1)
		return provider
	})

	fc := newFuncContextFromWorkerConf(t, workerConfWithOneSecret(className, ""))

	_, err := fc.GetSecret(context.Background(), "password")
	require.Error(t, err)
	assert.ErrorContains(t, err, "failed to initialize secrets provider")
	assert.ErrorContains(t, err, "init boom")
	assert.NotErrorIs(t, err, ErrSecretNotFound)

	_, errAgain := fc.GetSecret(context.Background(), "password")
	require.Error(t, errAgain)
	assert.Equal(t, err.Error(), errAgain.Error())

	initCalls, provideCalls := provider.counts()
	assert.Equal(t, 1, initCalls)
	assert.Equal(t, 0, provideCalls)
	assert.Equal(t, int32(1), factoryCalls.Load())
}

// A factory that returns nil or a typed-nil provider must produce a cached init error instead of
// panicking when Init or ProvideSecret is called.
func TestGetSecret_nilFactoryResultReturnsCachedError(t *testing.T) {
	testCases := []struct {
		name    string
		factory func() SecretsProvider
	}{
		{"untyped nil", func() SecretsProvider { return nil }},
		{"typed nil", func() SecretsProvider { var p *recordingSecretsProvider; return p }},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			className := uniqueProviderClassName(t)
			var factoryCalls atomic.Int32
			RegisterSecretsProvider(className, func() SecretsProvider {
				factoryCalls.Add(1)
				return testCase.factory()
			})

			fc := newFuncContextFromWorkerConf(t, workerConfWithOneSecret(className, ""))

			_, err := fc.GetSecret(context.Background(), "password")
			require.Error(t, err)
			assert.ErrorContains(t, err, "factory returned nil")
			assert.NotErrorIs(t, err, ErrSecretNotFound)

			_, errAgain := fc.GetSecret(context.Background(), "password")
			require.Error(t, errAgain)
			assert.Equal(t, err.Error(), errAgain.Error())
			assert.Equal(t, int32(1), factoryCalls.Load())
		})
	}
}

// A canceled context on the first GetSecret call must not poison one-time Init for subsequent
// callers.
func TestGetSecret_canceledFirstCallerDoesNotPoisonInit(t *testing.T) {
	className := uniqueProviderClassName(t)
	provider := &recordingSecretsProvider{
		initFn: func(ctx context.Context, _ map[string]string) error {
			return ctx.Err()
		},
		provideFn: func(ctx context.Context, _, pathToSecret string) (string, error) {
			if err := ctx.Err(); err != nil {
				return "", err
			}
			return "ok:" + pathToSecret, nil
		},
	}
	RegisterSecretsProvider(className, func() SecretsProvider { return provider })

	fc := newFuncContextFromWorkerConf(t, workerConfWithOneSecret(className, ""))

	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()

	// first caller fails in ProvideSecret due to its own canceled ctx, not in Init
	_, err := fc.GetSecret(canceledCtx, "password")
	assert.ErrorIs(t, err, context.Canceled)

	// a subsequent caller with a live context succeeds because Init was not poisoned
	secret, err := fc.GetSecret(context.Background(), "password")
	require.NoError(t, err)
	assert.Equal(t, "ok:path/to/password", secret)

	initCalls, provideCalls := provider.counts()
	assert.Equal(t, 1, initCalls)
	assert.Equal(t, 2, provideCalls)
}

// Concurrent GetSecret calls during a slow first-load Init must initialize the provider exactly
// once and resolve secrets without races or deadlocks.
func TestGetSecret_concurrentFirstLoad(t *testing.T) {
	className := uniqueProviderClassName(t)
	initStarted := make(chan struct{})
	releaseInit := make(chan struct{})
	var factoryCalls atomic.Int32

	provider := &recordingSecretsProvider{
		initFn: func(context.Context, map[string]string) error {
			close(initStarted)
			<-releaseInit
			return nil
		},
		provideFn: func(_ context.Context, secretName, pathToSecret string) (string, error) {
			return secretName + "=" + pathToSecret, nil
		},
	}
	RegisterSecretsProvider(className, func() SecretsProvider {
		factoryCalls.Add(1)
		return provider
	})

	fc := newFuncContextFromWorkerConf(t, workerConfWithOneSecret(className, `{"addr":"http://vault"}`))

	const callers = 20
	var wg sync.WaitGroup
	wg.Add(callers)
	for i := 0; i < callers; i++ {
		go func() {
			defer wg.Done()
			secret, err := fc.GetSecret(context.Background(), "password")
			assert.NoError(t, err)
			assert.Equal(t, "password=path/to/password", secret)
		}()
	}

	<-initStarted
	close(releaseInit)
	wg.Wait()

	assert.Equal(t, int32(1), factoryCalls.Load())
	initCalls, provideCalls := provider.counts()
	assert.Equal(t, 1, initCalls)
	assert.Equal(t, callers, provideCalls)
}

// The package level GetSecret reads through the secrets instance that the process shares, so the
// provider config of the worker reaches it too.
func TestGetSecret_packageLevelUsesTheSecretsOfTheProcess(t *testing.T) {
	className := uniqueProviderClassName(t)
	provider := &recordingSecretsProvider{
		provideFn: func(_ context.Context, _, pathToSecret string) (string, error) {
			return "process:" + pathToSecret, nil
		},
	}
	RegisterSecretsProvider(className, func() SecretsProvider { return provider })

	// let the one-time sharing run first, then seed the process secrets with a context whose worker
	// config selected this provider
	NewFuncContext()
	previous := processSecrets
	t.Cleanup(func() { processSecrets = previous })
	processSecrets = newFunctionSecrets(newInstanceConfWithConf(&cfg.Conf{
		AutoACK:                  true,
		SecretsProviderClassName: className,
		SecretsMap:               `{"password":"process-path"}`,
	}))

	secret, err := GetSecret(context.Background(), "password")
	require.NoError(t, err)
	assert.Equal(t, "process:process-path", secret)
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
