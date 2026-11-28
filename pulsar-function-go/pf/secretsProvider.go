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
	"errors"
	"fmt"
	"os"
	"reflect"
	"sync"

	log "github.com/apache/pulsar/pulsar-function-go/logutil"
)

// ErrSecretNotFound is returned by FunctionContext.GetSecret when the function has no secret of
// the given name, or when its secrets provider has none for it.
var ErrSecretNotFound = errors.New("secret not found")

// SecretsProvider resolves a secret that is in the secrets map of the function. Register an
// implementation with RegisterSecretsProvider so that the function worker can select it by name
// through its secretsProviderConfiguratorConfig.
//
// Init is called once, before the first secret is resolved, with the secrets provider config that
// the function worker sent, or nil if it sent none. That config is delivered through the worker's
// instance-conf CLI argument and may be visible in process arguments or Kubernetes pod specs, so
// long-lived credentials should come from an ambient identity or local agent rather than config.
// Init must not call pf.GetSecret, FunctionContext.GetSecret, or RegisterSecretsProvider
// (reentrancy may deadlock). If Init fails, every later GetSecret returns its error.
//
// ProvideSecret may be called concurrently. pathToSecret is what the secrets map holds for
// secretName: the string itself, the JSON text of a value that is not a string, or "" for null.
// What it means is up to the provider. Return an error that wraps ErrSecretNotFound when the
// provider has no such secret.
//
// Errors returned by Init and ProvideSecret propagate to function callers and logs, so they must
// not contain secret values.
type SecretsProvider interface {
	Init(ctx context.Context, config map[string]string) error
	ProvideSecret(ctx context.Context, secretName string, pathToSecret string) (string, error)
}

// clearTextSecretsProvider treats the value in the secrets map as the secret itself.
type clearTextSecretsProvider struct{}

func (clearTextSecretsProvider) Init(context.Context, map[string]string) error {
	return nil
}

func (clearTextSecretsProvider) ProvideSecret(_ context.Context, _, pathToSecret string) (string, error) {
	return pathToSecret, nil
}

// environmentBasedSecretsProvider reads the secret from the environment variable named after it.
// That is where the Kubernetes runtime puts the secrets of a function.
type environmentBasedSecretsProvider struct{}

func (environmentBasedSecretsProvider) Init(context.Context, map[string]string) error {
	return nil
}

func (environmentBasedSecretsProvider) ProvideSecret(_ context.Context, secretName, _ string) (string, error) {
	secret, ok := os.LookupEnv(secretName)
	if !ok {
		return "", ErrSecretNotFound
	}
	return secret, nil
}

var (
	secretsProvidersMu sync.RWMutex
	// secretsProviders holds the factory of every secrets provider by the class name the function
	// worker selects it with. The Java and Python names of the built-in providers are there too,
	// because a worker with a custom SecretsProviderConfigurator can send every runtime the same
	// class name.
	secretsProviders = map[string]func() SecretsProvider{
		"":                         newClearTextSecretsProvider,
		"ClearTextSecretsProvider": newClearTextSecretsProvider,
		"secretsprovider.ClearTextSecretsProvider":                                    newClearTextSecretsProvider,
		"org.apache.pulsar.functions.secretsprovider.ClearTextSecretsProvider":        newClearTextSecretsProvider,
		"EnvironmentBasedSecretsProvider":                                             newEnvironmentBasedSecretsProvider,
		"secretsprovider.EnvironmentBasedSecretsProvider":                             newEnvironmentBasedSecretsProvider,
		"org.apache.pulsar.functions.secretsprovider.EnvironmentBasedSecretsProvider": newEnvironmentBasedSecretsProvider,
	}
)

func newClearTextSecretsProvider() SecretsProvider { return clearTextSecretsProvider{} }

func newEnvironmentBasedSecretsProvider() SecretsProvider { return environmentBasedSecretsProvider{} }

// RegisterSecretsProvider makes a secrets provider available under className, the name that the
// function worker sends as the secrets provider class name of the function. newProvider is called
// once per process, before the first secret is read. Call it from an init function or before
// pf.Start.
//
// It panics if className is empty or already registered, including the names of the built-in
// ClearTextSecretsProvider and EnvironmentBasedSecretsProvider, or if newProvider is nil.
func RegisterSecretsProvider(className string, newProvider func() SecretsProvider) {
	if className == "" {
		panic("pf: RegisterSecretsProvider with an empty class name")
	}
	if newProvider == nil {
		panic(fmt.Sprintf("pf: RegisterSecretsProvider of %q with a nil factory", className))
	}
	secretsProvidersMu.Lock()
	defer secretsProvidersMu.Unlock()
	if _, dup := secretsProviders[className]; dup {
		panic(fmt.Sprintf("pf: RegisterSecretsProvider called twice for %q", className))
	}
	secretsProviders[className] = newProvider
}

// newSecretsProvider returns the secrets provider that the function worker selected.
//
// The instance is compiled into the function binary, so it has to work with any worker. A worker
// that predates secrets support in Go sends no class name, and a worker with a custom
// SecretsProviderConfigurator can send the name of a Java or Python class. Any name that is not
// registered therefore falls back to clear text, with a warning, instead of stopping the function.
func newSecretsProvider(className string) SecretsProvider {
	secretsProvidersMu.RLock()
	newProvider, ok := secretsProviders[className]
	secretsProvidersMu.RUnlock()
	if !ok {
		log.Warnf("unknown secrets provider %q, falling back to ClearTextSecretsProvider", className)
		return clearTextSecretsProvider{}
	}
	return newProvider()
}

// parseSecretsProviderConfig parses the secrets provider config that the function worker sent, a
// JSON object of strings, or "" for none, which gives a nil map. The errors do not repeat the
// config, which can hold credentials.
func parseSecretsProviderConfig(config string) (map[string]string, error) {
	if config == "" {
		return nil, nil
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal([]byte(config), &raw); err != nil {
		return nil, errors.New("the secrets provider config is not a JSON object")
	}
	if raw == nil {
		return nil, nil
	}
	parsed := make(map[string]string, len(raw))
	for key, value := range raw {
		var s string
		if err := json.Unmarshal(value, &s); err != nil {
			return nil, fmt.Errorf("the value of %q in the secrets provider config is not a string", key)
		}
		parsed[key] = s
	}
	return parsed, nil
}

// functionSecrets reads the secrets of a function through the secrets provider that the function
// worker selected. Nothing is parsed, and no provider is created, before the first secret is read,
// so a function that reads none is not affected.
type functionSecrets struct {
	className  string // secrets provider the function worker selected, "" for none
	config     string // config of the secrets provider, a JSON object, or ""
	secretsMap string // the secrets map of the function, a JSON object, or ""

	once     sync.Once
	provider SecretsProvider
	secrets  map[string]json.RawMessage
	err      error
}

func newFunctionSecrets(instanceConf *instanceConf) *functionSecrets {
	return &functionSecrets{
		className:  instanceConf.secretsProviderClassName,
		config:     instanceConf.secretsProviderConfig,
		secretsMap: instanceConf.funcDetails.GetSecretsMap(),
	}
}

func isNilSecretsProvider(provider SecretsProvider) bool {
	if provider == nil {
		return true
	}
	v := reflect.ValueOf(provider)
	switch v.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return v.IsNil()
	default:
		return false
	}
}

func initSecretsProvider(ctx context.Context, className string, config map[string]string) (provider SecretsProvider, err error) {
	defer func() {
		if r := recover(); r != nil {
			provider = nil
			err = fmt.Errorf("failed to initialize secrets provider %q: panic: %v", className, r)
		}
	}()
	provider = newSecretsProvider(className)
	if isNilSecretsProvider(provider) {
		return nil, fmt.Errorf("failed to initialize secrets provider %q: factory returned nil", className)
	}
	if err := provider.Init(ctx, config); err != nil {
		return nil, fmt.Errorf("failed to initialize secrets provider %q: %w", className, err)
	}
	return provider, nil
}

// load parses the secrets map and the config, then creates and initializes the provider. It runs
// once, through s.once, and its error is kept for every later call.
func (s *functionSecrets) load(ctx context.Context) {
	if s.secretsMap != "" {
		if err := json.Unmarshal([]byte(s.secretsMap), &s.secrets); err != nil {
			// The error does not repeat the secrets map: under the clear text provider it is
			// the secrets.
			s.err = errors.New("the secrets map of the function is not a JSON object")
			return
		}
	}
	config, err := parseSecretsProviderConfig(s.config)
	if err != nil {
		s.err = err
		return
	}
	initCtx := context.Background()
	if ctx != nil {
		initCtx = context.WithoutCancel(ctx)
	}
	provider, err := initSecretsProvider(initCtx, s.className, config)
	if err != nil {
		s.err = err
		return
	}
	s.provider = provider
}

func (s *functionSecrets) get(ctx context.Context, secretName string) (string, error) {
	if s == nil {
		return "", ErrSecretNotFound
	}
	s.once.Do(func() {
		s.load(ctx)
	})
	if s.err != nil {
		return "", s.err
	}
	value, ok := s.secrets[secretName]
	if !ok {
		return "", ErrSecretNotFound
	}
	var pathToSecret string
	if err := json.Unmarshal(value, &pathToSecret); err != nil {
		// not a string: the provider gets the JSON text, which keeps a number as it was written
		pathToSecret = string(value)
	}
	return s.provider.ProvideSecret(ctx, secretName, pathToSecret)
}
