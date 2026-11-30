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

//
// This file borrows some of the implementations from
// {@link https://github.com/aws/aws-lambda-go/blob/master/lambda/function_test.go}
//  - TestInvalidFunctions
//

package pf

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"

	"github.com/stretchr/testify/assert"
)

// nolint
func TestInvalidFunctions(t *testing.T) {

	testCases := []struct {
		name     string
		function interface{}
		expected error
	}{
		{
			name:     "nil function",
			expected: errors.New("function is nil"),
			function: nil,
		},
		{
			name:     "function is not a function",
			expected: errors.New("function kind struct is not func"),
			function: struct{}{},
		},
		{
			name:     "function declares too many arguments",
			expected: errors.New("functions may not take more than two arguments, but function takes 3"),
			function: func(n context.Context, x string, y string) error {
				return nil
			},
		},
		{
			name:     "two argument function does not context as first argument",
			expected: errors.New("function takes two arguments, but the first is not Context. got string"),
			function: func(a string, x context.Context) error {
				return nil
			},
		},
		{
			name:     "function returns too many values",
			expected: errors.New("function may not return more than two values"),
			function: func() (error, error, error) {
				return nil, nil, nil
			},
		},
		{
			name:     "function returning two values does not declare error as the second return value",
			expected: errors.New("function returns two values, but the second does not implement error"),
			function: func() (error, string) {
				return nil, "hello"
			},
		},
		{
			name:     "function returning a single value does not implement error",
			expected: errors.New("function returns a single value, but it does not implement error"),
			function: func() string {
				return "hello"
			},
		},
		{
			name:     "no return value should not result in error",
			expected: nil,
			function: func() {
			},
		},
	}
	for i, testCase := range testCases {
		t.Run(fmt.Sprintf("testCase[%d] %s", i, testCase.name), func(t *testing.T) {
			pulsarFunction := newFunction(testCase.function)
			_, err := pulsarFunction.process(context.TODO(), make([]byte, 0))
			assert.Equal(t, testCase.expected, err)
		})
	}
}

type expected struct {
	val []byte
	err error
}

var (
	input = []byte{102, 117, 110, 99, 116, 105, 111, 110}
)

func TestInvokes(t *testing.T) {
	testCases := []struct {
		name     string
		input    []byte
		expected expected
		function interface{}
	}{
		{
			input:    input,
			expected: expected{input, nil},
			function: func(in []byte) ([]byte, error) {
				return input, nil
			},
		},
		{
			input:    input,
			expected: expected{input, nil},
			function: func(in []byte) ([]byte, error) {
				return input, nil
			},
		},
		{
			input:    input,
			expected: expected{input, nil},
			function: func(ctx context.Context, in []byte) ([]byte, error) {
				return input, nil
			},
		},
		{
			input:    input,
			expected: expected{nil, errors.New("bad stuff")},
			function: func() error {
				return errors.New("bad stuff")
			},
		},
		{
			input:    input,
			expected: expected{nil, errors.New("bad stuff")},
			function: func() ([]byte, error) {
				return nil, errors.New("bad stuff")
			},
		},
		{
			input:    input,
			expected: expected{nil, errors.New("bad stuff")},
			function: func(e []byte) ([]byte, error) {
				return nil, errors.New("bad stuff")
			},
		},
		{
			input:    input,
			expected: expected{nil, errors.New("bad stuff")},
			function: func(ctx context.Context, e []byte) ([]byte, error) {
				return nil, errors.New("bad stuff")
			},
		},
	}
	for i, testCase := range testCases {
		t.Run(fmt.Sprintf("testCase[%d] %s", i, testCase.name), func(t *testing.T) {
			pulsarFunction := newFunction(testCase.function)
			response, err := pulsarFunction.process(context.TODO(), testCase.input)
			if testCase.expected.err != nil {
				assert.Equal(t, testCase.expected.err, err)
			} else {
				assert.NoError(t, err)
				assert.Equal(t, testCase.expected.val, response)
			}
		})
	}
}

type customError struct{}

func (*customError) Error() string { return "custom" }

// TestDirectMatchesReflection checks that every signature called without reflection
// returns the same values and errors as the reflection path.
func TestDirectMatchesReflection(t *testing.T) {
	output := []byte("output")
	bad := errors.New("bad stuff")
	var typedNil *customError
	ctxKey := struct{}{}
	ctx := context.WithValue(context.TODO(), ctxKey, "value")
	checkCtx := func(c context.Context) {
		if c.Value(ctxKey) != "value" {
			panic("unexpected context")
		}
	}

	testCases := []struct {
		name     string
		function interface{}
	}{
		{"ctx input output", func(c context.Context, in []byte) ([]byte, error) { checkCtx(c); return in, nil }},
		{"ctx input output error", func(c context.Context, in []byte) ([]byte, error) { checkCtx(c); return in, bad }},
		{"ctx input nil output", func(c context.Context, in []byte) ([]byte, error) { checkCtx(c); return nil, nil }},
		{"ctx input empty output", func(c context.Context, in []byte) ([]byte, error) { checkCtx(c); return []byte{}, nil }},
		{"ctx input typed nil error", func(c context.Context, in []byte) ([]byte, error) { return nil, typedNil }},
		{"ctx input error", func(c context.Context, in []byte) error { checkCtx(c); return bad }},
		{"ctx input nil error", func(c context.Context, in []byte) error { checkCtx(c); return nil }},
		{"ctx input", func(c context.Context, in []byte) { checkCtx(c) }},
		{"ctx output", func(c context.Context) ([]byte, error) { checkCtx(c); return output, nil }},
		{"ctx output error", func(c context.Context) ([]byte, error) { checkCtx(c); return output, bad }},
		{"ctx error", func(c context.Context) error { checkCtx(c); return bad }},
		{"ctx nil error", func(c context.Context) error { checkCtx(c); return nil }},
		{"ctx", func(c context.Context) { checkCtx(c) }},
		{"input output", func(in []byte) ([]byte, error) { return in, nil }},
		{"input output error", func(in []byte) ([]byte, error) { return in, bad }},
		{"input error", func(in []byte) error { return bad }},
		{"input nil error", func(in []byte) error { return nil }},
		{"input", func(in []byte) {}},
		{"output", func() ([]byte, error) { return output, nil }},
		{"output error", func() ([]byte, error) { return nil, bad }},
		{"error", func() error { return bad }},
		{"nil error", func() error { return nil }},
		{"no arguments", func() {}},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			direct := directFunction(testCase.function)
			assert.NotNil(t, direct)

			handlerType := reflect.TypeOf(testCase.function)
			takesContext, err := validateArguments(handlerType)
			assert.NoError(t, err)
			reflected := reflectFunction(reflect.ValueOf(testCase.function), handlerType, takesContext)

			for _, in := range [][]byte{input, {}, nil} {
				directVal, directErr := direct(ctx, in)
				reflectVal, reflectErr := reflected(ctx, in)
				assert.True(t, reflect.DeepEqual(reflectVal, directVal),
					"val mismatch: reflect=%#v direct=%#v", reflectVal, directVal)
				assert.Equal(t, reflectVal == nil, directVal == nil)
				assert.Equal(t, reflectErr, directErr)
				assert.Equal(t, reflectErr == nil, directErr == nil)

				directVal, directErr = newFunction(testCase.function).process(ctx, in)
				reflectVal, reflectErr = pulsarFunction(reflected).process(ctx, in)
				assert.True(t, reflect.DeepEqual(reflectVal, directVal),
					"process val mismatch: reflect=%#v direct=%#v", reflectVal, directVal)
				assert.Equal(t, reflectVal == nil, directVal == nil)
				assert.Equal(t, reflectErr, directErr)
				assert.Equal(t, reflectErr == nil, directErr == nil)
			}
		})
	}
}

func capturePanic(fn func()) (panicked bool, val interface{}) {
	defer func() {
		if r := recover(); r != nil {
			panicked = true
			val = r
		}
	}()
	fn()
	return false, nil
}

func TestDirectTypedNilPanicsLikeReflection(t *testing.T) {
	testCases := []struct {
		name     string
		function interface{}
	}{
		{"ctx input output", (func(context.Context, []byte) ([]byte, error))(nil)},
		{"ctx input error", (func(context.Context, []byte) error)(nil)},
		{"ctx input", (func(context.Context, []byte))(nil)},
		{"ctx output", (func(context.Context) ([]byte, error))(nil)},
		{"ctx error", (func(context.Context) error)(nil)},
		{"ctx", (func(context.Context))(nil)},
		{"input output", (func([]byte) ([]byte, error))(nil)},
		{"input error", (func([]byte) error)(nil)},
		{"input", (func([]byte))(nil)},
		{"output", (func() ([]byte, error))(nil)},
		{"error", (func() error)(nil)},
		{"no arguments", (func())(nil)},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Nil(t, directFunction(tc.function))

			handlerType := reflect.TypeOf(tc.function)
			takesContext, err := validateArguments(handlerType)
			assert.NoError(t, err)
			reflected := pulsarFunction(reflectFunction(reflect.ValueOf(tc.function), handlerType, takesContext))
			wrapped := newFunction(tc.function)

			newPanicked, newPanic := capturePanic(func() { _, _ = wrapped.process(context.TODO(), input) })
			refPanicked, refPanic := capturePanic(func() { _, _ = reflected.process(context.TODO(), input) })

			assert.True(t, newPanicked)
			assert.True(t, refPanicked)
			assert.Equal(t, reflect.TypeOf(refPanic), reflect.TypeOf(newPanic))
			assert.True(t, reflect.DeepEqual(refPanic, newPanic),
				"panic mismatch: reflect=%#v new=%#v", refPanic, newPanic)
		})
	}
}

func TestDirectPanicsLikeReflection(t *testing.T) {
	function := func(c context.Context, in []byte) ([]byte, error) { panic("user panic") }
	handlerType := reflect.TypeOf(function)
	reflected := reflectFunction(reflect.ValueOf(function), handlerType, true)

	assert.PanicsWithValue(t, "user panic", func() { _, _ = directFunction(function)(context.TODO(), input) })
	assert.PanicsWithValue(t, "user panic", func() { _, _ = reflected(context.TODO(), input) })
}

func TestDirectNilContextLikeReflection(t *testing.T) {
	function := func(c context.Context, in []byte) ([]byte, error) { return in, nil }
	reflected := reflectFunction(reflect.ValueOf(function), reflect.TypeOf(function), true)

	//nolint:staticcheck
	assert.Panics(t, func() { _, _ = reflected(nil, input) })
	//nolint:staticcheck
	assert.Panics(t, func() { _, _ = directFunction(function)(nil, input) })
}

type namedHandler func(context.Context, []byte) ([]byte, error)

// TestOtherSignaturesUseReflection checks that signatures without a direct call still work.
func TestOtherSignaturesUseReflection(t *testing.T) {
	assert.Nil(t, directFunction(namedHandler(func(c context.Context, in []byte) ([]byte, error) { return in, nil })))
	assert.Nil(t, directFunction(func(c context.Context, in []byte) ([]byte, *customError) { return in, nil }))

	response, err := newFunction(namedHandler(func(c context.Context, in []byte) ([]byte, error) {
		return in, nil
	})).process(context.TODO(), input)
	assert.NoError(t, err)
	assert.Equal(t, input, response)
}
