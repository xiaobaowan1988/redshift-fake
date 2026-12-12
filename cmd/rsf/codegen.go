package main

import "github.com/xiaobaowan1988/redshift-fake/internal/exec"

// newCodegen returns the native code generator, or nil when unavailable.
func newCodegen(dir string) exec.CodegenRunner { return nil }
