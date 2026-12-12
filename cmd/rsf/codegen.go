package main

import (
	"path/filepath"

	"github.com/xiaobaowan1988/redshift-fake/internal/codegen"
	"github.com/xiaobaowan1988/redshift-fake/internal/exec"
)

// newCodegen returns the native code generator, or nil when no C compiler
// is available. Compiled kernels are cached under dir.
func newCodegen(dir string) exec.CodegenRunner {
	if c := codegen.New(filepath.Join(dir, "rsf-codegen")); c != nil {
		return c
	}
	return nil
}
