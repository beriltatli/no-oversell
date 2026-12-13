// Command readme writes README.md and its plot from results/. It is the
// only way the README changes: TestReadmeMatchesResults fails when the
// committed files differ from what this would write.
package main

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"

	"github.com/beriltatli/no-oversell/bench/readme"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "readme:", err)
		os.Exit(1)
	}
}

func run() error {
	root, err := os.Getwd()
	if err != nil {
		return err
	}
	files, err := readme.Render(root)
	if err != nil {
		return err
	}
	for _, path := range slices.Sorted(func(yield func(string) bool) {
		for p := range files {
			if !yield(p) {
				return
			}
		}
	}) {
		if err := os.MkdirAll(filepath.Dir(filepath.Join(root, path)), 0o755); err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(root, path), files[path], 0o644); err != nil {
			return err
		}
		fmt.Println("wrote", path)
	}
	return nil
}
