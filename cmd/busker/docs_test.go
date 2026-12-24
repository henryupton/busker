package main

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/henryupton/busker/internal/compile"
	"github.com/henryupton/busker/internal/config"
)

const root = "../../"

var (
	block   = regexp.MustCompile("(?ms)^```([a-z]+)\n(.*?)^```$")
	comment = regexp.MustCompile(`^(?://|#) ([A-Za-z0-9_./-]+\.(?:go|yml))\n`)
	link    = regexp.MustCompile(`\]\(([^)#\s]*)(?:#([^)\s]+))?\)`)
	heading = regexp.MustCompile(`(?m)^#+ (.+)$`)
)

func pages(t *testing.T) map[string]string {
	t.Helper()
	files, err := filepath.Glob(root + "docs/*.md")
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]string{}
	for _, f := range append(files, root+"README.md") {
		out[f] = read(t, f)
	}
	return out
}

func read(t *testing.T, path string) string {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

func check(t *testing.T, name, dir string) {
	t.Helper()
	d, errs := config.Load(dir)
	if len(errs) == 0 {
		_, errs = compile.Compile(d)
	}
	for _, err := range errs {
		t.Errorf("%s: %v", name, err)
	}
}

func TestExample(t *testing.T) { check(t, "examples/basic", root+"examples/basic") }

// A page's YAML blocks, each starting with its filename, have to make a working broker. The
// README opens with a file from examples/basic, which is checked against that file instead.
func TestYAMLInPages(t *testing.T) {
	for page, want := range map[string]int{"README.md": 4, "docs/language.md": 4, "docs/pubsub.md": 3, "docs/msk.md": 1} {
		dir := t.TempDir()
		n := 0
		for _, b := range block.FindAllStringSubmatch(read(t, root+page), -1) {
			name := comment.FindStringSubmatch(b[2])
			if b[1] != "yaml" || name == nil {
				continue
			}
			body := strings.TrimPrefix(b[2], name[0])
			if raw, err := os.ReadFile(root + "examples/basic/" + name[1]); page == "README.md" && err == nil && name[1] == "subscriptions/crm-payment-failed.yml" {
				if !contains(string(raw), body) {
					t.Errorf("%s: %s doesn't match examples/basic", page, name[1])
				}
				continue
			}
			path := filepath.Join(dir, name[1])
			if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
				t.Fatal(err)
			}
			n++
		}
		if n != want {
			t.Errorf("%s: found %d files, want %d", page, n, want)
		}
		check(t, page, dir)
	}
}

// Code that starts with a path in this repository has to match that file.
func TestCodeInPages(t *testing.T) {
	n := 0
	for page, text := range pages(t) {
		for _, b := range block.FindAllStringSubmatch(text, -1) {
			name := comment.FindStringSubmatch(b[2])
			if name == nil || b[1] == "yaml" && !strings.HasPrefix(name[1], "examples/") {
				continue
			}
			n++
			if !contains(read(t, root+name[1]), strings.TrimPrefix(b[2], name[0])) {
				t.Errorf("%s: a block doesn't match %s", page, name[1])
			}
		}
	}
	if n < 5 {
		t.Errorf("only found %d blocks to compare", n)
	}
}

// contains ignores indentation, because pages quote code from inside functions.
func contains(file, quoted string) bool {
	flat := func(s string) string {
		lines := strings.Split(strings.TrimSpace(s), "\n")
		for i := range lines {
			lines[i] = strings.TrimSpace(lines[i])
		}
		return "\n" + strings.Join(lines, "\n") + "\n" // so that only whole lines match
	}
	return strings.Contains(flat(file), flat(quoted))
}

func TestLinksInPages(t *testing.T) {
	for page, text := range pages(t) {
		for _, l := range link.FindAllStringSubmatch(block.ReplaceAllString(text, ""), -1) {
			if strings.Contains(l[1], "://") {
				continue
			}
			target := page
			if l[1] != "" {
				target = filepath.Join(filepath.Dir(page), l[1])
			}
			if _, err := os.Stat(target); err != nil {
				t.Errorf("%s: link to %s: %v", page, l[1], err)
				continue
			}
			if l[2] != "" && !anchors(read(t, target))[l[2]] {
				t.Errorf("%s: %s has no heading #%s", page, l[1], l[2])
			}
		}
	}
}

// anchors lists the names GitHub gives a page's headings.
func anchors(text string) map[string]bool {
	out := map[string]bool{}
	for _, h := range heading.FindAllStringSubmatch(text, -1) {
		name := regexp.MustCompile(`[^a-z0-9 _-]`).ReplaceAllString(strings.ToLower(h[1]), "")
		out[strings.ReplaceAll(name, " ", "-")] = true
	}
	return out
}
