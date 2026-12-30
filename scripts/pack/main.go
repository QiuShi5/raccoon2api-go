// Command pack builds release binaries and archives into dist/.
// Run from the repository root: go run ./scripts/pack
package main

import (
	"archive/tar"
	"archive/zip"
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"sort"
	"strings"
)

type target struct {
	goos, goarch string
	outName      string
	archive      string
	archiveKind  string // tar.gz | zip
}

var targets = []target{
	{goos: "linux", goarch: "amd64", outName: "raccoon2api-go-linux-amd64", archive: "raccoon2api-go-linux-amd64.tar.gz", archiveKind: "tar.gz"},
	{goos: "linux", goarch: "arm64", outName: "raccoon2api-go-linux-arm64", archive: "raccoon2api-go-linux-arm64.tar.gz", archiveKind: "tar.gz"},
	{goos: "windows", goarch: "amd64", outName: "raccoon2api-go-windows-amd64.exe", archive: "raccoon2api-go-windows-amd64.zip", archiveKind: "zip"},
}

var licenseFiles = []string{"LICENSE.hub", "LICENSE.jet", "LICENSE.reference"}

func main() {
	must(os.MkdirAll("dist", 0755))
	for _, t := range targets {
		must(build(t))
		switch t.archiveKind {
		case "tar.gz":
			must(packLinuxTar(t))
		case "zip":
			must(packWindowsZip(t))
		}
	}
	must(packSource())
	must(writeChecksums())
	fmt.Println("Release packages written to dist/")
}

func build(t target) error {
	out := filepath.Join("dist", t.outName)
	cmd := exec.Command("go", "build", "-trimpath", "-ldflags=-s -w", "-o", out, "./cmd/raccoon2api-go")
	cmd.Env = append(os.Environ(), "CGO_ENABLED=0", "GOOS="+t.goos, "GOARCH="+t.goarch)
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	return cmd.Run()
}

func entry(name string, data []byte, mode fs.FileMode) tar.Header {
	return tar.Header{Name: name, Mode: int64(mode), Size: int64(len(data))}
}

func writeTarGz(dest string, files map[string][]byte, execFiles map[string]bool) error {
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)
	names := make([]string, 0, len(files))
	for k := range files {
		names = append(names, k)
	}
	sort.Strings(names)
	for _, name := range names {
		data := files[name]
		if strings.HasSuffix(name, ".sh") {
			data = bytes.ReplaceAll(data, []byte("\r\n"), []byte("\n"))
		}
		mode := fs.FileMode(0644)
		if execFiles[name] {
			mode = 0755
		}
		h := entry(name, data, mode)
		if err := tw.WriteHeader(&h); err != nil {
			return err
		}
		if _, err := tw.Write(data); err != nil {
			return err
		}
	}
	if err := tw.Close(); err != nil {
		return err
	}
	if err := gz.Close(); err != nil {
		return err
	}
	return os.WriteFile(dest, buf.Bytes(), 0644)
}

func readFiles(pairs map[string]string) map[string][]byte {
	out := map[string][]byte{}
	for arc, disk := range pairs {
		b, err := os.ReadFile(disk)
		must(err)
		out[arc] = b
	}
	return out
}

func packLinuxTar(t target) error {
	root := strings.TrimSuffix(t.archive, ".tar.gz") + "/"
	pairs := map[string]string{
		root + "raccoon2api-go":                filepath.Join("dist", t.outName),
		root + "README.md":                     "README.md",
		root + "settings.example.json":         filepath.Join("configs", "settings.example.json"),
		root + "deploy/create-env.sh":          "deploy/create-env.sh",
		root + "deploy/raccoon2api-go.service": "deploy/raccoon2api-go.service",
	}
	for _, l := range licenseFiles {
		pairs[root+l] = filepath.Join("licenses", l)
	}
	execs := map[string]bool{root + "raccoon2api-go": true, root + "deploy/create-env.sh": true}
	return writeTarGz(filepath.Join("dist", t.archive), readFiles(pairs), execs)
}

func packWindowsZip(t target) error {
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	pairs := map[string]string{
		t.outName:               filepath.Join("dist", t.outName),
		"README.md":             "README.md",
		"settings.example.json": filepath.Join("configs", "settings.example.json"),
	}
	for _, l := range licenseFiles {
		pairs[l] = filepath.Join("licenses", l)
	}
	keys := make([]string, 0, len(pairs))
	for k := range pairs {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, name := range keys {
		data, err := os.ReadFile(pairs[name])
		must(err)
		w, err := zw.Create(name)
		must(err)
		_, err = w.Write(data)
		must(err)
	}
	must(zw.Close())
	return os.WriteFile(filepath.Join("dist", t.archive), buf.Bytes(), 0644)
}

func packSource() error {
	files := map[string][]byte{}
	execs := map[string]bool{}
	root := "raccoon2api-go-source/"
	includeDir := func(dir string, filter func(string) bool) {
		must(filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if d.IsDir() {
				return nil
			}
			if filter != nil && !filter(p) {
				return nil
			}
			rel := filepath.ToSlash(p)
			arc := root + rel
			b, err := os.ReadFile(p)
			if err != nil {
				return err
			}
			files[arc] = b
			if strings.HasSuffix(p, ".sh") {
				execs[arc] = true
			}
			return nil
		}))
	}
	for _, f := range []string{"README.md", "go.mod", "Makefile", "Dockerfile", "Dockerfile.slim", "docker-compose.yml", ".dockerignore", ".gitignore", ".gitattributes"} {
		b, err := os.ReadFile(f)
		must(err)
		files[root+f] = b
	}
	files[root+"configs/settings.example.json"] = mustRead(filepath.Join("configs", "settings.example.json"))
	execs[root+"deploy/create-env.sh"] = true
	includeDir("deploy", nil)
	includeDir("cmd", nil)
	includeDir("internal", nil)
	includeDir("web", nil)
	includeDir("scripts", nil)
	includeDir("licenses", nil)
	return writeTarGz(filepath.Join("dist", "raccoon2api-go-source.tar.gz"), files, execs)
}

func mustRead(p string) []byte {
	b, err := os.ReadFile(p)
	must(err)
	return b
}

func writeChecksums() error {
	var names []string
	for _, t := range targets {
		names = append(names, t.outName, t.archive)
	}
	names = append(names, "raccoon2api-go-source.tar.gz")
	sort.Strings(names)
	var out strings.Builder
	for _, name := range names {
		p := path.Join("dist", name)
		f, err := os.Open(p)
		if err != nil {
			return err
		}
		h := sha256.New()
		if _, err := io.Copy(h, f); err != nil {
			f.Close()
			return err
		}
		f.Close()
		fmt.Fprintf(&out, "%x  %s\n", h.Sum(nil), name)
	}
	return os.WriteFile(filepath.Join("dist", "SHA256SUMS"), []byte(out.String()), 0644)
}

func must(err error) {
	if err != nil {
		panic(err)
	}
}
