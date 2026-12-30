// Command site builds the website of the project, in English and in Spanish, from
// the README and the guides in docs/:
//
//	go run ./tools/site                          # writes dist/site
//	go run ./tools/site -serve localhost:8000    # and shows it
//
// It must run from the root of the repository.
package main

import (
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"net/http"
	"os"
	"time"
)

func run() error {
	out := flag.String("out", "dist/site", "folder to write; what it had is deleted")
	url := flag.String("url", "https://okzgn.github.io/wal-ingestion-engine-go/", "address where the site is published")
	serve := flag.String("serve", "", "serve the site at this address once it is built")
	flag.Parse()

	files, err := build(os.DirFS("."), *url)
	if err != nil {
		return err
	}
	if err := write(*out, files); err != nil {
		return err
	}
	fmt.Printf("%s: %d files\n", *out, len(files))
	if *serve == "" {
		return nil
	}
	fmt.Printf("http://%s\n", *serve)
	s := &http.Server{Addr: *serve, Handler: http.FileServer(http.Dir(*out)), ReadHeaderTimeout: 5 * time.Second}
	return s.ListenAndServe()
}

// write replaces the folder. It only deletes one that looks like a site, so that a
// wrong -out does not take anything else with it.
func write(out string, files map[string][]byte) error {
	if _, err := os.Stat(out); err == nil {
		if _, err := os.Stat(out + "/sitemap.xml"); errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("%s exists and is not a site: delete it yourself", out)
		}
		if err := os.RemoveAll(out); err != nil {
			return err
		}
	}
	if err := os.MkdirAll(out, 0o755); err != nil { //nolint:gosec // it is published
		return err
	}
	root, err := os.OpenRoot(out)
	if err != nil {
		return err
	}
	defer root.Close() //nolint:errcheck // WriteFile already tells what fails
	for name, b := range files {
		for i, c := range name {
			if c == '/' {
				if err := root.Mkdir(name[:i], 0o755); err != nil && !errors.Is(err, fs.ErrExist) {
					return err
				}
			}
		}
		if err := root.WriteFile(name, b, 0o644); err != nil {
			return err
		}
	}
	return nil
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
