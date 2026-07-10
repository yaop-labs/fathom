package main

import (
	"flag"
	"fmt"
	"os"

	"yaop/fathom"
)

func main() {
	store := flag.String("store", "", "fathom store root directory")
	addr := flag.String("addr", "127.0.0.1:8099", "listen address")
	flag.Parse()

	if *store == "" {
		fmt.Fprintln(os.Stderr, "-store is required")
		os.Exit(2)
	}
	fmt.Fprintf(os.Stderr, "fathomd listening on %s, store %s\n", *addr, *store)
	if err := fathom.ServeHTTP(*store, *addr); err != nil {
		fmt.Fprintf(os.Stderr, "fathomd: %v\n", err)
		os.Exit(1)
	}
}
