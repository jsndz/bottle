package main

import (
	"os"

	"github.com/jsndz/bottle/cli"
)

func main() {
	os.Exit(cli.Run(os.Args[1:], os.Stdout, os.Stderr))
}
