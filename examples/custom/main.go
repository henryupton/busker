// A busker with a module of its own built in.
package main

import (
	"github.com/henryupton/busker/cli"
	_ "github.com/henryupton/busker/modules" // the built-in modules
)

func main() { cli.Main() }
