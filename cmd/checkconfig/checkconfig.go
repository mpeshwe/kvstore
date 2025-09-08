// CLI: validate a kvstore cluster configuration JSON file.

package main

import (
    "flag"
    "fmt"
    "os"

    "kvstore/api"
)

// Parse a config file given on the command line and return success if
// it is valid, and an error otherwise.
func main() {
    flag.Usage = func() {
        fmt.Fprintln(os.Stderr, "usage: checkconfig <config.json>")
        flag.PrintDefaults()
    }
    flag.Parse()
    if flag.NArg() != 1 {
        flag.Usage()
        os.Exit(2)
    }
    path := flag.Arg(0)
    if _, err := api.ParseClusterConfig(path); err != nil {
        fmt.Fprintf(os.Stderr, "invalid config: %v\n", err)
        os.Exit(1)
    }
}
