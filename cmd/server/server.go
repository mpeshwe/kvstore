// CLI: start a kvstore (Raft) server node.

package main

import (
    "flag"
    "fmt"
    "os"
    "strconv"

    "kvstore/api"
    "kvstore/pkg/raft"
)

// This command starts a standalone RafTM server.  It takes two
// arguments, a server number and a configuration file.  The
// configuration file is a JSON object describing the characteristics
// of the RafTM cluster, including the member servers and the various
// timeouts.  This server does not handle a bad configuration file
// gracefully, so double-check your configuration.
func main() {
    flag.Usage = func() {
        fmt.Fprintln(os.Stderr, "usage: server <index> <config.json>")
        flag.PrintDefaults()
    }
    flag.Parse()
    if flag.NArg() != 2 {
        flag.Usage()
        os.Exit(2)
    }
    idx, err := strconv.Atoi(flag.Arg(0))
    if err != nil {
        fmt.Fprintf(os.Stderr, "invalid index: %v\n", err)
        os.Exit(2)
    }
    cfg, err := api.ParseClusterConfig(flag.Arg(1))
    if err != nil {
        fmt.Fprintf(os.Stderr, "config error: %v\n", err)
        os.Exit(1)
    }
    if idx < 0 || idx >= len(cfg.Servers) {
        fmt.Fprintf(os.Stderr, "index %d out of range [0,%d)\n", idx, len(cfg.Servers))
        os.Exit(2)
    }

    s, err := raft.NewRafTMServer(idx, &cfg)
    if err != nil || s == nil {
        fmt.Fprintf(os.Stderr, "server error: %v\n", err)
        os.Exit(1)
    }

    // Maintain backward compatibility: block until a byte on stdin
    // (press Enter) to trigger shutdown.
    _, _ = os.Stdin.Read(make([]byte, 1))
    _ = s.Shutdown()
}
