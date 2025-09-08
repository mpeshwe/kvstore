// CLI: set a key/value in the kvstore cluster.

package main

import (
    "flag"
    "fmt"
    "os"

    "kvstore/api"
    xclient "kvstore/internal/transport/client"
)

// Send a request to set a value on the state machine to the specified
// server.  If the client is redirected, it will redirect to another
// server.  This client does not time out, and does not retry, so it
// is not suitable for use on the Internet at large.  It may, however,
// prove useful for testing!
//
// No output is produced if the set is successful.
func main() {
    flag.Usage = func() {
        fmt.Fprintln(os.Stderr, "usage: client_set <server> <key> <value>")
        flag.PrintDefaults()
    }
    flag.Parse()
    if flag.NArg() != 3 {
        flag.Usage()
        os.Exit(2)
    }
    server := flag.Arg(0)
    key := flag.Arg(1)
    value := []byte(flag.Arg(2))

    var seq int32
    for {
        msg, err := xclient.Request(server, &seq, api.MessageType_SET_VALUE, key, value)
        if err != nil {
            if r, ok := err.(*xclient.RedirectError); ok {
                server = r.Address
                continue
            }
            fmt.Fprintf(os.Stderr, "request failed: %v\n", err)
            os.Exit(1)
        }
        if msg.Type != api.MessageType_ACK {
            fmt.Fprintf(os.Stderr, "unexpected reply type: %v\n", msg.Type)
            os.Exit(1)
        }
        // success: produce no output
        return
    }
}
