// CLI: get a value by key from the kvstore cluster.

package main

import (
    "encoding/hex"
    "flag"
    "fmt"
    "os"
    "unicode/utf8"

    "kvstore/api"
    xclient "kvstore/internal/transport/client"
)

// Retrieve the value for a particular key from the cluster, following
// redirects if necessary.  The value will be printed directly to the
// terminal if it is valid UTF-8, or hex encoded if it is not.
//
// A more general utility would not hex encode its output, but as this
// is intended to be used for manual testing, that seems more
// friendly.
//
// Note that this is almost identical to client_set!
func main() {
    flag.Usage = func() {
        fmt.Fprintln(os.Stderr, "usage: client_get <server> <key>")
        flag.PrintDefaults()
    }
    flag.Parse()
    if flag.NArg() != 2 {
        flag.Usage()
        os.Exit(2)
    }
    server := flag.Arg(0)
    key := flag.Arg(1)

    var seq int32
    for {
        msg, err := xclient.Request(server, &seq, api.MessageType_GET_VALUE, key, nil)
        if err != nil {
            if r, ok := err.(*xclient.RedirectError); ok {
                server = r.Address
                continue
            }
            fmt.Fprintf(os.Stderr, "request failed: %v\n", err)
            os.Exit(1)
        }
        if msg.Type != api.MessageType_ACK || len(msg.Entries) != 1 || msg.Entries[0].Key != key {
            fmt.Fprintf(os.Stderr, "unexpected reply: %+v\n", msg)
            os.Exit(1)
        }
        b := msg.Entries[0].Value
        if utf8.Valid(b) {
            fmt.Println(string(b))
        } else {
            fmt.Println(hex.EncodeToString(b))
        }
        return
    }
}
