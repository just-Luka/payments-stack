// Package routing carries the routing table inside the binary.
package routing

import _ "embed"

// Default is the content of routes.json: for each method and currency the
// providers to try, in order.
//
//go:embed routes.json
var Default []byte
