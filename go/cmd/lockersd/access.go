package main

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/latenighthack/lockers/go/lockers"
)

// accessPolicy is set from --owner-only-keyspaces before run.
var accessPolicy func(room []byte, keyspace int32) lockers.Access

// parseOwnerOnly parses "2,3" into a policy marking those keyspaces
// owner-only in every room (nil for an empty list).
func parseOwnerOnly(list string) (func([]byte, int32) lockers.Access, error) {
	list = strings.TrimSpace(list)
	if list == "" {
		return nil, nil
	}
	set := map[int32]bool{}
	for _, f := range strings.Split(list, ",") {
		v, err := strconv.ParseInt(strings.TrimSpace(f), 10, 32)
		if err != nil {
			return nil, fmt.Errorf("--owner-only-keyspaces: %q is not an int32 keyspace", f)
		}
		set[int32(v)] = true
	}
	return func(_ []byte, keyspace int32) lockers.Access {
		if set[keyspace] {
			return lockers.AccessOwnerOnly
		}
		return lockers.AccessOpen
	}, nil
}
