package redis

import "strings"

// keyspace names every key under one prefix.
//
// The membership set is used alone, so its key carries no hash tag. Everything
// of one scope is read together by a script, so those keys share a tag made of
// prefix and scope, which puts them in one slot of a cluster. Different scopes
// spread over the cluster.
type keyspace struct{ prefix string }

// members is the sorted set of a membership domain's live instances.
func (k keyspace) members(domain string) string {
	return k.prefix + ":members:" + untagged(domain)
}

// config is the concurrency configuration in force for a group. An ungrouped
// limit has an empty group, here and below.
func (k keyspace) config(scope, group string) string { return k.tagged(scope) + ":config:" + group }

// claims is the set of one group's concurrency claims.
func (k keyspace) claims(scope, group string) string { return k.tagged(scope) + ":claims:" + group }

// allClaims is the set of the slots that all groups hold.
func (k keyspace) allClaims(scope string) string { return k.tagged(scope) + ":all-claims" }

// rate is the state and the reservation log of a group's rate.
func (k keyspace) rate(scope, group string) []string {
	return []string{k.tagged(scope) + ":rate:" + group, k.tagged(scope) + ":starts:" + group}
}

func (k keyspace) tagged(scope string) string {
	return k.prefix + ":{" + k.prefix + ":" + untagged(scope) + "}"
}

var tagCharacters = strings.NewReplacer("%", "%25", "{", "%7B", "}", "%7D")

// untagged escapes the characters that would begin or end a hash tag.
func untagged(name string) string { return tagCharacters.Replace(name) }
