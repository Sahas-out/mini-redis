package api

import (
	"strconv"

	"github.com/Sahas-out/mini-redis/internal/cache"
	"github.com/Sahas-out/mini-redis/internal/resp"
)

// Aggregates are flattened into the same key/value cache rather than given
// their own storage. A hash is a metadata key listing its fields plus one key
// per field; a list is a metadata key holding its bounds plus one key per
// element.
//
// The prefixes exist so the three namespaces cannot collide with each other or
// with plain string keys. Without them `SET h.f v` and `HSET h f v` would fight
// over the same slot. \x00 is the separator because RESP bulk strings are
// binary-safe and a client *may* legally send one inside a key — but a client
// that does is asking for trouble in every real Redis tool too, so this is a
// documented limit rather than a defended one.
const (
	sep = "\x00"

	hashMetaPrefix  = "\x00h:" // -> field names joined by sep
	hashFieldPrefix = "\x00H:" // -> one field's value
	listMetaPrefix  = "\x00l:" // -> "start<sep>end", element indices [start, end)
	listElemPrefix  = "\x00L:" // -> one element's value
)

func hashMeta(name string) string         { return hashMetaPrefix + name }
func hashField(name, field string) string { return hashFieldPrefix + name + sep + field }
func listMeta(name string) string         { return listMetaPrefix + name }

func listElem(name string, i int64) string {
	return listElemPrefix + name + sep + strconv.FormatInt(i, 10)
}

// Kinds a name can hold. A name holds at most one of them at a time, which is
// what the WRONGTYPE guard enforces.
const (
	kindNone   byte = 0
	kindString byte = 's'
	kindHash   byte = 'h'
	kindList   byte = 'l'
)

// kindOf reports what shape name currently holds. Three map lookups, none of
// which count as a use — Exists deliberately does not touch the LRU order, so
// type checking a key does not keep it alive.
func kindOf(c *cache.Cache, name string) byte {
	switch {
	case c.Exists(name):
		return kindString
	case c.Exists(hashMeta(name)):
		return kindHash
	case c.Exists(listMeta(name)):
		return kindList
	}
	return kindNone
}

var errWrongType = resp.Error("WRONGTYPE Operation against a key holding the wrong kind of value")

// checkKind reports whether name is free or already holds kind k. A command
// that operates on the wrong shape must be refused rather than quietly
// succeeding against a parallel namespace.
func checkKind(c *cache.Cache, name string, k byte) bool {
	got := kindOf(c, name)
	return got == kindNone || got == k
}
