// Package auth checks the bearer tokens of API callers.
package auth

import (
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"fmt"
	"strings"
)

// MinTokenLength refuses tokens short enough to guess. A token is the only
// thing between the network and the API.
const MinTokenLength = 16

// Verifier knows the accepted tokens. It keeps only their SHA-256 digests.
type Verifier struct {
	digests [][sha256.Size]byte
}

// NewVerifier builds a verifier from the configured tokens. More than one
// token allows a rotation without downtime.
func NewVerifier(tokens []string) (*Verifier, error) {
	if len(tokens) == 0 {
		return nil, errors.New("auth: at least one API token is required")
	}
	v := &Verifier{}
	for i, token := range tokens {
		if len(token) < MinTokenLength {
			// The position, never the token, goes into the message.
			return nil, fmt.Errorf("auth: token %d is shorter than %d characters", i+1, MinTokenLength)
		}
		v.digests = append(v.digests, sha256.Sum256([]byte(token)))
	}
	return v, nil
}

// Verify reports whether token is one of the accepted tokens.
//
// Digests are compared instead of the tokens themselves: they all have the
// same length, so the comparison takes the same time whatever was sent.
// Every configured token is checked, with no early exit, so that timing
// does not tell which one matched.
func (v *Verifier) Verify(token string) bool {
	sent := sha256.Sum256([]byte(token))
	match := 0
	for i := range v.digests {
		match |= subtle.ConstantTimeCompare(sent[:], v.digests[i][:])
	}
	return match == 1
}

// VerifyHeader checks the value of an Authorization header (or of the gRPC
// metadata key "authorization").
func (v *Verifier) VerifyHeader(header string) bool {
	token, ok := BearerToken(header)
	// Verify runs even without a token, so that a malformed header takes
	// as long as a wrong token.
	return v.Verify(token) && ok
}

// BearerToken extracts the token from "Bearer <token>". The scheme name is
// not case-sensitive (RFC 9110, section 11.1).
func BearerToken(header string) (string, bool) {
	const prefix = "bearer "
	if len(header) <= len(prefix) || !strings.EqualFold(header[:len(prefix)], prefix) {
		return "", false
	}
	token := strings.TrimLeft(header[len(prefix):], " ")
	if token == "" {
		return "", false
	}
	return token, true
}
