package engine

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"math/big"
	"net/http"
)

// MaxBodyBytes is far more than a start request needs.
const MaxBodyBytes = 64 << 10

// ReadJSON decodes a request body into v. It refuses a body that is too
// long or has anything after the JSON value.
func ReadJSON(w http.ResponseWriter, r *http.Request, v any) error {
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, MaxBodyBytes))
	if err := dec.Decode(v); err != nil {
		return err
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return errors.New("unexpected data after the JSON value")
	}
	return nil
}

// WriteJSON writes v with the given status.
func WriteJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// RandomHex returns n random bytes as 2n hex digits. Ids are random, not
// counted, so that a restarted simulator never reuses an event id: the
// payments core would drop the new event as a copy of an old one.
func RandomHex(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b) // never fails (crypto/rand panics instead)
	return hex.EncodeToString(b)
}

// RandomDigits returns a random decimal number of exactly n digits that
// does not start with 0.
func RandomDigits(n int) string {
	low := new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(n-1)), nil)
	span := new(big.Int).Mul(low, big.NewInt(9))
	v, _ := rand.Int(rand.Reader, span) // never fails, as above
	return v.Add(v, low).String()
}
