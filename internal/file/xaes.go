package file

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/binary"
	"errors"
	"fmt"
	"sync"

	"github.com/greatliontech/xaes"
)

const (
	// KeySize is the required byte length of an XAES-256-GCM master key.
	KeySize = xaes.KeySize

	// SaltSize is the per-store random salt length persisted in encrypted meta slots.
	SaltSize = 16

	// KeyCheckSize is the truncated HMAC-SHA256 key-commitment tag length in encrypted meta slots.
	KeyCheckSize = 16

	// NonceSize is the 192-bit XAES-256-GCM nonce byte length.
	NonceSize = xaes.NonceSize

	// TagSize is the 128-bit AES-GCM authentication tag byte length.
	TagSize = xaes.TagSize

	// AEADOverhead is the total per-frame/per-run authentication + nonce reserve (Tag[16] || Nonce[24]).
	AEADOverhead = xaes.Overhead

	// EncryptedSlotSize is the byte length of an encrypted meta slot envelope.
	EncryptedSlotSize = 152

	domainFrame        byte = 0x01
	domainOverflowBody byte = 0x02
)

// SentinelError is an immutable file-tier sentinel error.
type SentinelError string

func (e SentinelError) Error() string { return string(e) }

// ErrInvalidKey reports a missing, wrong, or malformed encryption key, or an
// encrypted/unencrypted store configuration mismatch at Open or Create.
// It is a configuration error and never wraps node.ErrCorrupt.
const ErrInvalidKey SentinelError = "pando: invalid encryption key"

var (
	// ErrTamperedMeta reports an outer-digest-valid encrypted meta slot pair that
	// fails salt consistency or XAES-256-GCM authentication after key verification.
	ErrTamperedMeta = errors.New("file: encrypted meta authentication failed")

	// ErrAuthFailed reports an XAES-256-GCM frame or overflow-body authentication failure.
	ErrAuthFailed = errors.New("file: ciphertext authentication failed")
)

const keyCheckDomain = "pando-v1-keycheck"

// ValidateKeyLength checks that key is either empty (unencrypted) or KeySize bytes.
func ValidateKeyLength(key []byte) error {
	if len(key) != 0 && len(key) != KeySize {
		return fmt.Errorf("%w: got %d bytes, want 0 or %d", ErrInvalidKey, len(key), KeySize)
	}
	return nil
}

// aeadScratch holds heap-backed scratch arrays for cipher.AEAD interface calls
// so stack nonce/AAD/meta slices never escape to the heap per operation.
type aeadScratch struct {
	nonce  [NonceSize]byte
	aad    [48]byte
	plain  [48]byte
	sealed [48 + TagSize]byte
}

// Cipher implements C2SP XAES-256-GCM authenticated encryption bound to one
// store's 16-byte salt, delegating the XAES-256-GCM primitive, nonce-epoch
// sealer, and multi-prefix subkey cache to github.com/greatliontech/xaes.
// All scratch state is owned by the Cipher instance (zero package-level
// mutable globals). Safe for concurrent use across goroutines.
type Cipher struct {
	aead        *xaes.Cipher
	salt        [SaltSize]byte
	keyCheck    [KeyCheckSize]byte
	scratchPool sync.Pool
}

func (c *Cipher) getScratch() *aeadScratch {
	return c.scratchPool.Get().(*aeadScratch)
}

func (c *Cipher) putScratch(sc *aeadScratch) {
	c.scratchPool.Put(sc)
}

// NewCipher constructs a Cipher for key and an existing store salt.
func NewCipher(key []byte, salt [SaltSize]byte) (*Cipher, error) {
	if len(key) != KeySize {
		return nil, fmt.Errorf("%w: got %d bytes, want %d", ErrInvalidKey, len(key), KeySize)
	}
	var keyCopy [KeySize]byte
	copy(keyCopy[:], key)

	aead, err := xaes.New(keyCopy[:])
	if err != nil {
		clear(keyCopy[:])
		return nil, err
	}

	mac := hmac.New(sha256.New, keyCopy[:])
	mac.Write([]byte(keyCheckDomain))
	mac.Write(salt[:])
	sum := mac.Sum(nil)
	clear(keyCopy[:])

	c := &Cipher{
		aead: aead,
		salt: salt,
	}
	c.scratchPool.New = func() any { return new(aeadScratch) }
	copy(c.keyCheck[:], sum[:KeyCheckSize])
	return c, nil
}

// NewRandomCipher mints a fresh 16-byte CSPRNG store salt and constructs a Cipher.
func NewRandomCipher(key []byte) (*Cipher, error) {
	if len(key) != KeySize {
		return nil, fmt.Errorf("%w: got %d bytes, want %d", ErrInvalidKey, len(key), KeySize)
	}
	var salt [SaltSize]byte
	if _, err := rand.Read(salt[:]); err != nil {
		return nil, fmt.Errorf("file: generate store salt: %w", err)
	}
	return NewCipher(key, salt)
}

// Salt returns the store's 16-byte salt.
func (c *Cipher) Salt() [SaltSize]byte { return c.salt }

// KeyCheck returns the store's 16-byte HMAC-SHA256 key-commitment tag.
func (c *Cipher) KeyCheck() [KeyCheckSize]byte { return c.keyCheck }

// VerifyKeyCheck compares got against the store's expected key-commitment tag in constant time.
func (c *Cipher) VerifyKeyCheck(got []byte) bool {
	return len(got) == KeyCheckSize && subtle.ConstantTimeCompare(c.keyCheck[:], got) == 1
}

func (c *Cipher) putDataAAD(dst *[48]byte, kind byte, firstUnit uint64, unitCount uint32) []byte {
	copy(dst[0:4], "pnd1")
	copy(dst[4:20], c.salt[:])
	dst[20] = kind
	binary.LittleEndian.PutUint64(dst[21:29], firstUnit)
	binary.LittleEndian.PutUint32(dst[29:33], unitCount)
	return dst[:33]
}

func (c *Cipher) putMetaAAD(dst *[48]byte, slotIdx byte, flags uint64, unitSize, version uint32) []byte {
	copy(dst[0:9], "pnd1-meta")
	copy(dst[9:25], c.salt[:])
	dst[25] = slotIdx
	binary.LittleEndian.PutUint64(dst[26:34], flags)
	binary.LittleEndian.PutUint32(dst[34:38], unitSize)
	binary.LittleEndian.PutUint32(dst[38:42], version)
	return dst[:42]
}

// SealFrame encrypts plain[0 : len(plain)-AEADOverhead] into dst (len(dst) == len(plain)),
// placing Tag[16] || Nonce[24] in dst[len(dst)-AEADOverhead : len(dst)].
// plain is never modified.
func (c *Cipher) SealFrame(dst, plain []byte, firstUnit uint64, unitCount uint32) error {
	if len(plain) < AEADOverhead || len(dst) != len(plain) {
		panic("file: invalid SealFrame buffer geometry")
	}
	sc := c.getScratch()
	gcm, err := c.aead.NextNonce(&sc.nonce)
	if err != nil {
		c.putScratch(sc)
		return err
	}
	bodyLen := len(plain) - AEADOverhead
	aad := c.putDataAAD(&sc.aad, domainFrame, firstUnit, unitCount)
	gcm.Seal(dst[:0], sc.nonce[12:24], plain[:bodyLen], aad)
	copy(dst[bodyLen+TagSize:bodyLen+AEADOverhead], sc.nonce[:])
	c.putScratch(sc)
	return nil
}

// OpenFrame authenticates and decrypts src into dst (len(dst) == len(src)),
// zeroing the trailing AEADOverhead bytes in dst so decrypted buffers are deterministic.
func (c *Cipher) OpenFrame(dst, src []byte, firstUnit uint64, unitCount uint32) error {
	if len(src) < AEADOverhead || len(dst) != len(src) {
		return ErrAuthFailed
	}
	bodyLen := len(src) - AEADOverhead
	nonce := src[bodyLen+TagSize : bodyLen+AEADOverhead]
	sc := c.getScratch()
	aad := c.putDataAAD(&sc.aad, domainFrame, firstUnit, unitCount)
	_, err := c.aead.Open(dst[:0], nonce, src[:bodyLen+TagSize], aad)
	c.putScratch(sc)
	if err != nil {
		return ErrAuthFailed
	}
	clear(dst[bodyLen:])
	return nil
}

// SealOverflowBody encrypts follower units plain into dst[:len(plain)] (cap(dst) must be
// at least len(plain)+TagSize so AES-GCM seals without an extra allocation) and writes
// BodyNonce[24] || BodyTag[16] into authDst[0:AEADOverhead]. plain is never modified.
func (c *Cipher) SealOverflowBody(dst, plain, authDst []byte, firstFollowerUnit uint64, followerUnits uint32) error {
	if len(authDst) < AEADOverhead || len(dst) < len(plain) {
		panic("file: invalid SealOverflowBody buffer geometry")
	}
	if len(plain) == 0 {
		clear(authDst[:AEADOverhead])
		return nil
	}
	sc := c.getScratch()
	gcm, err := c.aead.NextNonce(&sc.nonce)
	if err != nil {
		c.putScratch(sc)
		return err
	}
	aad := c.putDataAAD(&sc.aad, domainOverflowBody, firstFollowerUnit, followerUnits)
	copy(authDst[0:NonceSize], sc.nonce[:])
	if cap(dst) >= len(plain)+TagSize {
		sealed := gcm.Seal(dst[:0], sc.nonce[12:24], plain, aad)
		copy(authDst[NonceSize:AEADOverhead], sealed[len(plain):len(plain)+TagSize])
	} else {
		sealed := gcm.Seal(nil, sc.nonce[12:24], plain, aad)
		copy(dst[:len(plain)], sealed[:len(plain)])
		copy(authDst[NonceSize:AEADOverhead], sealed[len(plain):len(plain)+TagSize])
	}
	c.putScratch(sc)
	return nil
}

// OpenOverflowBody authenticates and decrypts follower ciphertext src into dst
// (len(dst) == len(src)) using BodyNonce[24] || BodyTag[16] from auth[0:AEADOverhead].
// When cap(dst) >= len(src)+TagSize, decryption runs in place with zero allocations.
func (c *Cipher) OpenOverflowBody(dst, src, auth []byte, firstFollowerUnit uint64, followerUnits uint32) error {
	if len(auth) < AEADOverhead || len(dst) != len(src) {
		return ErrAuthFailed
	}
	if len(src) == 0 {
		for i := 0; i < AEADOverhead; i++ {
			if auth[i] != 0 {
				return ErrAuthFailed
			}
		}
		return nil
	}
	nonce := auth[0:NonceSize]
	sc := c.getScratch()
	aad := c.putDataAAD(&sc.aad, domainOverflowBody, firstFollowerUnit, followerUnits)
	var combined []byte
	if cap(dst) >= len(src)+TagSize {
		combined = dst[:len(src)+TagSize]
	} else {
		combined = make([]byte, len(src)+TagSize)
	}
	copy(combined[:len(src)], src)
	copy(combined[len(src):], auth[NonceSize:AEADOverhead])
	_, err := c.aead.Open(dst[:0], nonce, combined, aad)
	c.putScratch(sc)
	if err != nil {
		return ErrAuthFailed
	}
	return nil
}
