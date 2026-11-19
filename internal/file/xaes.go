package file

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/binary"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
)

const (
	// KeySize is the required byte length of an XAES-256-GCM master key.
	KeySize = 32

	// SaltSize is the per-store random salt length persisted in encrypted meta slots.
	SaltSize = 16

	// KeyCheckSize is the truncated HMAC-SHA256 key-commitment tag length in encrypted meta slots.
	KeyCheckSize = 16

	// NonceSize is the 192-bit XAES-256-GCM nonce byte length.
	NonceSize = 24

	// TagSize is the 128-bit AES-GCM authentication tag byte length.
	TagSize = 16

	// AEADOverhead is the total per-frame/per-run authentication + nonce reserve (Tag[16] || Nonce[24]).
	AEADOverhead = TagSize + NonceSize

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

type cachedGCM struct {
	n1   [12]byte
	aead cipher.AEAD
}

type sealEpoch struct {
	n1    [12]byte
	fixed [4]byte
	aead  cipher.AEAD
	seq   atomic.Uint64
}

// aeadScratch holds heap-backed scratch arrays for cipher.AEAD interface calls
// so stack nonce/AAD/meta slices never escape to the heap per operation.
type aeadScratch struct {
	nonce  [NonceSize]byte
	aad    [48]byte
	plain  [48]byte
	sealed [48 + TagSize]byte
}

var aeadScratchPool = sync.Pool{
	New: func() any { return new(aeadScratch) },
}

func getAEADScratch() *aeadScratch {
	return aeadScratchPool.Get().(*aeadScratch)
}

func putAEADScratch(sc *aeadScratch) {
	aeadScratchPool.Put(sc)
}

// Cipher implements C2SP XAES-256-GCM authenticated encryption bound to one
// store's 16-byte salt. A Cipher is safe for concurrent use across goroutines.
type Cipher struct {
	block    cipher.Block
	k1       [16]byte
	salt     [SaltSize]byte
	keyCheck [KeyCheckSize]byte

	sealMu   sync.Mutex
	sealCur  atomic.Pointer[sealEpoch]
	openLast atomic.Pointer[cachedGCM]
}

// NewCipher constructs a Cipher for key and an existing store salt.
func NewCipher(key []byte, salt [SaltSize]byte) (*Cipher, error) {
	if len(key) != KeySize {
		return nil, fmt.Errorf("%w: got %d bytes, want %d", ErrInvalidKey, len(key), KeySize)
	}
	var keyCopy [KeySize]byte
	copy(keyCopy[:], key)
	block, err := aes.NewCipher(keyCopy[:])
	if err != nil {
		return nil, err
	}

	// Derive CMAC subkey K1 = double(AES_K(0^128)) in GF(2^128) in constant time.
	var l [16]byte
	block.Encrypt(l[:], l[:])
	var k1 [16]byte
	var carry byte
	for i := 15; i >= 0; i-- {
		b := l[i]
		k1[i] = (b << 1) | carry
		carry = b >> 7
	}
	k1[15] ^= carry * 0x87

	mac := hmac.New(sha256.New, keyCopy[:])
	mac.Write([]byte(keyCheckDomain))
	mac.Write(salt[:])
	sum := mac.Sum(nil)
	clear(keyCopy[:])

	c := &Cipher{
		block: block,
		k1:    k1,
		salt:  salt,
	}
	copy(c.keyCheck[:], sum[:KeyCheckSize])
	if err := c.rotateSealEpoch(nil); err != nil {
		return nil, err
	}
	return c, nil
}

func (c *Cipher) rotateSealEpoch(prev *sealEpoch) error {
	c.sealMu.Lock()
	defer c.sealMu.Unlock()
	if cur := c.sealCur.Load(); cur != prev {
		return nil
	}
	var rnd [16]byte
	if _, err := rand.Read(rnd[:]); err != nil {
		return fmt.Errorf("file: generate XAES nonce epoch: %w", err)
	}
	ep := &sealEpoch{}
	copy(ep.n1[:], rnd[0:12])
	copy(ep.fixed[:], rnd[12:16])
	ep.aead = c.newGCM(ep.n1[:])
	c.sealCur.Store(ep)
	c.openLast.Store(&cachedGCM{n1: ep.n1, aead: ep.aead})
	return nil
}

// nextSealNonceInto mints a unique 192-bit XAES-256-GCM nonce (96-bit CSPRNG
// subkey prefix N1 || 32-bit CSPRNG fixed IV prefix || 64-bit monotonic
// invocation counter, rotating N1 every 2^32 invocations) into *dst and
// returns its pre-expanded GCM.
func (c *Cipher) nextSealNonceInto(dst *[NonceSize]byte) (cipher.AEAD, error) {
	for {
		ep := c.sealCur.Load()
		seq := ep.seq.Add(1)
		if seq <= 1<<32 {
			copy(dst[0:12], ep.n1[:])
			copy(dst[12:16], ep.fixed[:])
			binary.LittleEndian.PutUint64(dst[16:24], seq)
			return ep.aead, nil
		}
		if err := c.rotateSealEpoch(ep); err != nil {
			return nil, err
		}
	}
}

func (c *Cipher) gcmForOpen(n1 []byte) cipher.AEAD {
	prefix := [12]byte(n1[:12])
	if cur := c.openLast.Load(); cur != nil && cur.n1 == prefix {
		return cur.aead
	}
	aead := c.newGCM(prefix[:])
	c.openLast.Store(&cachedGCM{n1: prefix, aead: aead})
	return aead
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

// deriveSubkey derives the per-nonce 256-bit XAES-256-GCM subkey KX from nonce[:12].
func (c *Cipher) deriveSubkey(n1 []byte) [32]byte {
	var m1, m2 [16]byte
	m1[1] = 0x01
	m1[2] = 'X'
	copy(m1[4:16], n1[:12])
	m2[1] = 0x02
	m2[2] = 'X'
	copy(m2[4:16], n1[:12])
	for i := 0; i < 16; i++ {
		m1[i] ^= c.k1[i]
		m2[i] ^= c.k1[i]
	}
	var kx [32]byte
	c.block.Encrypt(kx[0:16], m1[:])
	c.block.Encrypt(kx[16:32], m2[:])
	return kx
}

func (c *Cipher) newGCM(n1 []byte) cipher.AEAD {
	kx := c.deriveSubkey(n1)
	sub, err := aes.NewCipher(kx[:])
	clear(kx[:])
	if err != nil {
		panic(err)
	}
	gcm, err := cipher.NewGCM(sub)
	if err != nil {
		panic(err)
	}
	return gcm
}

func (c *Cipher) xaesSeal(dst, nonce, plaintext, aad []byte) []byte {
	if len(nonce) != NonceSize {
		panic("file: invalid XAES-256-GCM nonce length")
	}
	gcm := c.gcmForOpen(nonce[:12])
	return gcm.Seal(dst, nonce[12:24], plaintext, aad)
}

func (c *Cipher) xaesOpen(dst, nonce, ciphertext, aad []byte) ([]byte, error) {
	if len(nonce) != NonceSize {
		return nil, ErrAuthFailed
	}
	gcm := c.gcmForOpen(nonce[:12])
	out, err := gcm.Open(dst, nonce[12:24], ciphertext, aad)
	if err != nil {
		return nil, ErrAuthFailed
	}
	return out, nil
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
	sc := getAEADScratch()
	gcm, err := c.nextSealNonceInto(&sc.nonce)
	if err != nil {
		putAEADScratch(sc)
		return err
	}
	bodyLen := len(plain) - AEADOverhead
	aad := c.putDataAAD(&sc.aad, domainFrame, firstUnit, unitCount)
	gcm.Seal(dst[:0], sc.nonce[12:24], plain[:bodyLen], aad)
	copy(dst[bodyLen+TagSize:bodyLen+AEADOverhead], sc.nonce[:])
	putAEADScratch(sc)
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
	sc := getAEADScratch()
	aad := c.putDataAAD(&sc.aad, domainFrame, firstUnit, unitCount)
	_, err := c.xaesOpen(dst[:0], nonce, src[:bodyLen+TagSize], aad)
	putAEADScratch(sc)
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
	sc := getAEADScratch()
	gcm, err := c.nextSealNonceInto(&sc.nonce)
	if err != nil {
		putAEADScratch(sc)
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
	putAEADScratch(sc)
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
	sc := getAEADScratch()
	aad := c.putDataAAD(&sc.aad, domainOverflowBody, firstFollowerUnit, followerUnits)
	var combined []byte
	if cap(dst) >= len(src)+TagSize {
		combined = dst[:len(src)+TagSize]
	} else {
		combined = make([]byte, len(src)+TagSize)
	}
	copy(combined[:len(src)], src)
	copy(combined[len(src):], auth[NonceSize:AEADOverhead])
	_, err := c.xaesOpen(dst[:0], nonce, combined, aad)
	putAEADScratch(sc)
	if err != nil {
		return ErrAuthFailed
	}
	return nil
}
