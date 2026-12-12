package pgwire

import (
	"crypto/hmac"
	"crypto/md5"
	"crypto/pbkdf2"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
)

// AuthMethod selects how clients authenticate.
type AuthMethod string

const (
	AuthTrust     AuthMethod = "trust"
	AuthPassword  AuthMethod = "password" // cleartext
	AuthMD5       AuthMethod = "md5"
	AuthSCRAM     AuthMethod = "scram-sha-256"
	scramIters               = 4096
	scramMechName            = "SCRAM-SHA-256"
)

// ParseAuthMethod validates an authentication method name.
func ParseAuthMethod(s string) (AuthMethod, error) {
	switch m := AuthMethod(strings.ToLower(s)); m {
	case AuthTrust, AuthPassword, AuthMD5, AuthSCRAM:
		return m, nil
	case "cleartext":
		return AuthPassword, nil
	case "scram":
		return AuthSCRAM, nil
	}
	return "", fmt.Errorf("unknown auth method %q (trust, password, md5, scram-sha-256)", s)
}

// Authentication request codes.
const (
	authOK            = 0
	authCleartext     = 3
	authMD5           = 5
	authSASL          = 10
	authSASLContinue  = 11
	authSASLFinal     = 12
	errInvalidAuth    = "28P01"
	errProtocol       = "08P01"
	errInvalidAuthSpc = "28000"
)

var errAuthFailed = errors.New("password authentication failed")

// authenticate runs the configured authentication exchange.
func (c *conn) authenticate(user string) error {
	method := c.srv.Auth
	if method == "" {
		method = AuthTrust
	}
	if method == AuthTrust {
		return c.authOK()
	}
	password, known := c.srv.Users[user]
	switch method {
	case AuthPassword:
		c.w.start('R')
		c.w.int32(authCleartext)
		c.w.end()
		got, err := c.readPassword()
		if err != nil {
			return err
		}
		if !known || subtle.ConstantTimeCompare([]byte(got), []byte(password)) != 1 {
			return c.authFail(user)
		}
	case AuthMD5:
		var salt [4]byte
		rand.Read(salt[:])
		c.w.start('R')
		c.w.int32(authMD5)
		c.w.bytes(salt[:])
		c.w.end()
		got, err := c.readPassword()
		if err != nil {
			return err
		}
		if !known || subtle.ConstantTimeCompare([]byte(got), []byte(md5Password(user, password, salt[:]))) != 1 {
			return c.authFail(user)
		}
	case AuthSCRAM:
		if err := c.scram(user, password, known); err != nil {
			return err
		}
	default:
		return fmt.Errorf("unsupported auth method %q", method)
	}
	return c.authOK()
}

func (c *conn) authOK() error {
	c.w.start('R')
	c.w.int32(authOK)
	return c.w.end()
}

func (c *conn) authFail(user string) error {
	c.sendError(&pgError{Code: errInvalidAuth, Msg: fmt.Sprintf("password authentication failed for user %q", user)})
	c.w.flush()
	return errAuthFailed
}

// readPassword reads a PasswordMessage.
func (c *conn) readPassword() (string, error) {
	if err := c.w.flush(); err != nil {
		return "", err
	}
	t, body, err := c.r.next()
	if err != nil {
		return "", err
	}
	if t != 'p' {
		return "", c.protocolError(fmt.Sprintf("expected password response, got message type %q", t))
	}
	m := buf{b: body}
	s := m.string()
	return s, m.err
}

// md5Password is the PostgreSQL MD5 response:
// "md5" + md5hex(md5hex(password + user) + salt).
func md5Password(user, password string, salt []byte) string {
	h := md5.Sum([]byte(password + user))
	inner := hex.EncodeToString(h[:])
	h = md5.Sum(append([]byte(inner), salt...))
	return "md5" + hex.EncodeToString(h[:])
}

// scram runs a SCRAM-SHA-256 exchange (RFC 5802/7677) without channel
// binding.
func (c *conn) scram(user, password string, known bool) error {
	c.w.start('R')
	c.w.int32(authSASL)
	c.w.string(scramMechName)
	c.w.byte(0)
	c.w.end()
	if err := c.w.flush(); err != nil {
		return err
	}
	// SASLInitialResponse
	t, body, err := c.r.next()
	if err != nil {
		return err
	}
	m := buf{b: body}
	mech := m.string()
	n := m.int32()
	first := string(m.bytes(int(n)))
	if t != 'p' || m.err != nil {
		return c.protocolError("malformed SASLInitialResponse")
	}
	if mech != scramMechName {
		return c.protocolError(fmt.Sprintf("unsupported SASL mechanism %q", mech))
	}
	// client-first-message: gs2-header client-first-message-bare
	parts := strings.SplitN(first, ",", 3)
	if len(parts) != 3 || (parts[0] != "n" && parts[0] != "y") {
		return c.protocolError("malformed SCRAM client-first-message (channel binding is not supported)")
	}
	gs2 := parts[0] + "," + parts[1] + ","
	bare := parts[2]
	cnonce := scramAttr(bare, 'r')
	if cnonce == "" {
		return c.protocolError("SCRAM client nonce missing")
	}
	var sb [18]byte
	rand.Read(sb[:])
	nonce := cnonce + base64.StdEncoding.EncodeToString(sb[:])
	salt := make([]byte, 16)
	rand.Read(salt)
	serverFirst := fmt.Sprintf("r=%s,s=%s,i=%d", nonce, base64.StdEncoding.EncodeToString(salt), scramIters)
	c.w.start('R')
	c.w.int32(authSASLContinue)
	c.w.bytes([]byte(serverFirst))
	c.w.end()
	if err := c.w.flush(); err != nil {
		return err
	}
	// SASLResponse: client-final-message
	t, body, err = c.r.next()
	if err != nil {
		return err
	}
	if t != 'p' {
		return c.protocolError("expected SASLResponse")
	}
	final := string(body)
	i := strings.LastIndex(final, ",p=")
	if i < 0 {
		return c.protocolError("SCRAM client proof missing")
	}
	withoutProof := final[:i]
	proof, err := base64.StdEncoding.DecodeString(final[i+3:])
	if err != nil || len(proof) != sha256.Size {
		return c.protocolError("malformed SCRAM client proof")
	}
	if scramAttr(withoutProof, 'r') != nonce || scramAttr(withoutProof, 'c') != base64.StdEncoding.EncodeToString([]byte(gs2)) {
		return c.protocolError("SCRAM nonce or channel binding mismatch")
	}
	salted, err := pbkdf2.Key(sha256.New, password, salt, scramIters, sha256.Size)
	if err != nil {
		return err
	}
	clientKey := hmacSHA256(salted, "Client Key")
	stored := sha256.Sum256(clientKey)
	authMsg := bare + "," + serverFirst + "," + withoutProof
	sig := hmacSHA256(stored[:], authMsg)
	got := make([]byte, len(proof))
	for k := range proof {
		got[k] = proof[k] ^ sig[k]
	}
	check := sha256.Sum256(got)
	if !known || subtle.ConstantTimeCompare(check[:], stored[:]) != 1 {
		return c.authFail(user)
	}
	serverSig := hmacSHA256(hmacSHA256(salted, "Server Key"), authMsg)
	c.w.start('R')
	c.w.int32(authSASLFinal)
	c.w.bytes([]byte("v=" + base64.StdEncoding.EncodeToString(serverSig)))
	return c.w.end()
}

func hmacSHA256(key []byte, msg string) []byte {
	h := hmac.New(sha256.New, key)
	h.Write([]byte(msg))
	return h.Sum(nil)
}

// scramAttr returns attribute k of a comma-separated SCRAM message.
func scramAttr(msg string, k byte) string {
	for _, p := range strings.Split(msg, ",") {
		if len(p) >= 2 && p[0] == k && p[1] == '=' {
			return p[2:]
		}
	}
	return ""
}
