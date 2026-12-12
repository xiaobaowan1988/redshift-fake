package pgwire

import (
	"context"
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
	"strconv"
	"strings"
	"time"

	"github.com/xiaobaowan1988/redshift-fake/internal/engine"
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

// account is who a login names: a user configured at startup (-users or
// the bootstrap user, both superusers) or a catalog user created with
// CREATE USER.
type account struct {
	static   bool
	password string // static users
	cat      *engine.LoginUser
}

// lookup finds the account for user (nil when there is none).
func (c *conn) lookup(user string) (*account, error) {
	if pw, ok := c.srv.Users[user]; ok {
		return &account{static: true, password: pw}, nil
	}
	cu, err := c.srv.Engine.LookupUser(context.Background(), user)
	if err != nil {
		return nil, err
	}
	if cu != nil {
		return &account{cat: cu}, nil
	}
	if user == engine.BootstrapUser {
		return &account{static: true}, nil
	}
	return nil, nil
}

// authenticate runs the configured authentication exchange and logs the
// session in.
func (c *conn) authenticate(user string) error {
	method := c.srv.Auth
	if method == "" {
		method = AuthTrust
	}
	acct, err := c.lookup(user)
	if err != nil {
		return err
	}
	if acct == nil {
		if method == AuthTrust {
			c.sendError(&pgError{Code: errInvalidAuthSpc, Msg: fmt.Sprintf("user %q does not exist", user)})
			c.w.flush()
			return errAuthFailed
		}
		// do not reveal which users exist: run the exchange and fail
		acct = &account{}
	}
	switch method {
	case AuthTrust:
	case AuthPassword:
		c.w.start('R')
		c.w.int32(authCleartext)
		c.w.end()
		got, err := c.readPassword()
		if err != nil {
			return err
		}
		ok := false
		switch {
		case acct.static:
			ok = acct.password != "" && subtle.ConstantTimeCompare([]byte(got), []byte(acct.password)) == 1
		case acct.cat != nil:
			ok = acct.cat.CheckPassword(got)
		}
		if !ok {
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
		want := ""
		switch {
		case acct.static && acct.password != "":
			want = md5Password(user, acct.password, salt[:])
		case acct.cat != nil && acct.cat.PasswordMD5 != "":
			want = md5Salted(acct.cat.PasswordMD5[3:], salt[:])
		}
		if want == "" || subtle.ConstantTimeCompare([]byte(got), []byte(want)) != 1 {
			return c.authFail(user)
		}
	case AuthSCRAM:
		var v *scramVerifier
		switch {
		case acct.static && acct.password != "":
			v = newVerifier(acct.password)
		case acct.cat != nil:
			v = parseVerifier(acct.cat.SCRAM)
		}
		if err := c.scram(user, v); err != nil {
			return err
		}
	default:
		return fmt.Errorf("unsupported auth method %q", method)
	}
	if cu := acct.cat; cu != nil {
		if !cu.ValidUntil.IsZero() && time.Now().After(cu.ValidUntil) {
			return c.authFail(user)
		}
		if cu.ConnLimit > 0 && c.srv.connsOf(user) > int(cu.ConnLimit) {
			c.sendError(&pgError{Code: "53300", Msg: fmt.Sprintf("too many connections for role %q", user)})
			c.w.flush()
			return errAuthFailed
		}
		c.sess.LoginCatalogUser(cu)
	} else {
		c.sess.Login(user, true)
	}
	c.srv.mu.Lock()
	c.user = user
	c.srv.mu.Unlock()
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
	return md5Salted(hex.EncodeToString(h[:]), salt)
}

// md5Salted salts a stored md5hex(password + user).
func md5Salted(inner string, salt []byte) string {
	h := md5.Sum(append([]byte(inner), salt...))
	return "md5" + hex.EncodeToString(h[:])
}

// scramVerifier is what the server keeps for SCRAM-SHA-256.
type scramVerifier struct {
	iters             int
	salt              []byte
	storedKey, server []byte
}

func newVerifier(password string) *scramVerifier {
	salt := make([]byte, 16)
	rand.Read(salt)
	salted, _ := pbkdf2.Key(sha256.New, password, salt, scramIters, sha256.Size)
	stored := sha256.Sum256(hmacSHA256(salted, "Client Key"))
	return &scramVerifier{iters: scramIters, salt: salt, storedKey: stored[:], server: hmacSHA256(salted, "Server Key")}
}

// parseVerifier reads "SCRAM-SHA-256$iters:salt$StoredKey:ServerKey".
func parseVerifier(s string) *scramVerifier {
	rest, ok := strings.CutPrefix(s, "SCRAM-SHA-256$")
	if !ok {
		return nil
	}
	a, b, ok := strings.Cut(rest, "$")
	if !ok {
		return nil
	}
	it, saltB64, ok1 := strings.Cut(a, ":")
	stB64, svB64, ok2 := strings.Cut(b, ":")
	if !ok1 || !ok2 {
		return nil
	}
	n, err := strconv.Atoi(it)
	salt, err1 := base64.StdEncoding.DecodeString(saltB64)
	st, err2 := base64.StdEncoding.DecodeString(stB64)
	sv, err3 := base64.StdEncoding.DecodeString(svB64)
	if err != nil || err1 != nil || err2 != nil || err3 != nil || n <= 0 {
		return nil
	}
	return &scramVerifier{iters: n, salt: salt, storedKey: st, server: sv}
}

// scram runs a SCRAM-SHA-256 exchange (RFC 5802/7677) without channel
// binding.
func (c *conn) scram(user string, v *scramVerifier) error {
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
	known := v != nil
	if !known {
		// a fake verifier keeps the exchange the same for unknown users
		v = &scramVerifier{iters: scramIters, salt: make([]byte, 16), storedKey: make([]byte, sha256.Size), server: make([]byte, sha256.Size)}
		rand.Read(v.salt)
	}
	serverFirst := fmt.Sprintf("r=%s,s=%s,i=%d", nonce, base64.StdEncoding.EncodeToString(v.salt), v.iters)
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
	authMsg := bare + "," + serverFirst + "," + withoutProof
	sig := hmacSHA256(v.storedKey, authMsg)
	got := make([]byte, len(proof))
	for k := range proof {
		got[k] = proof[k] ^ sig[k]
	}
	check := sha256.Sum256(got)
	if !known || subtle.ConstantTimeCompare(check[:], v.storedKey) != 1 {
		return c.authFail(user)
	}
	serverSig := hmacSHA256(v.server, authMsg)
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
