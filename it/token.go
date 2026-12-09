//go:build integration

package it

import (
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"strings"
	"time"
)

// devSigningKey is the private key of faf-icebreaker's dev profile (application.yaml, "%dev" smallrye.jwt.sign.key).
// It is public on purpose: the icebreaker accepts tokens signed with it only when it runs with QUARKUS_PROFILE=dev.
const devSigningKey = `-----BEGIN PRIVATE KEY-----
MIIEvAIBADANBgkqhkiG9w0BAQEFAASCBKYwggSiAgEAAoIBAQDXsCsl9W0vnW2k
5GaNOVoZ6LPFYu60Y1Cd4ERRXvt8KzKTm2HHZeLKd77OLeIHR4RvJ2Q76SFwfDBM
35F5eEx1mjPua2ljxbObsgz/bA9yBwO1RugpNOe+GoGUhPyZvmmZwqRnnQsT/SHV
ZvRq7ej6k+KkJf09IIOxfWrGUj8SajW3iEpkuKdNpjp1dRnJdZAZ8mV1LgnwHCAf
osL3t3+PElBSxnRQNW9iYVwB9wQAWK+aivx5warhuCeyKVtDaR0x96bOUTaKL4i/
Uihn0CElGt5ZA907wHa6/N4Z8ssXjY+/vizYB2VYxuAG/MVkkbwWUUTGjzEEX6Ww
h5icvVm1AgMBAAECggEAAZYYGyVc8ja0MbxETNGZKgueFtuNaeI5G5AksHyEWPtw
WcmQxIipTFfpHVcVDHyoKrEdeZtTVaJ0MHyMc1pBJbRGoYBEvCkeEw0SL2a6Dlqi
2lh1KKhs8+b6AP+hY/gUir71upVbGYCJGSqyrX6mcgFYb2CgJizxCwMjH+ZG9Hm0
CkGeh4g0VDOWmx4uCChXSyoaPzD4yTJts/EOpSD61KqS+cNcnRD8PVUxwwSH+4DY
ZSuaAUC/kFvD4qQq2lY/eia2CQi2R1Ff2TCxcbNZ34yW8IR1UBdrOPo3orQK5vSf
iT5++MYJmTZJ8/QxY5M1nZqiyJEjTvaBQNGv8abKWQKBgQDxd/5lJkc13x8jPFJm
EnmPvxrJaYk3MLW3dtxz1HtjHDQAvCmjXy7Ss13WhLJv9nHJDtQlSRr+l+7eNPTP
QtiwDsqv9COfbPbvH2qcNJuNoINQ2YSKYvR0j+QlMz2dHroWEyXL4oyOfXAJ3ZrU
lyWn/a2BD3uiJAj4p8YzJgfgnwKBgQDkqwGC6AMLPbVmhCMnUd+cxFMkYymdi8R4
ZXMkjJiMLAOt8tkp8T0nqxC/zMfD0jnPKw1R9MP7XlM/tonLeAM/P8GUMwJnTCTc
PvP1JxkvMG3do+7y9AbLyJsNZDkbYj1wLzvZYUrXQV/HKU4balDj3QVI6yr+W6ha
idlsMDYBKwKBgBeuF9GdlmAvGGOhN8dwymERcbQM2HsEGN38FxR44vzOOD9WNJMj
83iQRISUENewCGqaPK3HZJFRHwjFkrh8qrlhSflFbPTmf7TllNPqyNJzykz0d+4G
VEjWD56iTsmIyOD/UbaT6grTPFiLVfLBO90koI5GkW5OMF8KPQKpGR6rAoGAU5NQ
1RiZbDVcpKBs/MUG1pRG0wjPP/7Ci0KBB/2/D5RSr/QPfS3nrSTv1ToyVRbz/Az/
LFIqgyghgyrjSBOQFEDoLpNKMJj66+iyX4qvwLiRny14eyHHjhm+2fEkkiagz+zj
kfrmULBbIj6thoWgFPhGIzWYnCjB6n1xkwI36ssCgYACiZNHvqld4Om2IChCjIV6
UPNLUDOvr7V1qsEy+y0dp2RQH9Es121n/v30GYfsUUYmH35CQYR0aOEqU17Qm2V7
1auC1ZD9UeE9dy2LpW635uYf16D5FejAcmxyf/MRSBBnvFauGdS2vZ7Pf05u9Zpw
i8UgZE7+lTYKv7+4ujmgHw==
-----END PRIVATE KEY-----`

// icebreakerSelfURL is the icebreaker's default faf.self-url; its tenant resolver only accepts self-signed tokens
// whose issuer equals it.
const icebreakerSelfURL = "https://ice.faforever.com"

// MintToken returns an access token for one player and game, as the FAF lobby would hand to the client.
func MintToken(userID uint, gameID uint64) (string, error) {
	block, _ := pem.Decode([]byte(devSigningKey))
	if block == nil {
		return "", fmt.Errorf("cannot decode the dev signing key")
	}
	parsed, err := x509.ParsePKCS8PrivateKey(block.Bytes)
	if err != nil {
		return "", fmt.Errorf("cannot parse the dev signing key: %w", err)
	}
	key := parsed.(*rsa.PrivateKey)

	header := b64(mustJSON(map[string]string{"typ": "JWT", "alg": "RS256"}))
	now := time.Now()
	// The icebreaker's tenant resolver decodes the payload with java.util.Base64.getDecoder(), the standard
	// alphabet, not the URL-safe one JWTs use: a payload containing '-' or '_' fails there. Pick a jti that
	// avoids both, so the test does not depend on that quirk (real FAF tokens happen to avoid it).
	for i := 0; i < 1000; i++ {
		payload := b64(mustJSON(map[string]any{
			"sub": fmt.Sprintf("%d", userID),
			"ext": map[string]any{"roles": []string{"USER"}, "gameId": gameID},
			"scp": []string{"lobby"},
			"iss": icebreakerSelfURL,
			"aud": icebreakerSelfURL,
			"iat": now.Unix(),
			"exp": now.Add(24 * time.Hour).Unix(),
			"jti": fmt.Sprintf("it-%d-%d-%d-%d", userID, gameID, now.UnixNano(), i),
		}))
		if strings.ContainsAny(payload, "-_") {
			continue
		}
		signingInput := header + "." + payload
		digest := sha256.Sum256([]byte(signingInput))
		signature, err := rsa.SignPKCS1v15(rand.Reader, key, crypto.SHA256, digest[:])
		if err != nil {
			return "", err
		}
		return signingInput + "." + b64(signature), nil
	}
	return "", fmt.Errorf("no token payload without '-' or '_' found")
}

func b64(data []byte) string {
	return base64.RawURLEncoding.EncodeToString(data)
}

func mustJSON(v any) []byte {
	data, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return data
}
