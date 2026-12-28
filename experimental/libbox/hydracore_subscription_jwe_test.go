package libbox

import (
	"crypto/aes"
	"crypto/cipher"
	"encoding/base64"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestHydraSubscriptionJWEKnownAnswerAndTamperDetection(t *testing.T) {
	key := make([]byte, 32)
	for index := range key {
		key[index] = byte(index)
	}
	iv := []byte{0xa0, 0xa1, 0xa2, 0xa3, 0xa4, 0xa5, 0xa6, 0xa7, 0xa8, 0xa9, 0xaa, 0xab}
	const plaintext = `{"api_version":"hydra.io/subscription","kind":"Subscription","identity":{"issuer":"https://provider.example","id":"known-answer","sequence":1},"validity":{"issued_at":"2026-08-08T12:00:00Z"},"requirements":{"core":{"id":"io.hydrabox.hydracore","api_version":2,"remote_policy":2},"client":{"subscription_contract":2}},"resources":[{"id":"primary","format":"sing-box-json","requested_permissions":["network.outbound"],"document":{"outbounds":[{"type":"socks","tag":"proxy","server":"origin.example.invalid","server_port":1080,"password":"do-not-expose"}]}}],"profiles":[{"id":"main","resource":"primary","name":"Main","entrypoint":{"section":"outbounds","tag":"proxy"}}],"default_profile":"main"}`
	envelope := sealHydraSubscriptionTestJWE(t, []byte(plaintext), key, iv)
	const expectedEnvelope = `{"protected":"eyJhbGciOiJkaXIiLCJlbmMiOiJBMjU2R0NNIiwidHlwIjoiaHlkcmEtc3Vic2NyaXB0aW9uK2p3ZSIsImN0eSI6ImFwcGxpY2F0aW9uL3ZuZC5oeWRyYS5zdWJzY3JpcHRpb24ranNvbiJ9","encrypted_key":"","iv":"oKGio6Slpqeoqaqr","ciphertext":"nTodXSyUdNoQFu68aVj6_BjVPWLzmSsDs31T5AzIB2iiAi6QwQB_HzT1aqwrQKGqMnk1KxC5agooMWV8iFLs1NHS8QZE3Mbaj8CWa_y7qcjvMYnMsbXpCdRaEerD9Tv96-FZhWbW7vbut2NyqaqETAZqQ8WwWuxSAq6w18MwgG_pM8MaojfleVQ83LEjN730_rjBAtq5jvXf98bXxrRHXqN8QNDCSHo0sDoZFELijsxHHqmpMFyeDriyRmN-_zN1RlM9vAmj3oCWMzS8ax5JlzGGlo0dWaOahKV633-vtUkAKFZT2A-2R-7UOzswaiMQedjgE6szAO4028gYFlpH_DUF-6vNvseNCdcy2hdUALpbaChqicfvCJsLf7-MxKYX4Go110JxHr-MHTpFnMHZPbd5qidqBbeBSJIQ0Lmvx2amsWainRBGNamDECv-YPadWbP0ePsvRYl6M7asB0ipLDUxmHKlWEY_16Ns5F7JYKGjziJz91hztcF3OXW5uKOMWKbISYYr-W0Lep4zCcPNv2iIbvP_VPAPSIHTpghDLw-lJS8rO9qX5FdbGYXtMP0eb9S77xPO9Uq4PKfPhQJBh26MxYOfsebG8LSqLY4SOPm5rYY7SjasVV_4lleiL5rLdJf7PfxsfK7oRB4ryB4cFWyywNkd8LkpzmVnhYqpdH4eR7q-RHYlLIVJ1KvN5LpgZ5L1-em0U6B3wFLM9fbIKRJH18a9xdIAAOLeceEwtPpb9J73CpJDStwJdCQc-Zrabd7ZtOsS2P_kf4VpR6lvYsl9dlVMhsjE_3Cq4ix7Snh45_CoVRWNNc2YZpapylyQNX43yr68eBmTHSZtK88NOG2i23g8GKpzLoZPpbp_QawexSb2Dlei3JLkf2kGwD30WPb_URc2cVmj_V0yJf5iWkBRhA-9lw","tag":"G8M1fCsT8KTVN6CK3IcAjw"}`
	require.Equal(t, expectedEnvelope, envelope)

	keyValue := base64.RawURLEncoding.EncodeToString(key)
	opened, err := HydraCoreOpenSubscriptionJWE(envelope, keyValue)
	require.NoError(t, err)
	require.JSONEq(t, plaintext, opened)
	require.True(t, decodeValidationResult(t, HydraCoreValidateSubscriptionJWE(envelope, keyValue)).Valid)
	require.NotContains(t, HydraCoreInspectSubscriptionJWE(envelope, keyValue), "do-not-expose")

	var tampered hydraSubscriptionJWE
	require.NoError(t, json.Unmarshal([]byte(envelope), &tampered))
	if tampered.Ciphertext[0] == 'A' {
		tampered.Ciphertext = "B" + tampered.Ciphertext[1:]
	} else {
		tampered.Ciphertext = "A" + tampered.Ciphertext[1:]
	}
	tamperedEnvelope, err := json.Marshal(tampered)
	require.NoError(t, err)
	validation := decodeValidationResult(t, HydraCoreValidateSubscriptionJWE(string(tamperedEnvelope), keyValue))
	require.False(t, validation.Valid)
	require.Equal(t, "jwe_authentication_failed", validation.Diagnostics[0].Code)
}

func sealHydraSubscriptionTestJWE(t *testing.T, plaintext []byte, key []byte, iv []byte) string {
	t.Helper()
	protectedJSON := `{"alg":"dir","enc":"A256GCM","typ":"hydra-subscription+jwe","cty":"application/vnd.hydra.subscription+json"}`
	protected := base64.RawURLEncoding.EncodeToString([]byte(protectedJSON))
	block, err := aes.NewCipher(key)
	require.NoError(t, err)
	gcm, err := cipher.NewGCM(block)
	require.NoError(t, err)
	sealed := gcm.Seal(nil, iv, plaintext, []byte(protected))
	tagOffset := len(sealed) - gcm.Overhead()
	envelope, err := json.Marshal(hydraSubscriptionJWE{
		Protected:    protected,
		EncryptedKey: "",
		IV:           base64.RawURLEncoding.EncodeToString(iv),
		Ciphertext:   base64.RawURLEncoding.EncodeToString(sealed[:tagOffset]),
		Tag:          base64.RawURLEncoding.EncodeToString(sealed[tagOffset:]),
	})
	require.NoError(t, err)
	return string(envelope)
}
