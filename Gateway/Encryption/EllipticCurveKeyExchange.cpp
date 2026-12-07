#include "StdAfx.h"
#include "EllipticCurveKeyExchange.h"
#include "CryptoRNG.h"
#include <cstring>

namespace
{

CCryptoRNG g_rng;

struct CHash
{
	CHash()
	{
		m_index = register_hash(&blake2s_128_desc);
		if (m_index == -1)
		{
			CryFatalError("hash registration error");
		}
	}

	int m_index;
};

CHash g_hash;

}

CEllipticCurveKeyExchange::CEllipticCurveKeyExchange()
{
	std::memset(m_sharedKey.key, 0, SEncryptionKey::KEY_SIZE);
}

CEllipticCurveKeyExchange::~CEllipticCurveKeyExchange()
{
	if (m_pKeyPair != nullptr)
	{
		ecc_free(m_pKeyPair.get());
		m_pKeyPair.reset();
	}
}

void CEllipticCurveKeyExchange::GenerateKeyPair()
{
	if (m_pKeyPair != nullptr)
	{
		ecc_free(m_pKeyPair.get());
		m_pKeyPair.reset();
	}

	std::memset(m_sharedKey.key, 0, SEncryptionKey::KEY_SIZE);
	m_pKeyPair = std::make_unique<ecc_key>();
	std::memset(m_pKeyPair.get(), 0, sizeof(ecc_key));

	const int err = ecc_make_key(&g_rng.GetPrngState(), 0, 16, m_pKeyPair.get());
	if (err != CRYPT_OK)
	{
		CryFatalError("key generation failed: %s", error_to_string(err));
	}
}

CigOptionalErrorResult<SDisconnectionInfo> CEllipticCurveKeyExchange::CalculateSharedKey(const SEllipticCurvePublicKey& remotePublicKey)
{
	if (m_pKeyPair == nullptr)
	{
		CRY_ASSERT_MESSAGE(false, "GenerateKeyPair() needs to be called before CalculateSharedKey()");
		return SDisconnectionInfo(30041, "%s", "GenerateKeyPair() needs to be called before CalculateSharedKey()");
	}

	ecc_key remoteKey;
	std::memset(&remoteKey, 0, sizeof(remoteKey));
	int err = ecc_ansi_x963_import(remotePublicKey.key, SEllipticCurvePublicKey::KEY_SIZE, &remoteKey);
	if (err != CRYPT_OK)
	{
		return SDisconnectionInfo(30042, "Invalid remote public key: %s", error_to_string(err));
	}

	uint8_t rawSecret[SEncryptionKey::KEY_SIZE] = {};
	unsigned long keyLength = SEncryptionKey::KEY_SIZE;
	err = ecc_shared_secret(m_pKeyPair.get(), &remoteKey, rawSecret, &keyLength);
	CRY_ASSERT(keyLength == SEncryptionKey::KEY_SIZE);
	if (err != CRYPT_OK)
	{
		return SDisconnectionInfo(30043, "secret generation failed: %s", error_to_string(err));
	}

	err = hash_memory(g_hash.m_index, rawSecret, SEncryptionKey::KEY_SIZE, m_sharedKey.key, &keyLength);
	CRY_ASSERT(keyLength == SEncryptionKey::KEY_SIZE);
	if (err != CRYPT_OK)
	{
		return SDisconnectionInfo(30044, "secret hashing failed: %s", error_to_string(err));
	}

	ecc_free(&remoteKey);
	return CigOptionalErrorResult<SDisconnectionInfo>::Success();
}

void CEllipticCurveKeyExchange::OnExchangeComplete()
{
	if (m_pKeyPair != nullptr)
	{
		ecc_free(m_pKeyPair.get());
		m_pKeyPair.reset();
	}
}

SEllipticCurvePublicKey CEllipticCurveKeyExchange::GetPublicKey() const
{
	SEllipticCurvePublicKey publicKey = {};
	if (m_pKeyPair != nullptr)
	{
		unsigned long keyLength = SEllipticCurvePublicKey::KEY_SIZE;
		const int err = ecc_ansi_x963_export(m_pKeyPair.get(), publicKey.key, &keyLength);
		if (err != CRYPT_OK)
		{
			CRY_ASSERT_MESSAGE(false, "failed to export the public key");
		}
		CRY_ASSERT(keyLength == SEllipticCurvePublicKey::KEY_SIZE);
	}
	return publicKey;
}

const SEncryptionKey& CEllipticCurveKeyExchange::GetSharedKey() const
{
	return m_sharedKey;
}

bool CEllipticCurveKeyExchange::IsSharedKeyValid() const
{
	for (size_t i = 0; i < SEncryptionKey::KEY_SIZE; ++i)
	{
		if (m_sharedKey.key[i] != 0)
		{
			return true;
		}
	}
	return false;
}
