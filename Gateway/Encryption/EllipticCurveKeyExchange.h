#pragma once

#include "EncryptionKey.h"
#include <cstddef>
#include <cstdint>
#include <memory>
#include <tomcrypt.h>

struct SDisconnectionInfo;
template<typename TError>
class CigOptionalErrorResult;

struct SEllipticCurvePublicKey
{
	static constexpr size_t KEY_SIZE = 33;
	uint8_t key[KEY_SIZE];
};

class CEllipticCurveKeyExchange
{
public:
	CEllipticCurveKeyExchange();
	~CEllipticCurveKeyExchange();

	void GenerateKeyPair();
	CigOptionalErrorResult<SDisconnectionInfo> CalculateSharedKey(const SEllipticCurvePublicKey& remotePublicKey);
	void OnExchangeComplete();
	SEllipticCurvePublicKey GetPublicKey() const;
	const SEncryptionKey& GetSharedKey() const;
	bool IsSharedKeyValid() const;

private:
	std::unique_ptr<ecc_key> m_pKeyPair;
	SEncryptionKey m_sharedKey;
};
