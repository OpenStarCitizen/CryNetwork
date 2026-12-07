#pragma once

#include "EncryptionKey.h"
#include <cstdint>
#include <memory>

struct ICrypto
{
	virtual ~ICrypto() = default;
	virtual void AddIV(const uint8_t* pIV) = 0;
	virtual void AddAAD(const uint8_t* pAAD, int nBytes) = 0;
	virtual void Encrypt(const uint8_t* pPlaintext, uint8_t* pCiphertext, int nBytes) = 0;
	virtual void Decrypt(const uint8_t* pCiphertext, uint8_t* pPlaintext, int nBytes) = 0;
	virtual void Done(uint8_t* pDstMac, unsigned int macLength) = 0;
	virtual void Reset() = 0;

	static std::unique_ptr<ICrypto> Create(const SEncryptionKey& key);
};
