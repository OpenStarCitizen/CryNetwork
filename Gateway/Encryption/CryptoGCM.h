#pragma once

#include "EncryptionKey.h"
#include "ICrypto.h"
#include <emmintrin.h>
#include <tomcrypt.h>

class alignas(16) CCryptoGCM_HW final : public ICrypto
{
public:
	explicit CCryptoGCM_HW(const SEncryptionKey& key);

	void AddIV(const uint8_t* pIV) override;
	void AddAAD(const uint8_t* pAAD, int nBytes) override;
	void Encrypt(const uint8_t* pPlaintext, uint8_t* pCiphertext, int nBytes) override;
	void Decrypt(const uint8_t* pCiphertext, uint8_t* pPlaintext, int nBytes) override;
	void Done(uint8_t* pDstMac, unsigned int macLength) override;
	void Reset() override;

private:
	__m128i m_key[11];
	__m128i m_H;
	__m128i m_Y;
	__m128i m_T;
	__m128i m_X;
	__m128i m_M;
	int m_aadSize;
};

class CCryptoGCM_SW final : public ICrypto
{
public:
	explicit CCryptoGCM_SW(const SEncryptionKey& key);

	void AddIV(const uint8_t* pIV) override;
	void AddAAD(const uint8_t* pAAD, int nBytes) override;
	void Encrypt(const uint8_t* pPlaintext, uint8_t* pCiphertext, int nBytes) override;
	void Decrypt(const uint8_t* pCiphertext, uint8_t* pPlaintext, int nBytes) override;
	void Done(uint8_t* pDstMac, unsigned int macLength) override;
	void Reset() override;

private:
	gcm_state m_GCM;
};
