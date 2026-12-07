#pragma once

#include <cstddef>
#include <cstdint>
#include <tomcrypt.h>

class CCryptoRNG
{
public:
	CCryptoRNG();
	~CCryptoRNG();

	bool GetRandomBytes(uint8_t* pDst, size_t nBytes);
	prng_state& GetPrngState() { return m_prng_state; }

private:
	prng_state m_prng_state;
};
