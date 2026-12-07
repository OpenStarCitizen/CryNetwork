#include "StdAfx.h"
#include "CryptoRNG.h"
#include <random>

static int g_chacha20_prng = -1;

struct SShutdownRNG
{
	~SShutdownRNG()
	{
		if (g_chacha20_prng != -1)
		{
			unregister_prng(&chacha20_prng_desc);
			g_chacha20_prng = -1;
		}
	}
};

static SShutdownRNG g_shutdownRNG;

CCryptoRNG::CCryptoRNG()
{
	if (g_chacha20_prng == -1)
	{
		ltc_mp = ltm_desc;
		g_chacha20_prng = register_prng(&chacha20_prng_desc);
		if (g_chacha20_prng == -1)
		{
			CryFatalError("ChaCha20 PRNG register error");
		}
	}

	std::random_device rd;
	uint32_t entropy[16];
	for (uint32_t& value : entropy)
	{
		value = rd();
	}

	int err = chacha20_prng_start(&m_prng_state);
	if (err != CRYPT_OK)
	{
		CryFatalError("ChaCha20 PRNG start error: %s", error_to_string(err));
	}

	err = chacha20_prng_add_entropy(reinterpret_cast<const unsigned char*>(entropy), sizeof(entropy), &m_prng_state);
	if (err != CRYPT_OK)
	{
		CryFatalError("ChaCha20 PRNG add entropy error: %s", error_to_string(err));
	}

	err = chacha20_prng_ready(&m_prng_state);
	if (err != CRYPT_OK)
	{
		CryFatalError("ChaCha20 PRNG ready error: %s", error_to_string(err));
	}
}

CCryptoRNG::~CCryptoRNG()
{
	if (m_prng_state.ready)
	{
		chacha20_prng_done(&m_prng_state);
	}
}

bool CCryptoRNG::GetRandomBytes(uint8_t* pDst, size_t nBytes)
{
	if (g_chacha20_prng == -1)
	{
		CryLogAlways("Call to %s but PRNG is not registered!", "CCryptoRNG::GetRandomBytes");
		return false;
	}

	const unsigned long bytesRead = chacha20_prng_read(pDst, static_cast<unsigned long>(nBytes), &m_prng_state);
	if (bytesRead != nBytes)
	{
		CryLogAlways("ChaCha20 PRNG read error: returned %zu bytes, expected %zu", static_cast<size_t>(bytesRead), nBytes);
		return false;
	}

	return true;
}
