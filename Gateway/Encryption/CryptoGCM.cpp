#include "StdAfx.h"
#include "CryptoGCM.h"
#include "EllipticCurveKeyExchange.h"
#include <cstring>
#include <mutex>
#include <tmmintrin.h>
#include <wmmintrin.h>

namespace
{

const __m128i BSWAP_EPI64 = _mm_set_epi8(8, 9, 10, 11, 12, 13, 14, 15, 0, 1, 2, 3, 4, 5, 6, 7);
const __m128i BSWAP_MASK = _mm_set_epi8(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15);
const __m128i ONE = _mm_set_epi64x(1, 0);
const __m128i FOUR = _mm_set_epi64x(4, 0);

__m128i LoadBlock(const uint8_t* pSrc)
{
	return _mm_loadu_si128(reinterpret_cast<const __m128i*>(pSrc));
}

void StoreBlock(uint8_t* pDst, __m128i value)
{
	_mm_storeu_si128(reinterpret_cast<__m128i*>(pDst), value);
}

__m128i ByteSwap(__m128i value)
{
	return _mm_shuffle_epi8(value, BSWAP_MASK);
}

__m128i SwapCounterLanes(__m128i counter)
{
	return _mm_shuffle_epi8(counter, BSWAP_EPI64);
}

__m128i ExpandRoundKey(__m128i prevKey, __m128i keygenAssist)
{
	const __m128i rconTerm = _mm_shuffle_epi32(keygenAssist, _MM_SHUFFLE(3, 3, 3, 3));
	__m128i shifted = _mm_slli_si128(prevKey, 4);
	__m128i key = _mm_xor_si128(prevKey, shifted);
	shifted = _mm_slli_si128(key, 4);
	key = _mm_xor_si128(key, shifted);
	shifted = _mm_slli_si128(key, 4);
	key = _mm_xor_si128(key, shifted);
	return _mm_xor_si128(key, rconTerm);
}

__m128i EncryptBlock(__m128i block, const __m128i roundKeys[11])
{
	__m128i state = _mm_xor_si128(block, roundKeys[0]);
	for (int round = 1; round < 10; ++round)
	{
		state = _mm_aesenc_si128(state, roundKeys[round]);
	}
	return _mm_aesenclast_si128(state, roundKeys[10]);
}

void InitCounters(__m128i initialCounter, __m128i outCounters[4])
{
	const __m128i base = SwapCounterLanes(initialCounter);
	outCounters[0] = _mm_add_epi64(base, ONE);
	outCounters[1] = _mm_add_epi64(outCounters[0], ONE);
	outCounters[2] = _mm_add_epi64(outCounters[1], ONE);
	outCounters[3] = _mm_add_epi64(outCounters[2], ONE);
}

void EncryptCounterQuad(__m128i counters[4], const __m128i roundKeys[11], __m128i outKeystream[4])
{
	for (int lane = 0; lane < 4; ++lane)
	{
		outKeystream[lane] = _mm_xor_si128(SwapCounterLanes(counters[lane]), roundKeys[0]);
		counters[lane] = _mm_add_epi64(counters[lane], FOUR);
	}

	for (int round = 1; round < 10; ++round)
	{
		for (int lane = 0; lane < 4; ++lane)
		{
			outKeystream[lane] = _mm_aesenc_si128(outKeystream[lane], roundKeys[round]);
		}
	}

	for (int lane = 0; lane < 4; ++lane)
	{
		outKeystream[lane] = _mm_aesenclast_si128(outKeystream[lane], roundKeys[10]);
	}
}

__m128i MultiplyGF128(__m128i lhs, __m128i rhs)
{
	const __m128i lowProduct = _mm_clmulepi64_si128(lhs, rhs, 0x00);
	const __m128i highProduct = _mm_clmulepi64_si128(lhs, rhs, 0x11);
	const __m128i midProductA = _mm_clmulepi64_si128(lhs, rhs, 0x10);
	const __m128i midProductB = _mm_clmulepi64_si128(lhs, rhs, 0x01);
	const __m128i midProduct = _mm_xor_si128(midProductA, midProductB);

	const __m128i productLow = _mm_xor_si128(lowProduct, _mm_slli_si128(midProduct, 8));
	const __m128i productHigh = _mm_xor_si128(highProduct, _mm_srli_si128(midProduct, 8));

	const __m128i lowWordCarry = _mm_srli_epi32(productLow, 31);
	const __m128i lowShifted = _mm_or_si128(_mm_slli_epi32(productLow, 1), _mm_slli_si128(lowWordCarry, 4));

	const __m128i highWordCarry = _mm_srli_epi32(productHigh, 31);
	const __m128i highCrossCarry = _mm_srli_si128(lowWordCarry, 12);
	__m128i highShifted = _mm_or_si128(_mm_slli_epi32(productHigh, 1), _mm_slli_si128(highWordCarry, 4));
	highShifted = _mm_or_si128(highShifted, highCrossCarry);

	const __m128i shift31 = _mm_slli_epi32(lowShifted, 31);
	const __m128i shift30 = _mm_slli_epi32(lowShifted, 30);
	const __m128i shift25 = _mm_slli_epi32(lowShifted, 25);
	const __m128i firstReduction = _mm_xor_si128(_mm_xor_si128(shift31, shift30), shift25);
	const __m128i reducedLow = _mm_xor_si128(_mm_slli_si128(firstReduction, 12), lowShifted);

	const __m128i rightShift1 = _mm_srli_epi32(reducedLow, 1);
	const __m128i rightShift2 = _mm_srli_epi32(reducedLow, 2);
	const __m128i rightShift7 = _mm_srli_epi32(reducedLow, 7);
	const __m128i secondReduction = _mm_xor_si128(
		_mm_xor_si128(rightShift1, rightShift2),
		_mm_xor_si128(rightShift7, _mm_srli_si128(firstReduction, 4)));
	const __m128i foldedLow = _mm_xor_si128(secondReduction, reducedLow);

	return _mm_xor_si128(foldedLow, highShifted);
}

__m128i UpdateGHash(__m128i hash, __m128i block, __m128i hashKey)
{
	return MultiplyGF128(_mm_xor_si128(block, hash), hashKey);
}

__m128i UpdateGHashPartial(__m128i hash, const uint8_t* pData, int nBytes, __m128i hashKey)
{
	alignas(16) uint8_t tailBuffer[16] = {};
	std::memcpy(tailBuffer, pData, static_cast<size_t>(nBytes));
	const __m128i tailBlock = ByteSwap(LoadBlock(tailBuffer));
	return UpdateGHash(hash, tailBlock, hashKey);
}

__m128i FinalizeGcmTag(__m128i hash, int aadBytes, int payloadBytes, __m128i hashKey, __m128i encryptedJ0)
{
	const __m128i lengthsBlock = _mm_set_epi64x(
		static_cast<int64_t>(aadBytes) * 8,
		static_cast<int64_t>(payloadBytes) * 8);
	const __m128i finalHash = UpdateGHash(hash, lengthsBlock, hashKey);
	return _mm_xor_si128(ByteSwap(finalHash), encryptedJ0);
}

std::once_flag g_registerGCM_SW;

}

CCryptoGCM_HW::CCryptoGCM_HW(const SEncryptionKey& key)
{
	std::memset(m_key, 0, sizeof(m_key));

	m_key[0] = LoadBlock(key.key);
	m_key[1] = ExpandRoundKey(m_key[0], _mm_aeskeygenassist_si128(m_key[0], 0x01));
	m_key[2] = ExpandRoundKey(m_key[1], _mm_aeskeygenassist_si128(m_key[1], 0x02));
	m_key[3] = ExpandRoundKey(m_key[2], _mm_aeskeygenassist_si128(m_key[2], 0x04));
	m_key[4] = ExpandRoundKey(m_key[3], _mm_aeskeygenassist_si128(m_key[3], 0x08));
	m_key[5] = ExpandRoundKey(m_key[4], _mm_aeskeygenassist_si128(m_key[4], 0x10));
	m_key[6] = ExpandRoundKey(m_key[5], _mm_aeskeygenassist_si128(m_key[5], 0x20));
	m_key[7] = ExpandRoundKey(m_key[6], _mm_aeskeygenassist_si128(m_key[6], 0x40));
	m_key[8] = ExpandRoundKey(m_key[7], _mm_aeskeygenassist_si128(m_key[7], 0x80));
	m_key[9] = ExpandRoundKey(m_key[8], _mm_aeskeygenassist_si128(m_key[8], 0x1B));
	m_key[10] = ExpandRoundKey(m_key[9], _mm_aeskeygenassist_si128(m_key[9], 0x36));

	const __m128i zeroBlock = _mm_setzero_si128();
	const __m128i encryptedZero = EncryptBlock(zeroBlock, m_key);
	m_H = ByteSwap(encryptedZero);
	m_X = zeroBlock;
	m_M = zeroBlock;
	m_aadSize = 0;
}

void CCryptoGCM_HW::Reset()
{
	m_X = _mm_setzero_si128();
	m_M = _mm_setzero_si128();
	m_aadSize = 0;
}

void CCryptoGCM_HW::AddIV(const uint8_t* pIV)
{
	const __m128i ivRaw = LoadBlock(pIV);
	const __m128i initialCounter = _mm_insert_epi32(ivRaw, 0x01000000, 3);
	m_T = EncryptBlock(initialCounter, m_key);
	m_Y = initialCounter;
}

void CCryptoGCM_HW::AddAAD(const uint8_t* pAAD, int nBytes)
{
	__m128i hash = m_X;
	const int numBlocks = nBytes / 16;
	for (int i = 0; i < numBlocks; ++i)
	{
		const __m128i block = ByteSwap(LoadBlock(pAAD + i * 16));
		hash = UpdateGHash(hash, block, m_H);
	}

	const int remainder = nBytes % 16;
	if (remainder > 0)
	{
		hash = UpdateGHashPartial(hash, pAAD + numBlocks * 16, remainder, m_H);
	}

	m_X = hash;
	m_aadSize = nBytes;
}

void CCryptoGCM_HW::Encrypt(const uint8_t* pPlaintext, uint8_t* pCiphertext, int nBytes)
{
	__m128i hash = m_X;
	__m128i counters[4];
	InitCounters(m_Y, counters);

	const int numBlocks = nBytes / 16;
	const int numQuadBlocks = numBlocks / 4;

	for (int i = 0; i < numQuadBlocks; ++i)
	{
		__m128i keystream[4];
		EncryptCounterQuad(counters, m_key, keystream);

		const int baseOffset = i * 64;
		for (int lane = 0; lane < 4; ++lane)
		{
			const int blockOffset = baseOffset + lane * 16;
			const __m128i plainBlock = LoadBlock(pPlaintext + blockOffset);
			const __m128i cipherBlock = _mm_xor_si128(keystream[lane], plainBlock);
			StoreBlock(pCiphertext + blockOffset, cipherBlock);
			hash = UpdateGHash(hash, ByteSwap(cipherBlock), m_H);
		}
	}

	const int processedBlocks = numQuadBlocks * 4;
	for (int i = processedBlocks; i < numBlocks; ++i)
	{
		const int offset = i * 16;
		const __m128i keystream = EncryptBlock(SwapCounterLanes(counters[0]), m_key);
		counters[0] = _mm_add_epi64(counters[0], ONE);

		const __m128i cipherBlock = _mm_xor_si128(keystream, LoadBlock(pPlaintext + offset));
		StoreBlock(pCiphertext + offset, cipherBlock);
		hash = UpdateGHash(hash, ByteSwap(cipherBlock), m_H);
	}

	const int remainder = nBytes % 16;
	if (remainder > 0)
	{
		const __m128i keystream = EncryptBlock(SwapCounterLanes(counters[0]), m_key);
		alignas(16) uint8_t tailBuffer[16] = {};
		std::memcpy(tailBuffer, pPlaintext + numBlocks * 16, static_cast<size_t>(remainder));

		const __m128i cipherTail = _mm_xor_si128(keystream, LoadBlock(tailBuffer));
		StoreBlock(tailBuffer, cipherTail);
		std::memcpy(pCiphertext + numBlocks * 16, tailBuffer, static_cast<size_t>(remainder));
		std::memset(tailBuffer + remainder, 0, static_cast<size_t>(16 - remainder));

		hash = UpdateGHash(hash, ByteSwap(LoadBlock(tailBuffer)), m_H);
	}

	m_M = FinalizeGcmTag(hash, m_aadSize, nBytes, m_H, m_T);
}

void CCryptoGCM_HW::Done(uint8_t* pDstMac, unsigned int macLength)
{
	if (macLength == 16)
	{
		StoreBlock(pDstMac, m_M);
		return;
	}

	if (macLength < 16)
	{
		std::memcpy(pDstMac, &m_M, macLength);
		return;
	}

	CRY_ASSERT_MESSAGE(false, "HW MAC size mismatch");
	StoreBlock(pDstMac, m_M);
	std::memset(pDstMac + 16, 0, macLength - 16);
}

void CCryptoGCM_HW::Decrypt(const uint8_t* pCiphertext, uint8_t* pPlaintext, int nBytes)
{
	__m128i hash = m_X;
	const int numBlocks = nBytes / 16;
	for (int i = 0; i < numBlocks; ++i)
	{
		const __m128i cipherBlock = ByteSwap(LoadBlock(pCiphertext + i * 16));
		hash = UpdateGHash(hash, cipherBlock, m_H);
	}

	const int remainder = nBytes % 16;
	if (remainder > 0)
	{
		hash = UpdateGHashPartial(hash, pCiphertext + numBlocks * 16, remainder, m_H);
	}

	m_M = FinalizeGcmTag(hash, m_aadSize, nBytes, m_H, m_T);

	__m128i counters[4];
	InitCounters(m_Y, counters);

	const int numQuadBlocks = numBlocks / 4;
	for (int i = 0; i < numQuadBlocks; ++i)
	{
		__m128i keystream[4];
		EncryptCounterQuad(counters, m_key, keystream);

		const int baseOffset = i * 64;
		for (int lane = 0; lane < 4; ++lane)
		{
			const int blockOffset = baseOffset + lane * 16;
			const __m128i cipherBlock = LoadBlock(pCiphertext + blockOffset);
			StoreBlock(pPlaintext + blockOffset, _mm_xor_si128(keystream[lane], cipherBlock));
		}
	}

	const int processedBlocks = numQuadBlocks * 4;
	for (int i = processedBlocks; i < numBlocks; ++i)
	{
		const int offset = i * 16;
		const __m128i keystream = EncryptBlock(SwapCounterLanes(counters[0]), m_key);
		counters[0] = _mm_add_epi64(counters[0], ONE);

		const __m128i cipherBlock = LoadBlock(pCiphertext + offset);
		StoreBlock(pPlaintext + offset, _mm_xor_si128(keystream, cipherBlock));
	}

	if (remainder > 0)
	{
		const __m128i keystream = EncryptBlock(SwapCounterLanes(counters[0]), m_key);
		alignas(16) uint8_t tailBuffer[16] = {};
		std::memcpy(tailBuffer, pCiphertext + numBlocks * 16, static_cast<size_t>(remainder));

		const __m128i plainTail = _mm_xor_si128(keystream, LoadBlock(tailBuffer));
		StoreBlock(tailBuffer, plainTail);
		std::memcpy(pPlaintext + numBlocks * 16, tailBuffer, static_cast<size_t>(remainder));
	}
}

CCryptoGCM_SW::CCryptoGCM_SW(const SEncryptionKey& key)
{
	std::call_once(g_registerGCM_SW, []()
	{
		register_cipher(&aes_desc);
	});

	const int cipher = find_cipher("aes");
	const int err = gcm_init(&m_GCM, cipher, key.key, SEncryptionKey::KEY_SIZE);
	if (err != CRYPT_OK)
	{
		CryFatalError("[net] Could not initialize software encryption GCM (%s)", error_to_string(err));
	}
}

void CCryptoGCM_SW::AddIV(const uint8_t* pIV)
{
	const int err = gcm_add_iv(&m_GCM, pIV, 12);
	if (err != CRYPT_OK)
	{
		CryFatalError("[net] Failed to add software encryption GCM IV (%s)", error_to_string(err));
	}
}

void CCryptoGCM_SW::AddAAD(const uint8_t* pAAD, int nBytes)
{
	const int err = gcm_add_aad(&m_GCM, pAAD, static_cast<unsigned long>(nBytes));
	if (err != CRYPT_OK)
	{
		CryFatalError("[net] Failed to add software decryption GCM IV (%s)", error_to_string(err));
	}
}

void CCryptoGCM_SW::Encrypt(const uint8_t* pPlaintext, uint8_t* pCiphertext, int nBytes)
{
	const int err = gcm_process(&m_GCM, const_cast<unsigned char*>(pPlaintext), static_cast<unsigned long>(nBytes), pCiphertext, GCM_ENCRYPT);
	if (err != CRYPT_OK)
	{
		CryFatalError("[net] Failed to software-encrypt (%s)", error_to_string(err));
	}
}

void CCryptoGCM_SW::Decrypt(const uint8_t* pCiphertext, uint8_t* pPlaintext, int nBytes)
{
	const int err = gcm_process(&m_GCM, pPlaintext, static_cast<unsigned long>(nBytes), const_cast<unsigned char*>(pCiphertext), GCM_DECRYPT);
	if (err != CRYPT_OK)
	{
		CryFatalError("[net] Failed to software-decrypt (%s)", error_to_string(err));
	}
}

void CCryptoGCM_SW::Done(uint8_t* pDstMac, unsigned int macLength)
{
	unsigned long tagLength = macLength;
	const int err = gcm_done(&m_GCM, pDstMac, &tagLength);
	if (err != CRYPT_OK)
	{
		CryFatalError("[net] Failed to complete software decrypt (%s)", error_to_string(err));
	}

	CRY_ASSERT(tagLength == macLength);
	if (tagLength < macLength)
	{
		CRY_ASSERT_MESSAGE(false, "SW MAC size mismatch");
		std::memset(pDstMac + tagLength, 0, macLength - tagLength);
	}
}

void CCryptoGCM_SW::Reset()
{
	const int err = gcm_reset(&m_GCM);
	if (err != CRYPT_OK)
	{
		CryFatalError("[net] Failed to reset software decryption GCM state (%s)", error_to_string(err));
	}
}
