#pragma once

#include <bit>
#include <cstdint>

namespace HalfSipHashInternal
{

inline void SipRound(uint32_t& v0, uint32_t& v1, uint32_t& v2, uint32_t& v3)
{
	v0 += v1;
	v1 = std::rotl(v1, 5);
	v1 ^= v0;
	v0 = std::rotl(v0, 16);
	v2 += v3;
	v3 = std::rotl(v3, 8);
	v3 ^= v2;
	v0 += v3;
	v3 = std::rotl(v3, 7);
	v3 ^= v0;
	v2 += v1;
	v1 = std::rotl(v1, 13);
	v1 ^= v2;
	v2 = std::rotl(v2, 16);
}

}

inline uint32_t HalfSipHash24(uint64_t key, uint64_t data)
{
	const uint32_t k0 = static_cast<uint32_t>(key);
	const uint32_t k1 = static_cast<uint32_t>(key >> 32);

	uint32_t v0 = k0;
	uint32_t v1 = k1;
	uint32_t v2 = 0x6C796765u ^ k0;
	uint32_t v3 = 0x74656462u ^ k1;

	const uint32_t m0 = static_cast<uint32_t>(data);
	v3 ^= m0;
	HalfSipHashInternal::SipRound(v0, v1, v2, v3);
	HalfSipHashInternal::SipRound(v0, v1, v2, v3);
	v0 ^= m0;

	const uint32_t m1 = static_cast<uint32_t>(data >> 32);
	v3 ^= m1;
	HalfSipHashInternal::SipRound(v0, v1, v2, v3);
	HalfSipHashInternal::SipRound(v0, v1, v2, v3);
	v0 ^= m1;

	const uint32_t lengthWord = 8u << 24;
	v3 ^= lengthWord;
	HalfSipHashInternal::SipRound(v0, v1, v2, v3);
	HalfSipHashInternal::SipRound(v0, v1, v2, v3);
	v0 ^= lengthWord;

	v2 ^= 0xFFu;
	HalfSipHashInternal::SipRound(v0, v1, v2, v3);
	HalfSipHashInternal::SipRound(v0, v1, v2, v3);
	HalfSipHashInternal::SipRound(v0, v1, v2, v3);
	HalfSipHashInternal::SipRound(v0, v1, v2, v3);

	return v1 ^ v3;
}
