#pragma once

#include <cstdint>

class CNetAddress;

using TAdmissionKey = uint64_t;
using TAdmissionToken = uint32_t;

struct SAdmissionKeyRing
{
	TAdmissionKey m_keys[2] = {};
};

struct SAdmissionTokenCache
{
	uint8_t m_keyIndex = 0;
	TAdmissionToken m_token = 0;
};

uint64_t AdmissionAddrXor(const CNetAddress& address);
