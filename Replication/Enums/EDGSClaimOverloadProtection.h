#pragma once

#include <cstdint>

enum class EDGSClaimOverloadProtection : uint8_t
{
	Unprotected,
	Protected,
	Exclusive
};
