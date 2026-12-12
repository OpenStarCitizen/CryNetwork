#pragma once

#include <cstdint>

enum class EDGSState : uint32_t
{
	Invalid,
	NotReady,
	Unused,
	Underloaded,
	Working,
	Full,
	Overloaded,
	Retiring
};
