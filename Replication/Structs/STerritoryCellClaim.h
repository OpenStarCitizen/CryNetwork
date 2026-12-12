#pragma once

#include <cstdint>
#include <vector>

struct STerritoryCellClaim
{
	std::vector<uint32_t> first;
	std::vector<uint32_t> last;
};
