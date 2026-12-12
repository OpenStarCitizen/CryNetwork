#pragma once

#include <cstdint>
#include <memory>
#include <string>
#include "Replication/TerritoryGrid.h"

namespace cig::territory
{
	struct SStreamingGroupData
	{
		std::string superGUID;
		std::string name;
		std::unique_ptr<CTerritoryGrid> grid;
		uint16_t territoryIndex = 0xFFFF;
	};
}
