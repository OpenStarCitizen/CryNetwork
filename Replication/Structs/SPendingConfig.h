#pragma once

#include <vector>
#include "Replication/Structs/SStreamingGroupData.h"
#include "Replication/Structs/STerritory.h"

namespace cig::territory
{
	struct SPendingConfig
	{
		std::vector<STerritory> territories;
		std::vector<SStreamingGroupData> groups;
	};
}
