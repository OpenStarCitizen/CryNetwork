#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <vector>
#include "Replication/DGSClaim.h"
#include "Replication/Structs/STerritoryCellClaim.h"

namespace cig::territory
{
	struct STerritory
	{
		std::string name;
		std::unique_ptr<CDGSClaim> claim;
		std::vector<size_t> groups;
		std::vector<STerritoryCellClaim> boxCells;
		std::vector<STerritoryCellClaim> octTiles;
		size_t boxHost = SIZE_MAX;
		size_t octHost = SIZE_MAX;
		size_t gridHost = SIZE_MAX;
		uint64_t entityCount = 0;
		uint16_t parent = 0xFFFF;
		bool releaseViewOnUnused = true;
		bool explicitRelease = false;
		bool explicitLabel = false;
		bool explicitBias = false;
		bool explicitProtection = false;
		bool explicitFresh = false;
	};
}
