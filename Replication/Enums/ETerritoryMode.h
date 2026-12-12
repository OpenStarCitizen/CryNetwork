#pragma once

#include <cstdint>

namespace cig::territory
{
	enum class ETerritoryMode : uint8_t
	{
		None,
		Auto,
		SolarSystems,
		SystemChildUnstreamableZoneHosts,
		PlanetsAndMoons,
		Runtime
	};
}
