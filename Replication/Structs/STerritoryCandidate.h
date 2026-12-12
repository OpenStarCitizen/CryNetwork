#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <string>

namespace cig::territory
{
	struct STerritoryCandidate
	{
		std::string name;
		std::array<double, 3> position{};
		double radius = 0;
		uint64_t count = 0;
		size_t parent = SIZE_MAX;
		uint32_t classCRC = 0;
		bool gridHost = false;
	};
}
