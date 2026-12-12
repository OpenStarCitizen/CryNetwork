#pragma once

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstring>

struct SLoadCostReport
{
	float score = 0.0f;
	uint32_t totalBinds = 0;

	uint32_t ScoreBits() const
	{
		uint32_t bits;
		std::memcpy(&bits, &score, sizeof(bits));
		return bits;
	}

	static SLoadCostReport Decode(uint32_t bits, uint32_t binds)
	{
		SLoadCostReport report;
		std::memcpy(&report.score, &bits, sizeof(bits));
		report.totalBinds = binds;
		return report;
	}

	float StreamingBias(uint32_t localBinds, int minimumBinds, float weight) const
	{
		if (totalBinds < static_cast<uint32_t>(std::max(1, minimumBinds)))
		{
			return 0.0f;
		}
		const float growth = static_cast<float>(localBinds) / static_cast<float>(totalBinds) - 1.0f;
		return std::max(0.0f, growth) * std::max(0.0f, weight) * score;
	}
};

static_assert(sizeof(SLoadCostReport) == 8);
static_assert(offsetof(SLoadCostReport, score) == 0);
static_assert(offsetof(SLoadCostReport, totalBinds) == 4);
